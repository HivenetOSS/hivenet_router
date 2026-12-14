// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"hivenet_router/internal/config"
)

// TestTRTLLM_ScrapeMetrics_WarnsOnceOnConfigProblems: the one-time metrics
// warning is spent only on evidence about the metrics config — a 404 (endpoint
// missing) or a successful scrape with no KV or running data. Transport
// errors, which happen routinely while the engine loads, must never spend it.
func TestTRTLLM_ScrapeMetrics_WarnsOnceOnConfigProblems(t *testing.T) {
	t.Run("transport error does not warn", func(t *testing.T) {
		e := &TRTLLMEngine{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
		url := srv.URL // connection refused: the server is closed before the scrape
		srv.Close()
		if _, err := e.ScrapeMetrics(context.Background(), url, http.DefaultClient); err == nil {
			t.Fatal("ScrapeMetrics on a closed server must fail")
		}
		if e.metricsWarned {
			t.Error("a transport error must not spend the metrics warning")
		}
	})

	t.Run("404 warns once", func(t *testing.T) {
		e := &TRTLLMEngine{}
		hits := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits++
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()
		for i := 0; i < 3; i++ {
			if _, err := e.ScrapeMetrics(context.Background(), srv.URL, srv.Client()); err == nil {
				t.Fatal("ScrapeMetrics against a 404 must fail")
			}
		}
		if hits != 3 {
			t.Errorf("scrapes = %d, want 3", hits)
		}
		if !e.metricsWarned {
			t.Error("a 404 must warn once that the metrics endpoint is missing")
		}
	})

	t.Run("200 without queue or KV metrics warns once", func(t *testing.T) {
		e := &TRTLLMEngine{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, "trtllm_request_success_total{finished_reason=\"stop\"} 1\n")
		}))
		defer srv.Close()
		if _, err := e.ScrapeMetrics(context.Background(), srv.URL, srv.Client()); err != nil {
			t.Fatalf("ScrapeMetrics: %v", err)
		}
		if !e.metricsWarned {
			t.Error("a scrape with neither KV nor running data must warn once, naming both config flags")
		}
	})
}

// TestScrapeEngineMetrics_OverridesRunningFromInFlight: TRTLLMEngine's
// running gauge refreshes only when a request completes, so the agent
// replaces it with its own in-flight count before the window applies the
// scrape.
func TestScrapeEngineMetrics_OverridesRunningFromInFlight(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "trtllm_num_requests_running 3\n")
	}))
	defer srv.Close()

	a := &Agent{
		cfg:        &config.AgentConfig{BackendURL: srv.URL},
		httpClient: srv.Client(),
		engine:     &TRTLLMEngine{},
	}
	a.inFlight.Store(5)
	if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
		t.Fatal("scrapeEngineMetrics failed")
	}
	bm := a.engineMetrics.Load()
	if bm == nil || bm.RunningRequests == nil || *bm.RunningRequests != 5 {
		t.Errorf("RunningRequests = %v, want the agent's in-flight count 5", bm)
	}
}
