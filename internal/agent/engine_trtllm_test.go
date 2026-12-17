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
	"hivenet_router/internal/domain"
)

// noDataProvider is a MetricsProvider whose scrape finds no data: (nil, nil).
type noDataProvider struct{}

func (noDataProvider) ScrapeMetrics(context.Context, string, *http.Client) (*domain.BackendMetrics, error) {
	return nil, nil
}

// TestScrapeEngineMetrics_NilMetricsIsNoData: (nil, nil) is a successful
// "no data" scrape. It must not panic in the prefill gate, must report success,
// and must store nothing.
func TestScrapeEngineMetrics_NilMetricsIsNoData(t *testing.T) {
	a := &Agent{
		cfg:        &config.AgentConfig{BackendURL: "http://127.0.0.1:1"},
		httpClient: http.DefaultClient,
		engine:     &TRTLLMEngine{},
	}
	if !a.scrapeEngineMetrics(noDataProvider{}) {
		t.Fatal("a (nil, nil) scrape must count as successful")
	}
	if got := a.engineMetrics.Load(); got != nil {
		t.Errorf("engineMetrics = %+v, want nil: a no-data scrape stores nothing", got)
	}
}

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

// TestScrapeEngineMetrics_PrefillCheckWaitsForTraffic: trtllm creates its
// prefill histogram only after the first request completes, so judging the
// prefill counters on the startup scrape would log "exposes no prefill
// counters" about an engine that simply has not served anything yet. The
// check runs once the scrape carries evidence of completed traffic (a decode
// total or a TTFT histogram) and is spent exactly once.
func TestScrapeEngineMetrics_PrefillCheckWaitsForTraffic(t *testing.T) {
	t.Run("a startup scrape without traffic evidence does not spend the check", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, "trtllm_num_requests_running 1\n")
		}))
		defer srv.Close()
		a := &Agent{
			cfg:        &config.AgentConfig{BackendURL: srv.URL},
			httpClient: srv.Client(),
			engine:     &TRTLLMEngine{},
		}
		if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
			t.Fatal("scrapeEngineMetrics failed")
		}
		if a.prefillCheckLogged.Load() {
			t.Error("a scrape with no decode total and no TTFT histogram must not spend the prefill check")
		}
	})

	t.Run("the check is spent on the first scrape carrying completed traffic", func(t *testing.T) {
		scrape := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			scrape++
			if scrape == 1 {
				io.WriteString(w, "trtllm_num_requests_running 1\n")
				return
			}
			io.WriteString(w, `trtllm_num_requests_running 1
trtllm_time_to_first_token_seconds_bucket{le="0.5"} 3
trtllm_time_to_first_token_seconds_sum 1
trtllm_time_to_first_token_seconds_count 3
`)
		}))
		defer srv.Close()
		a := &Agent{
			cfg:        &config.AgentConfig{BackendURL: srv.URL},
			httpClient: srv.Client(),
			engine:     &TRTLLMEngine{},
		}
		if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
			t.Fatal("scrapeEngineMetrics failed")
		}
		if a.prefillCheckLogged.Load() {
			t.Error("the startup scrape must not spend the prefill check")
		}
		if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
			t.Fatal("scrapeEngineMetrics failed")
		}
		if !a.prefillCheckLogged.Load() {
			t.Error("the scrape carrying a TTFT histogram must spend the prefill check")
		}
		// A later scrape carrying the prefill counters must not re-check.
		if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
			t.Fatal("scrapeEngineMetrics failed")
		}
		if !a.prefillCheckLogged.Load() {
			t.Error("the prefill check must stay spent after later scrapes")
		}
	})

	t.Run("a decode total also counts as completed traffic", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, "trtllm_generation_tokens_total 10\ntrtllm_time_to_first_token_seconds_count 10\n")
		}))
		defer srv.Close()
		a := &Agent{
			cfg:        &config.AgentConfig{BackendURL: srv.URL},
			httpClient: srv.Client(),
			engine:     &TRTLLMEngine{},
		}
		if !a.scrapeEngineMetrics(&TRTLLMEngine{}) {
			t.Fatal("scrapeEngineMetrics failed")
		}
		if !a.prefillCheckLogged.Load() {
			t.Error("a scrape carrying DecodeTokensTotal must spend the prefill check")
		}
	})
}
