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

// nilMetricsEngine is a MetricsProvider that reports the valid "no data"
// result: (nil, nil).
type nilMetricsEngine struct{}

func (nilMetricsEngine) ScrapeMetrics(context.Context, string, *http.Client) (*domain.BackendMetrics, error) {
	return nil, nil
}

// TestScrapeEngineMetrics_NilMetrics pins that a (nil, nil) scrape — a
// MetricsProvider that found no data — does not panic and counts as a
// successful scrape that stores nothing.
func TestScrapeEngineMetrics_NilMetrics(t *testing.T) {
	a := &Agent{
		cfg:          &config.AgentConfig{BackendURL: "http://127.0.0.1:1"},
		engine:       &NIMEngine{},
		httpClient:   http.DefaultClient,
		engineWindow: newEngineWindow(),
	}
	if !a.scrapeEngineMetrics(nilMetricsEngine{}) {
		t.Fatal("a (nil, nil) scrape was treated as a failure, want success")
	}
	if got := a.engineMetrics.Load(); got != nil {
		t.Errorf("engineMetrics = %+v after a (nil, nil) scrape, want nothing stored", got)
	}

	// A later real scrape still stores its metrics.
	url, _ := backendServing(t, "/metrics", "vllm:num_requests_running 2\n")
	a.cfg.BackendURL = url
	if !a.scrapeEngineMetrics(&VLLMEngine{}) {
		t.Fatal("a real scrape after a (nil, nil) one was treated as a failure")
	}
	if got := a.engineMetrics.Load(); got == nil || got.RunningRequests == nil || *got.RunningRequests != 2 {
		t.Errorf("engineMetrics = %+v, want RunningRequests 2", got)
	}
}

// backendServing serves body on path (GET), for the engine tests in this
// package that need only one endpoint.
func backendServing(t *testing.T, path, body string) (string, *http.Client) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == path {
			_, _ = io.WriteString(w, body)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, srv.Client()
}

// TestNIM_TokenizeDelegatesToBackend pins that NIMEngine's optional
// tokenization capabilities reach the backend engine's endpoints (vLLM
// profile: /tokenize), so NIM inherits token-precise prefix routing.
func TestNIM_TokenizeDelegatesToBackend(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health/ready":
			w.WriteHeader(http.StatusOK)
		case "/version":
			_, _ = io.WriteString(w, `{"version":"0.9.2"}`)
		case "/tokenize":
			_, _ = io.WriteString(w, `{"tokens":[11,22,33]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Detection runs in WaitForReady only; the delegating calls never probe.
	e := &NIMEngine{}
	if err := e.WaitForReady(context.Background(), srv.URL, srv.Client()); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	if _, profile := e.resolveBackend(); profile != nimProfileVLLM {
		t.Fatalf("profile = %q, want %q", profile, nimProfileVLLM)
	}
	toks, err := e.TokenizeChat(context.Background(), srv.URL, srv.Client(), "m", []byte(`{"model":"m","messages":[]}`))
	if err != nil {
		t.Fatalf("TokenizeChat: %v", err)
	}
	if len(toks) != 3 || toks[0] != 11 {
		t.Errorf("TokenizeChat = %v, want [11 22 33]", toks)
	}

	// The vLLM profile marks NIM as a candidate for prompt token IDs in the
	// response; the SGLang profile fails the probe and the agent falls back.
	if _, ok := any(e).(responseTokenEngine); !ok {
		t.Error("NIMEngine does not implement responseTokenEngine")
	}
}
