// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

func TestNIM_NameReadyAndDiscovery(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health/ready":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			io.WriteString(w, `{"data":[{"id":"nvidia/model-a"},{"id":"nvidia/model-b"}]}`)
		default:
			http.NotFound(w, r)
		}
	})

	if got := e.Name(); got != "nim" {
		t.Errorf("Name() = %q, want nim", got)
	}
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	models, err := e.DiscoverModels(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 2 || models[0] != "nvidia/model-a" || models[1] != "nvidia/model-b" {
		t.Errorf("DiscoverModels() = %v, want [nvidia/model-a nvidia/model-b]", models)
	}

	url, cl = vllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	if err := e.WaitForReady(context.Background(), url, cl); err == nil || err.Error() != "NIM health check failed: status 503" {
		t.Errorf("WaitForReady(503) = %v, want NIM health check failed: status 503", err)
	}
}

func TestNIM_EngineVersion(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/version" {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, `{"release":"2.1.7","openapi_spec":"..."}`)
	})

	got, err := (&agent.NIMEngine{}).EngineVersion(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("EngineVersion: %v", err)
	}
	if got != "2.1.7" {
		t.Errorf("EngineVersion() = %q, want 2.1.7", got)
	}
}

// nimVLLMMetricsFixture mirrors the canned vLLM /metrics payload from
// engine_vllm_test.go so the NIM scrape can assert the same parsed values.
const nimVLLMMetricsFixture = `# HELP vllm:kv_cache_usage_perc KV cache
vllm:cache_config_info{model="m",kv_cache_size_tokens="3200"} 1
vllm:kv_cache_usage_perc 0.42
vllm:num_requests_running 3
vllm:num_requests_waiting 1
vllm:num_preemptions_total 7
vllm:time_to_first_token_seconds_bucket{le="0.1"} 0
vllm:time_to_first_token_seconds_bucket{le="0.5"} 5
vllm:time_to_first_token_seconds_bucket{le="1.0"} 10
vllm:time_to_first_token_seconds_bucket{le="+Inf"} 10
vllm:time_to_first_token_seconds_sum 3.0
vllm:time_to_first_token_seconds_count 10
`

// TestNIM_ScrapeMetrics_VLLMProfile pins that a NIM container backed by the
// vLLM profile yields the same BackendMetrics as the vLLM engine itself:
// the scrape hits /v1/metrics and delegates to the vLLM parser.
func TestNIM_ScrapeMetrics_VLLMProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimVLLMMetricsFixture)
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed vLLM profile values")
	}

	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if *got != want {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.42)
	assertF("KVCapacityTokens", m.KVCapacityTokens, 3200)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	assertF("PreemptionsTotal", m.PreemptionsTotal, 7)
	// Average = sum/count = 3.0/10 = 0.3.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.3)

	if m.P90TTFTSeconds == nil {
		t.Fatal("P90TTFTSeconds is nil")
	}
	if p := *m.P90TTFTSeconds; !(p > 0.5 && p <= 1.0) {
		t.Errorf("P90TTFTSeconds = %v, want within (0.5, 1.0]", p)
	}
}

// TestNIM_ScrapeMetrics_UnsupportedProfile pins the Tier 1 fallback: when the
// container serves metrics without a single vllm: series (here SGLang profile
// metrics), the scrape returns (nil, nil) — no borrowed or zero figures.
func TestNIM_ScrapeMetrics_UnsupportedProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "sglang:token_usage 0.5\n")
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics for unsupported profile", m)
	}
}

// TestNIM_ScrapeMetrics_CommentDoesNotDetectVLLMProfile keeps comment text from
// making an unsupported profile look like vLLM metrics.
func TestNIM_ScrapeMetrics_CommentDoesNotDetectVLLMProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "# HELP something vllm:note example\n# TYPE something gauge\nsomething 1\n")
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics when vllm: appears only in a comment", m)
	}
}

// TestNIM_ScrapeMetrics_RequestsNIMPath pins the endpoint: NIM serves its
// Prometheus exposition on /v1/metrics (not vLLM's /metrics), and one scrape
// performs exactly one GET there and never /metrics.
func TestNIM_ScrapeMetrics_RequestsNIMPath(t *testing.T) {
	var gets []string
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		io.WriteString(w, nimVLLMMetricsFixture)
	})

	if _, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl); err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}

	metricsHits, wrongPath := 0, 0
	for _, p := range gets {
		switch p {
		case "/v1/metrics":
			metricsHits++
		case "/metrics":
			wrongPath++
		}
	}
	if metricsHits != 1 {
		t.Errorf("GET /v1/metrics count = %d, want exactly 1", metricsHits)
	}
	if wrongPath != 0 {
		t.Errorf("GET /metrics count = %d, want 0", wrongPath)
	}
}

func TestNIM_ForwardChat(t *testing.T) {
	e := &agent.NIMEngine{}
	req := domain.ChatRequest{Model: "m", RawBytes: []byte(`{"model":"m","messages":[]}`)}
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			w.Header().Set("X-Backend", "nim")
			io.WriteString(w, `{"id":"c1","object":"chat.completion"}`)
		}
	})
	body, hdr, err := e.ForwardChat(context.Background(), url, cl, "m", req)
	if err != nil {
		t.Fatalf("ForwardChat: %v", err)
	}
	if hdr.Get("X-Backend") != "nim" || string(body) != `{"id":"c1","object":"chat.completion"}` {
		t.Errorf("ForwardChat response = body %q, header %q", body, hdr.Get("X-Backend"))
	}

	url, cl = vllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":"bad request"}`)
	})
	_, _, err = e.ForwardChat(context.Background(), url, cl, "m", req)
	var be *agent.BackendError
	if !errors.As(err, &be) {
		t.Fatalf("expected *agent.BackendError, got %T (%v)", err, err)
	}
	if be.HTTPStatus != http.StatusBadRequest {
		t.Errorf("BackendError status = %d, want 400", be.HTTPStatus)
	}
}
