// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent_test — NIMEngine tests against an httptest backend. NIMEngine
// detects the profile (vLLM: /version, SGLang: /server_info) and delegates to
// that engine, so the tests pin the detection, the delegation and the NIM
// paths (/v1/health/ready, /v1/metrics, /v1/version).
package agent_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

// nimVLLMBackend serves a NIM container backed by the vLLM profile: /version
// answers (only that profile does), and the given handler serves the rest.
func nimVLLMBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/version" {
			if h != nil {
				// Expose the probe to request trackers without letting them override
				// this helper's fixed version response.
				h(httptest.NewRecorder(), r)
			}
			io.WriteString(w, `{"version":"0.9.2"}`) //nolint:errcheck
			return
		}
		if h != nil {
			h(w, r)
		}
	})
}

// nimSGLangBackend serves a NIM container backed by the SGLang profile:
// /version is a 404 and /server_info answers.
func nimSGLangBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/server_info":
			io.WriteString(w, `{"version":"0.5.11"}`) //nolint:errcheck
		default:
			if h != nil {
				h(w, r)
			}
		}
	})
}

// TestNIM_NameReadyAndDiscovery pins profile detection (vLLM profile), the
// NIM readiness path and delegated model discovery.
func TestNIM_NameReadyAndDiscovery(t *testing.T) {
	e := &agent.NIMEngine{}
	var gets []string
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		switch r.URL.Path {
		case "/v1/health/ready":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			io.WriteString(w, `{"data":[{"id":"nvidia/model-a"},{"id":"nvidia/model-b"}]}`)
		}
	})

	if got := e.Name(); got != "nim" {
		t.Errorf("Name() = %q, want nim", got)
	}
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	joined := strings.Join(gets, " ")
	if !strings.Contains(joined, "/version") || !strings.Contains(joined, "/v1/health/ready") {
		t.Errorf("WaitForReady requests = %v, want /version then /v1/health/ready", gets)
	}
	for _, p := range gets {
		if p == "/health" {
			t.Errorf("WaitForReady requested the engines' /health, want only NIM's /v1/health/ready: %v", gets)
		}
	}
	models, err := e.DiscoverModels(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 2 || models[0] != "nvidia/model-a" || models[1] != "nvidia/model-b" {
		t.Errorf("DiscoverModels() = %v, want [nvidia/model-a nvidia/model-b]", models)
	}

	// Detection is remembered: a fresh backend that answers nothing but the
	// health check still reports ready (no second profile probe).
	url, cl = vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		} else {
			http.NotFound(w, r)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Errorf("WaitForReady after detection: %v", err)
	}

	// A not-ready NIM fails the readiness check, not the profile detection.
	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := (&agent.NIMEngine{}).WaitForReady(context.Background(), url, cl); err == nil || err.Error() != "NIM health check failed: status 503" {
		t.Errorf("WaitForReady(503) = %v, want NIM health check failed: status 503", err)
	}
}

// TestNIM_WaitForReady_SGLangProfile pins that a container serving
// /server_info (and no /version) is detected as the SGLang profile.
func TestNIM_WaitForReady_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	// Delegation to SGLangEngine: its discovery error names SGLang.
	_, err := e.DiscoverModels(context.Background(), "http://127.0.0.1:1", cl)
	if err == nil || !strings.Contains(err.Error(), "SGLang") {
		t.Errorf("DiscoverModels on a dead backend = %v, want an SGLang error (delegated)", err)
	}
}

// TestNIM_WaitForReady_UnknownProfile pins the clear error when neither
// profile probe identifies the backend.
func TestNIM_WaitForReady_UnknownProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		} else {
			http.NotFound(w, r)
		}
	})
	err := (&agent.NIMEngine{}).WaitForReady(context.Background(), url, cl)
	if err == nil || !strings.Contains(err.Error(), "cannot identify the NIM profile") {
		t.Errorf("WaitForReady = %v, want a cannot-identify-the-profile error", err)
	}
}

// TestNIM_EngineVersion pins that the engine version comes from the engine
// endpoint, not the NIM release: the router's cache-salt gates compare
// against engine versions. The NIM release is only logged.
func TestNIM_EngineVersion(t *testing.T) {
	t.Run("vllm profile", func(t *testing.T) {
		url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/version" {
				io.WriteString(w, `{"release":"2.1.7","openapi_spec":"..."}`)
			}
		})
		got, err := (&agent.NIMEngine{}).EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "0.9.2" {
			t.Errorf("EngineVersion() = %q, want the vLLM version 0.9.2, not the NIM release 2.1.7", got)
		}
	})
	t.Run("sglang profile", func(t *testing.T) {
		url, cl := nimSGLangBackend(t, nil)
		got, err := (&agent.NIMEngine{}).EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "0.5.11" {
			t.Errorf("EngineVersion() = %q, want the SGLang version 0.5.11", got)
		}
	})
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

// nimSGLangMetricsFixture carries the is_streaming-variant TTFT histogram
// from engine_sglang_test.go: merged, le=0.5→3, le=1.0→7, sum 4.2, count 7.
const nimSGLangMetricsFixture = `sglang:token_usage 0.5
sglang:max_total_num_tokens 100000
sglang:num_running_reqs 3
sglang:num_queue_reqs 1
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="0.5"} 2
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="1.0"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="+Inf"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="0.5"} 1
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="1.0"} 3
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="+Inf"} 3
sglang:time_to_first_token_seconds_sum{is_streaming="true"} 2.4
sglang:time_to_first_token_seconds_sum{is_streaming="false"} 1.8
sglang:time_to_first_token_seconds_count{is_streaming="true"} 4
sglang:time_to_first_token_seconds_count{is_streaming="false"} 3
sglang:generation_tokens_total{is_streaming="true"} 500
sglang:generation_tokens_total{is_streaming="false"} 300
sglang:num_requests_total{is_streaming="true"} 4
sglang:num_requests_total{is_streaming="false"} 3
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

// TestNIM_ScrapeMetrics_SGLangProfile pins that the SGLang profile's metrics
// are parsed too, with the is_streaming variants merged like the SGLang
// engine does.
func TestNIM_ScrapeMetrics_SGLangProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimSGLangMetricsFixture)
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed SGLang profile values")
	}
	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if *got != want {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.5)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	// Merged TTFT average = (2.4+1.8)/(4+3) = 0.6.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.6)
	if m.TTFTHistogram == nil || m.TTFTHistogram.Count != 7 || m.TTFTHistogram.Sum != 4.2 {
		t.Errorf("TTFTHistogram = %+v, want sum 4.2 count 7", m.TTFTHistogram)
	}
	// Decode tokens = 800 − 7.
	if m.DecodeTokensTotal == nil || *m.DecodeTokensTotal != 793 {
		t.Errorf("DecodeTokensTotal = %v, want 793", m.DecodeTokensTotal)
	}
}

// TestNIM_ScrapeMetrics_UnknownProfile pins the no-data fallback: when the
// body carries neither vllm: nor sglang: series, the scrape returns (nil,
// nil) — no borrowed or zero figures.
func TestNIM_ScrapeMetrics_UnknownProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "some_other_engine:requests 1\n")
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics for an unknown profile", m)
	}
}

// TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile keeps comment text from
// making an unknown profile look like engine metrics.
func TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile(t *testing.T) {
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
// Prometheus exposition on /v1/metrics (not the engines' /metrics), and one
// scrape performs exactly one GET there and never /metrics.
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

// TestNIM_ForwardChat delegates to the backend and surfaces its BackendError.
func TestNIM_ForwardChat(t *testing.T) {
	e := &agent.NIMEngine{}
	req := domain.ChatRequest{Model: "m", RawBytes: []byte(`{"model":"m","messages":[]}`)}
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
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

	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, _ *http.Request) {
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

// TestNIM_Warm_SGLangProfile pins that the SGLang profile's warm-up (a
// one-token chat completion) runs through the NIM engine.
func TestNIM_Warm_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			fmt.Fprint(w, `{"id":"c1"}`)
		}
	})
	w, ok := any(e).(agent.Warmer)
	if !ok {
		t.Fatal("NIMEngine does not implement Warmer")
	}
	if err := w.Warm(context.Background(), url, cl, "m"); err != nil {
		t.Errorf("Warm: %v", err)
	}
}
