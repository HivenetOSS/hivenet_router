// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent_test — VLLMEngine adapter tests against an httptest backend:
// health, model discovery, chat forwarding, and the /metrics scrape which drives
// the full Prometheus text parser, histogram average, and P90 quantile estimation.
package agent_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

// vllmBackend spins up an in-process HTTP server driven by the caller-supplied
// handler so each test can fake exactly the backend responses it needs; the
// server (and its matching client) are torn down automatically via t.Cleanup.
func vllmBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL, srv.Client()
}

func TestVLLM_Name(t *testing.T) {
	if (&agent.VLLMEngine{}).Name() != "vllm" {
		t.Error("Name must be vllm")
	}
}

func TestVLLM_WaitForReady(t *testing.T) {
	e := &agent.VLLMEngine{}

	// Backend answers /health with 200 → readiness probe must succeed.
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Errorf("healthy backend: %v", err)
	}

	// Backend that always returns 503 → readiness probe must surface an error
	// so the agent won't advertise an unloaded/unavailable model.
	url2, cl2 := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	if err := e.WaitForReady(context.Background(), url2, cl2); err == nil {
		t.Error("503 backend must be reported not-ready")
	}
}

func TestVLLM_DiscoverModels(t *testing.T) {
	e := &agent.VLLMEngine{}

	// /v1/models returns two entries → discovery must yield both ids in order.
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":[{"id":"qwen-3"},{"id":"llama-4"}]}`)
	})
	models, err := e.DiscoverModels(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 2 || models[0] != "qwen-3" || models[1] != "llama-4" {
		t.Errorf("models = %v, want [qwen-3 llama-4]", models)
	}

	// Empty data → error.
	url2, cl2 := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":[]}`)
	})
	if _, err := e.DiscoverModels(context.Background(), url2, cl2); err == nil {
		t.Error("empty model list must error")
	}
}

// TestVLLM_ScrapeMetrics exercises the whole /metrics parse chain: scalar gauges,
// histogram average (sum/count), and P90 via linear interpolation over buckets.
func TestVLLM_ScrapeMetrics(t *testing.T) {
	// Fake Prometheus text-exposition payload mimicking a real vLLM /metrics
	// scrape. It carries four scalar gauges (kv-cache, running/waiting/preemptions)
	// plus one classic Prometheus histogram (time_to_first_token_seconds) expressed
	// as cumulative _bucket counts + _sum + _count. The bucket layout is chosen so
	// the average and P90 land on exact, hand-verifiable values:
	//   buckets (cumulative): le=0.1→0, le=0.5→5, le=1.0→10, le=+Inf→10
	//   sum=3.0, count=10
	// Average = sum/count = 3.0/10 = 0.3 (asserted exactly below).
	// P90: target rank = 0.9*count = 9. Cumulative counts show 5 obs at ≤0.5 and
	// 10 at ≤1.0, so rank 9 sits inside the (0.5,1.0] bucket. Linear interpolation
	// within that bucket gives 0.5 + (1.0-0.5)*(9-5)/(10-5) = 0.9, hence the (0.5,1.0]
	// range assertion (kept as a range so any equivalent interpolation passes).
	metricsText := `# HELP vllm:kv_cache_usage_perc KV cache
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
	// Serve the canned payload at the scrape path the engine polls.
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			io.WriteString(w, metricsText)
		}
	})

	m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}

	// assertF dereferences an optional (*float64) metric and checks it against the
	// expected value, failing (not panicking) when the field was left nil.
	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if *got != want {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.42)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	assertF("PreemptionsTotal", m.PreemptionsTotal, 7)
	// Average = sum/count = 3.0/10 = 0.3.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.3)

	// P90: rank 9 falls in the (0.5, 1.0] bucket → interpolated value in that range.
	if m.P90TTFTSeconds == nil {
		t.Fatal("P90TTFTSeconds is nil")
	}
	if p := *m.P90TTFTSeconds; !(p > 0.5 && p <= 1.0) {
		t.Errorf("P90TTFTSeconds = %v, want within (0.5, 1.0]", p)
	}
}

// The prefill counters behind the agent's windowed prefill speed: computed
// tokens (cache hits excluded) and prefill seconds; older vLLM without the
// computed-tokens histogram falls back to prompt minus cached tokens.
func TestVLLM_ScrapeMetrics_PrefillCounters(t *testing.T) {
	for name, tc := range map[string]struct {
		text string
		want float64
	}{
		"computed tokens histogram":       {"vllm:request_prefill_kv_computed_tokens_sum 900\nvllm:prompt_tokens_total 1500\nvllm:prompt_tokens_cached_total 600\n", 900},
		"older vLLM: prompt minus cached": {"vllm:prompt_tokens_total 1500\nvllm:prompt_tokens_cached_total 400\n", 1100},
	} {
		t.Run(name, func(t *testing.T) {
			text := tc.text + "vllm:request_prefill_time_seconds_sum 0.25\nvllm:request_prefill_time_seconds_count 3\n"
			url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/metrics" {
					io.WriteString(w, text)
				}
			})
			m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
			if err != nil {
				t.Fatal(err)
			}
			if m.PrefillComputedTokensTotal == nil || *m.PrefillComputedTokensTotal != tc.want ||
				m.PrefillSecondsTotal == nil || *m.PrefillSecondsTotal != 0.25 {
				t.Errorf("prefill counters %v / %v, want %v / 0.25", m.PrefillComputedTokensTotal, m.PrefillSecondsTotal, tc.want)
			}
		})
	}
}

// TestVLLM_ScrapeMetrics_DecodeTime pins that the agent ships vLLM's
// per-request decode-time histogram, which the router re-exports as
// hivenet_agent_engine_request_decode_time_seconds (the output-speed
// denominator).
func TestVLLM_ScrapeMetrics_DecodeTime(t *testing.T) {
	metricsText := `vllm:request_decode_time_seconds_bucket{le="1.0"} 4
vllm:request_decode_time_seconds_bucket{le="5.0"} 10
vllm:request_decode_time_seconds_bucket{le="+Inf"} 10
vllm:request_decode_time_seconds_sum 16.0
vllm:request_decode_time_seconds_count 10
`
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			io.WriteString(w, metricsText)
		}
	})

	m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	h := m.DecodeTimeHistogram
	if h == nil {
		t.Fatal("DecodeTimeHistogram is nil")
	}
	if h.Sum != 16 || h.Count != 10 {
		t.Errorf("decode sum/count = %v/%v, want 16/10", h.Sum, h.Count)
	}
	if len(h.Buckets) == 0 {
		t.Error("decode histogram has no buckets")
	}
}

// TestVLLM_ScrapeMetrics_NoDecodeTime pins that an engine build without the
// decode histogram leaves the field nil (no series), never a zero histogram.
func TestVLLM_ScrapeMetrics_NoDecodeTime(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			io.WriteString(w, "vllm:num_requests_running 1\n")
		}
	})
	m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m.DecodeTimeHistogram != nil {
		t.Errorf("DecodeTimeHistogram = %+v, want nil", m.DecodeTimeHistogram)
	}
}

// TestVLLM_ScrapeMetrics_DecodeCounters pins the universal output-speed
// numerator/denominator for vLLM: decode tokens = generation tokens minus one
// per request (the first token is produced by prefill), decode seconds = the
// decode-time histogram's sum.
func TestVLLM_ScrapeMetrics_DecodeCounters(t *testing.T) {
	metricsText := `vllm:request_generation_tokens_bucket{le="512"} 8
vllm:request_generation_tokens_bucket{le="1024"} 10
vllm:request_generation_tokens_bucket{le="+Inf"} 10
vllm:request_generation_tokens_sum 800.0
vllm:request_generation_tokens_count 10
vllm:request_decode_time_seconds_bucket{le="5.0"} 10
vllm:request_decode_time_seconds_bucket{le="+Inf"} 10
vllm:request_decode_time_seconds_sum 16.0
vllm:request_decode_time_seconds_count 10
`
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			io.WriteString(w, metricsText)
		}
	})

	m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	// Decode tokens = generation sum (800) minus one per request (10) = 790.
	if m.DecodeTokensTotal == nil {
		t.Fatal("DecodeTokensTotal is nil")
	} else if *m.DecodeTokensTotal != 790 {
		t.Errorf("DecodeTokensTotal = %v, want 790", *m.DecodeTokensTotal)
	}
	// Decode seconds = decode-time histogram sum.
	if m.DecodeSecondsTotal == nil {
		t.Fatal("DecodeSecondsTotal is nil")
	} else if *m.DecodeSecondsTotal != 16.0 {
		t.Errorf("DecodeSecondsTotal = %v, want 16.0", *m.DecodeSecondsTotal)
	}
}

// TestVLLM_ScrapeMetrics_NoDecodeCounters pins that when the engine reports no
// generation or decode series, the decode counters stay nil (no series) rather
// than a false zero the router would read as "no tokens".
func TestVLLM_ScrapeMetrics_NoDecodeCounters(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			io.WriteString(w, "vllm:num_requests_running 1\n")
		}
	})
	m, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m.DecodeTokensTotal != nil || m.DecodeSecondsTotal != nil {
		t.Errorf("decode counters = %v/%v, want nil/nil", m.DecodeTokensTotal, m.DecodeSecondsTotal)
	}
}

func TestVLLM_ForwardChat(t *testing.T) {
	e := &agent.VLLMEngine{}

	// Success path: backend echoes a canned completion plus a custom response
	// header, letting us verify both body pass-through and header propagation.
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			w.Header().Set("X-Backend", "vllm")
			io.WriteString(w, `{"id":"c1","object":"chat.completion"}`)
		}
	})
	req := domain.ChatRequest{Model: "m", RawBytes: domain.NewContent([]byte(`{"model":"m","messages":[]}`))}
	body, hdr, err := e.ForwardChat(context.Background(), url, cl, "m", req)
	if err != nil {
		t.Fatalf("ForwardChat: %v", err)
	}
	if hdr.Get("X-Backend") != "vllm" {
		t.Errorf("response headers not propagated: %v", hdr)
	}
	if string(body) == "" {
		t.Error("empty response body")
	}

	// Non-200 → BackendError carrying the status.
	url2, cl2 := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		io.WriteString(w, `{"error":"upstream"}`)
	})
	_, _, err = e.ForwardChat(context.Background(), url2, cl2, "m", req)
	var be *agent.BackendError
	if !errors.As(err, &be) {
		t.Fatalf("expected *agent.BackendError, got %T (%v)", err, err)
	}
	if be.HTTPStatus != http.StatusBadGateway {
		t.Errorf("BackendError status = %d, want 502", be.HTTPStatus)
	}
}
