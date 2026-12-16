// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent_test — TensorRT-LLM adapter tests against an httptest backend.
package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

func trtllmBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL, srv.Client()
}

func TestTRTLLM_NameAndReady(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	if got := e.Name(); got != "trtllm" {
		t.Fatalf("Name() = %q, want trtllm", got)
	}

	url, client := trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/health" {
			t.Errorf("request = %s %s, want GET /health", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	})
	if err := e.WaitForReady(context.Background(), url, client); err != nil {
		t.Fatalf("healthy backend: %v", err)
	}

	url, client = trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/health" {
			t.Errorf("request = %s %s, want GET /health", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	if err := e.WaitForReady(context.Background(), url, client); err == nil || !strings.Contains(err.Error(), "status 503") {
		t.Errorf("unhealthy backend error = %v, want error mentioning status 503", err)
	}
}

func TestTRTLLM_DiscoverModels(t *testing.T) {
	e := &agent.TRTLLMEngine{}

	url, client := trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
			t.Errorf("request = %s %s, want GET /v1/models", r.Method, r.URL.Path)
		}
		io.WriteString(w, `{"data":[{"id":"meta/llama-3.1-8b"}]}`)
	})
	models, err := e.DiscoverModels(context.Background(), url, client)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 1 || models[0] != "meta/llama-3.1-8b" {
		t.Errorf("models = %v, want [meta/llama-3.1-8b]", models)
	}

	url, client = trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
			t.Errorf("request = %s %s, want GET /v1/models", r.Method, r.URL.Path)
		}
		io.WriteString(w, `{"data":[]}`)
	})
	if _, err := e.DiscoverModels(context.Background(), url, client); err == nil {
		t.Error("empty model list must return an error")
	}
}

func TestTRTLLM_ForwardChat(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	req := domain.ChatRequest{Model: "meta/llama-3.1-8b", RawBytes: []byte(`{"model":"meta/llama-3.1-8b","messages":[{"role":"user","content":"hello"}]}`)}
	response := `{"id":"chatcmpl-1","object":"chat.completion"}`

	url, client := trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request = %s %s, want POST /v1/chat/completions", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		if string(body) != string(req.RawBytes) {
			t.Errorf("request body = %q, want unchanged body %q", body, req.RawBytes)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Errorf("decode request body %q: %v", body, err)
		} else if got["model"] != "meta/llama-3.1-8b" {
			t.Errorf("request model = %v, want meta/llama-3.1-8b", got["model"])
		}
		w.Header().Set("X-Backend", "trtllm")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, response)
	})
	body, headers, err := e.ForwardChat(context.Background(), url, client, req.Model, req)
	if err != nil {
		t.Fatalf("ForwardChat: %v", err)
	}
	if string(body) != response {
		t.Errorf("response body = %q, want %q", body, response)
	}
	var completion struct {
		ID     string `json:"id"`
		Object string `json:"object"`
	}
	if err := json.Unmarshal(body, &completion); err != nil {
		t.Fatalf("decode response body %q: %v", body, err)
	}
	if completion.ID != "chatcmpl-1" || completion.Object != "chat.completion" {
		t.Errorf("completion = %+v, want id chatcmpl-1 and object chat.completion", completion)
	}
	if headers.Get("X-Backend") != "trtllm" || headers.Get("Content-Type") != "application/json" {
		t.Errorf("response headers = %v, want backend and content type headers", headers)
	}

	url, client = trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request = %s %s, want POST /v1/chat/completions", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":"bad request"}`)
	})
	_, _, err = e.ForwardChat(context.Background(), url, client, req.Model, req)
	var backendErr *agent.BackendError
	if !errors.As(err, &backendErr) {
		t.Fatalf("error = %T (%v), want *agent.BackendError", err, err)
	}
	if backendErr.HTTPStatus != http.StatusBadRequest {
		t.Errorf("BackendError.HTTPStatus = %d, want 400", backendErr.HTTPStatus)
	}
	if string(backendErr.Body) != `{"error":"bad request"}` {
		t.Errorf("BackendError.Body = %q, want raw backend error body", backendErr.Body)
	}
}

func TestTRTLLM_ScrapeMetrics(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	metricsText := `trtllm_kv_cache_utilization 0.25
trtllm_kv_cache_max_blocks 100
trtllm_kv_cache_tokens_per_block 32
trtllm_num_requests_running 3
trtllm_num_requests_waiting 1
trtllm_time_to_first_token_seconds_bucket{le="0.5"} 5
trtllm_time_to_first_token_seconds_bucket{le="1.0"} 9
trtllm_time_to_first_token_seconds_bucket{le="+Inf"} 10
trtllm_time_to_first_token_seconds_sum 3.0
trtllm_time_to_first_token_seconds_count 10
trtllm_generation_tokens_total 800
trtllm_request_decode_time_seconds_count 7
trtllm_request_decode_time_seconds_sum 40
trtllm_time_per_output_token_seconds_bucket{le="0.02"} 30
trtllm_time_per_output_token_seconds_bucket{le="0.05"} 55
trtllm_time_per_output_token_seconds_bucket{le="+Inf"} 60
trtllm_time_per_output_token_seconds_sum 1.2
trtllm_time_per_output_token_seconds_count 60
trtllm_request_prefill_time_seconds_sum 12
trtllm_request_prefill_time_seconds_count 8
trtllm_prompt_tokens_total 4000
trtllm_prompt_cached_tokens_total 1000
trtllm_request_success_total{finished_reason="stop"} 6
trtllm_request_success_total{finished_reason="length"} 2
`
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, metricsText)
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	for name, gotWant := range map[string]struct {
		got  *float64
		want float64
	}{
		"KVCacheUtilization":         {metrics.KVCacheUtilization, 0.25},
		"KVCapacityTokens":           {metrics.KVCapacityTokens, 3200},
		"RunningRequests":            {metrics.RunningRequests, 3},
		"WaitingRequests":            {metrics.WaitingRequests, 1},
		"AvgTTFTSeconds":             {metrics.AvgTTFTSeconds, 0.3},
		"P90TTFTSeconds":             {metrics.P90TTFTSeconds, 1.0},
		"AvgITLSeconds":              {metrics.AvgITLSeconds, 0.02},
		"DecodeTokensTotal":          {metrics.DecodeTokensTotal, 790},
		"DecodeSecondsTotal":         {metrics.DecodeSecondsTotal, 40},
		"PrefillSecondsTotal":        {metrics.PrefillSecondsTotal, 12},
		"PrefillRequestsTotal":       {metrics.PrefillRequestsTotal, 8},
		"PrefillComputedTokensTotal": {metrics.PrefillComputedTokensTotal, 3000},
	} {
		if gotWant.got == nil {
			t.Errorf("%s is nil, want %v", name, gotWant.want)
		} else if *gotWant.got != gotWant.want {
			t.Errorf("%s = %v, want %v", name, *gotWant.got, gotWant.want)
		}
	}
	if metrics.P90ITLSeconds == nil {
		t.Error("P90ITLSeconds is nil, want the per-output-token quantile")
	}
	if metrics.TTFTHistogram == nil {
		t.Fatal("TTFTHistogram is nil, want the reported histogram")
	}
	if metrics.TTFTHistogram.Sum != 3 || metrics.TTFTHistogram.Count != 10 {
		t.Errorf("TTFTHistogram sum/count = %v/%d, want 3/10", metrics.TTFTHistogram.Sum, metrics.TTFTHistogram.Count)
	}
	if len(metrics.TTFTHistogram.Buckets) != 2 || metrics.TTFTHistogram.Buckets[0].Le != 0.5 || metrics.TTFTHistogram.Buckets[0].Count != 5 || metrics.TTFTHistogram.Buckets[1].Le != 1 || metrics.TTFTHistogram.Buckets[1].Count != 9 {
		t.Errorf("TTFTHistogram buckets = %+v, want [{Le:0.5 Count:5} {Le:1 Count:9}]", metrics.TTFTHistogram.Buckets)
	}
	if metrics.ITLHistogram == nil {
		t.Fatal("ITLHistogram is nil, want the per-output-token histogram")
	}
	if metrics.ITLHistogram.Sum != 1.2 || metrics.ITLHistogram.Count != 60 {
		t.Errorf("ITLHistogram sum/count = %v/%d, want 1.2/60", metrics.ITLHistogram.Sum, metrics.ITLHistogram.Count)
	}
	if len(metrics.FinishReasonCounts) != 2 || metrics.FinishReasonCounts["stop"] != 6 || metrics.FinishReasonCounts["length"] != 2 {
		t.Errorf("FinishReasonCounts = %v, want stop 6 and length 2", metrics.FinishReasonCounts)
	}
	if metrics.PreemptionsTotal != nil {
		t.Errorf("unsupported preemption metric must stay nil: %+v", metrics)
	}
}

// TestTRTLLM_ScrapeMetrics_SingleTokenAnswers: trtllm skips the decode-time
// observation when a request produces nothing after the first token, so the
// decode-token figure must come from the TTFT count (one first token per
// request), not the decode-time count — ten single-token requests generate
// ten tokens, zero of them decode tokens.
func TestTRTLLM_ScrapeMetrics_SingleTokenAnswers(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `trtllm_generation_tokens_total 10
trtllm_time_to_first_token_seconds_count 10
trtllm_request_decode_time_seconds_count 0
`)
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.DecodeTokensTotal == nil || *metrics.DecodeTokensTotal != 0 {
		t.Errorf("DecodeTokensTotal = %v, want 0 for max_tokens: 1 answers", metrics.DecodeTokensTotal)
	}
}

func TestTRTLLM_ScrapeMetrics_RequestsPrometheusPath(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	var requests []string
	url, client := trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		io.WriteString(w, "")
	})

	if _, err := e.ScrapeMetrics(context.Background(), url, client); err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if len(requests) != 1 || requests[0] != "GET /prometheus/metrics" {
		t.Errorf("requests = %v, want exactly [GET /prometheus/metrics] and no GET /metrics", requests)
	}
}

func TestTRTLLM_ScrapeMetrics_MissingKVStaysNil(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "trtllm_num_requests_running 3\ntrtllm_num_requests_waiting 1\n")
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.KVCapacityTokens != nil || metrics.KVCacheUtilization != nil || metrics.TTFTHistogram != nil {
		t.Errorf("missing metrics must stay nil, got capacity=%v utilization=%v histogram=%v",
			metrics.KVCapacityTokens, metrics.KVCacheUtilization, metrics.TTFTHistogram)
	}
}

// TestTRTLLM_ScrapeMetrics_RejectsUnknownFieldDowngrade ensures the engine
// forwards a minimal chat request unchanged to strict-schema backends.
func TestTRTLLM_ScrapeMetrics_RejectsUnknownFieldDowngrade(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	req := domain.ChatRequest{
		Model:    "meta/llama-3.1-8b",
		RawBytes: []byte(`{"model":"meta/llama-3.1-8b","messages":[{"role":"user","content":"hello"}],"max_tokens":1}`),
	}
	response := `{"id":"chatcmpl-1","object":"chat.completion"}`
	allowed := map[string]bool{"model": true, "messages": true, "max_tokens": true}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request = %s %s, want POST /v1/chat/completions", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			http.Error(w, `{"error":"invalid request"}`, http.StatusBadRequest)
			return
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(body, &fields); err != nil {
			http.Error(w, `{"error":"invalid JSON"}`, http.StatusBadRequest)
			return
		}
		for field := range fields {
			if !allowed[field] {
				http.Error(w, `{"error":"unknown field"}`, http.StatusBadRequest)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, response)
	})

	body, _, err := e.ForwardChat(context.Background(), url, client, req.Model, req)
	if err != nil {
		t.Fatalf("ForwardChat against strict-schema backend: %v", err)
	}
	if string(body) != response {
		t.Errorf("response body = %q, want %q", body, response)
	}
}

func TestTRTLLM_ScrapeMetrics_DecodeTokensTotalRequiresBothCounters(t *testing.T) {
	for _, tc := range []struct {
		name    string
		metrics string
	}{
		{name: "missing generation total", metrics: "trtllm_time_to_first_token_seconds_count 7\n"},
		{name: "missing first-token count", metrics: "trtllm_generation_tokens_total 800\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &agent.TRTLLMEngine{}
			url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, tc.metrics)
			})

			metrics, err := e.ScrapeMetrics(context.Background(), url, client)
			if err != nil {
				t.Fatalf("ScrapeMetrics: %v", err)
			}
			if metrics.DecodeTokensTotal != nil {
				t.Errorf("DecodeTokensTotal = %v, want nil when one counter is missing", *metrics.DecodeTokensTotal)
			}
		})
	}
}

func TestTRTLLM_ScrapeMetrics_DecodeTokensTotalClampsAtZero(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "trtllm_generation_tokens_total 3\ntrtllm_time_to_first_token_seconds_count 5\n")
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.DecodeTokensTotal == nil || *metrics.DecodeTokensTotal != 0 {
		t.Errorf("DecodeTokensTotal = %v, want 0", metrics.DecodeTokensTotal)
	}
}

// TestTRTLLM_ScrapeMetrics_MultiRankKV: an attention-data-parallel server
// reports one KV series per rank; capacity is the sum over the ranks and
// utilization the max (the binding rank is the busiest one). Waiting and
// decode-time reads are summed over the ranks too — the first-occurrence
// scalar map would count one rank's share only.
func TestTRTLLM_ScrapeMetrics_MultiRankKV(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `trtllm_kv_cache_utilization{dp_rank="0"} 0.2
trtllm_kv_cache_utilization{dp_rank="1"} 0.9
trtllm_kv_cache_max_blocks{dp_rank="0"} 100
trtllm_kv_cache_max_blocks{dp_rank="1"} 100
trtllm_kv_cache_tokens_per_block 32
trtllm_num_requests_waiting{dp_rank="0"} 2
trtllm_num_requests_waiting{dp_rank="1"} 3
trtllm_request_decode_time_seconds_sum{dp_rank="0"} 10
trtllm_request_decode_time_seconds_sum{dp_rank="1"} 15
`)
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.KVCacheUtilization == nil || *metrics.KVCacheUtilization != 0.9 {
		t.Errorf("KVCacheUtilization = %v, want 0.9 (max across ranks)", metrics.KVCacheUtilization)
	}
	if metrics.KVCapacityTokens == nil || *metrics.KVCapacityTokens != 6400 {
		t.Errorf("KVCapacityTokens = %v, want 6400 (sum across ranks)", metrics.KVCapacityTokens)
	}
	if metrics.WaitingRequests == nil || *metrics.WaitingRequests != 5 {
		t.Errorf("WaitingRequests = %v, want 5 (sum across ranks)", metrics.WaitingRequests)
	}
	if metrics.DecodeSecondsTotal == nil || *metrics.DecodeSecondsTotal != 25 {
		t.Errorf("DecodeSecondsTotal = %v, want 25 (sum across ranks)", metrics.DecodeSecondsTotal)
	}
}

func TestTRTLLM_ScrapeMetrics_ZeroKVUtilization(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `trtllm_kv_cache_utilization 0
trtllm_num_requests_running 0
`)
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.KVCacheUtilization == nil || *metrics.KVCacheUtilization != 0 {
		t.Errorf("KVCacheUtilization = %v, want a non-nil pointer to 0", metrics.KVCacheUtilization)
	}
}

func TestTRTLLM_ScrapeMetrics_Non200(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})

	if _, err := e.ScrapeMetrics(context.Background(), url, client); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("ScrapeMetrics error = %v, want error mentioning HTTP 404", err)
	}
}

// TestTRTLLM_ScrapeMetrics_SeedsFinishReasons: trtllm creates
// trtllm_request_success_total{finished_reason} only after the first request
// completes, so the router's finish-reason tracker would otherwise take the
// engine's first non-empty map as its baseline and drop every request counted
// up to that scrape (live: router 68 vs engine 76). Every scrape without the
// series seeds the known reasons at 0, so any router that connects, at any
// time, gets a 0/0 baseline and the first real counts arrive as a delta.
// Repeated zeros are safe: the tracker ignores missing keys and treats only a
// decrease as a restart.
func TestTRTLLM_ScrapeMetrics_SeedsFinishReasons(t *testing.T) {
	e := &agent.TRTLLMEngine{}
	scrape := 0
	url, client := trtllmBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		scrape++
		switch scrape {
		case 1, 2:
			io.WriteString(w, "trtllm_num_requests_running 1\n")
		default:
			io.WriteString(w, "trtllm_request_success_total{finished_reason=\"stop\"} 6\ntrtllm_request_success_total{finished_reason=\"length\"} 2\n")
		}
	})

	first, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if len(first.FinishReasonCounts) != 2 || first.FinishReasonCounts["stop"] != 0 || first.FinishReasonCounts["length"] != 0 {
		t.Errorf("first-scrape FinishReasonCounts = %v, want stop 0 and length 0", first.FinishReasonCounts)
	}

	second, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if len(second.FinishReasonCounts) != 2 || second.FinishReasonCounts["stop"] != 0 || second.FinishReasonCounts["length"] != 0 {
		t.Errorf("second scrape without the series = %v, want stop 0 and length 0 (zeros are sent on every scrape without the series)", second.FinishReasonCounts)
	}

	third, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if len(third.FinishReasonCounts) != 2 || third.FinishReasonCounts["stop"] != 6 || third.FinishReasonCounts["length"] != 2 {
		t.Errorf("third-scrape FinishReasonCounts = %v, want stop 6 and length 2", third.FinishReasonCounts)
	}
}
