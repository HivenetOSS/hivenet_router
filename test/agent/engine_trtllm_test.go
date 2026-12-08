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
		"KVCacheUtilization": {metrics.KVCacheUtilization, 0.25},
		"KVCapacityTokens":   {metrics.KVCapacityTokens, 3200},
		"RunningRequests":    {metrics.RunningRequests, 3},
		"WaitingRequests":    {metrics.WaitingRequests, 1},
		"AvgTTFTSeconds":     {metrics.AvgTTFTSeconds, 0.3},
		"P90TTFTSeconds":     {metrics.P90TTFTSeconds, 1.0},
		"DecodeTokensTotal":  {metrics.DecodeTokensTotal, 793},
		"DecodeSecondsTotal": {metrics.DecodeSecondsTotal, 40},
	} {
		if gotWant.got == nil {
			t.Errorf("%s is nil, want %v", name, gotWant.want)
		} else if *gotWant.got != gotWant.want {
			t.Errorf("%s = %v, want %v", name, *gotWant.got, gotWant.want)
		}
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
	if metrics.ITLHistogram != nil || metrics.AvgITLSeconds != nil || metrics.P90ITLSeconds != nil || metrics.PreemptionsTotal != nil {
		t.Errorf("unsupported ITL/preemption metrics must stay nil: %+v", metrics)
	}
	if metrics.PrefillComputedTokensTotal != nil || metrics.PrefillSecondsTotal != nil || metrics.PrefillRequestsTotal != nil {
		t.Errorf("unsupported prefill metrics must stay nil: %+v", metrics)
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
		{name: "missing generation total", metrics: "trtllm_request_decode_time_seconds_count 7\n"},
		{name: "missing decode request count", metrics: "trtllm_generation_tokens_total 800\n"},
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
		io.WriteString(w, "trtllm_generation_tokens_total 3\ntrtllm_request_decode_time_seconds_count 5\n")
	})

	metrics, err := e.ScrapeMetrics(context.Background(), url, client)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if metrics.DecodeTokensTotal == nil || *metrics.DecodeTokensTotal != 0 {
		t.Errorf("DecodeTokensTotal = %v, want 0", metrics.DecodeTokensTotal)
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
