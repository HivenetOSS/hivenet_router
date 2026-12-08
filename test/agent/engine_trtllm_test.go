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
