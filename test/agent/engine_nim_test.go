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
