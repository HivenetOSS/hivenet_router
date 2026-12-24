// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
)

// An embeddings answer above HIVENET_ROUTER_MAX_AGENT_RESPONSE_BYTES gets
// 502 backend_error through the real dispatch. Its size follows from the
// request, so it is final (not retried on the other agent) and its input
// tokens count against the key's daily budget: the backend computed it, and
// an uncharged refusal could be repeated for ever.
func TestEmbeddingsAnswerAboveCapIsFinalAndCharged(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"object":"list","data":[{"id":"embed-m","object":"model"}]}`)
	})
	mux.HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"object":"list","data":[{"index":0,"embedding":[%s0.1]}],"usage":{"prompt_tokens":5,"total_tokens":5}}`, strings.Repeat("0.123456,", 8<<10))
	})
	backend := httptest.NewServer(mux)
	t.Cleanup(backend.Close)

	const key = "sk-response-cap-key-0123456789abcdef"
	base, cfg := startRouterWith(t, routerOpts{
		AuthYAML: writeAuthYAML(testKey{Token: key, Owner: "t", Name: "k", RPM: 1000, TPD: 40}),
		AdminKey: "admin-response-cap-0123456789abcdef",
		Mutate:   func(c *config.Config) { c.MaxAgentResponseBytes = 16 << 10 },
	})
	startEngineAgent(t, cfg, backend.URL, &agent.VLLMEngine{}, "embed-m", domain.CapabilityEmbedding)
	startAgentWithEngine(t, cfg, backend.URL, filepath.Join(t.TempDir(), "second.key"), &agent.VLLMEngine{}, func(c *config.AgentConfig) {
		c.Model, c.Capability = "embed-m", domain.CapabilityEmbedding
	})
	waitFor(t, 30*time.Second, "two embeddings agents", func() bool { return healthyAgentsAs(base, key, "embed-m") == 2 })

	const body = `{"model":"embed-m","input":"hello world, this is a batch"}`
	refused := 0
	for i := 0; i < 60; i++ {
		status, _, code := postPooling(t, base, key, "/v1/embeddings", body)
		if status == http.StatusTooManyRequests && code == string(domain.ErrCodeTokenLimitExceeded) {
			break // the daily budget is spent: the refused answers were charged
		}
		if status != http.StatusBadGateway || code != string(domain.ErrCodeBackendError) {
			t.Fatalf("request %d: %d %s, want 502 backend_error", i+1, status, code)
		}
		refused++
	}
	if refused == 0 || refused == 60 {
		t.Fatalf("%d answers above the cap refused and the daily budget of 40 tokens never ran out: they are not charged", refused)
	}
	if n := int(hits.Load()); n != refused {
		t.Fatalf("the backend was called %d times for %d requests, want one call each (no retry)", n, refused)
	}
}

// A chat answer above the cap is an agent failure, as any answer the router
// cannot use: no chat request asks for one. The request is retried on the
// other agent and fails without being answered 200.
func TestChatAnswerAboveCapIsAnAgentFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"x","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
			stubModel, strings.Repeat("A", 64<<10))
	})
	backend := httptest.NewServer(mux)
	t.Cleanup(backend.Close)

	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) { c.MaxAgentResponseBytes = 16 << 10 }})
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "a.key"))
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "b.key"))
	waitFor(t, 30*time.Second, "agents", func() bool { return healthyAgentsAs(base, "", stubModel) == 2 })

	resp, err := postChat(base, false)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode < 500 || len(got) > 16<<10 {
		t.Fatalf("got %d with %d bytes, want a 5xx and no oversized body", resp.StatusCode, len(got))
	}
	if n := hits.Load(); n < 2 {
		t.Fatalf("the backend was called %d time(s), want a retry on the other agent", n)
	}
}
