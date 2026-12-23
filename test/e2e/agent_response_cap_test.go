// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// A non-streaming answer above HIVENET_ROUTER_MAX_AGENT_RESPONSE_BYTES gets
// 502 backend_error through the real dispatch: it is final, not retried on
// another agent and not turned into 503 no_agents_available.
func TestAgentResponseAboveCapIsFinal502(t *testing.T) {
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
	waitFor(t, 30*time.Second, "agents", func() bool { return modelHealthy(base) })

	resp, err := postChat(base, false)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	if resp.StatusCode != http.StatusBadGateway || body.Error.Code != "backend_error" {
		t.Fatalf("got %d %q, want 502 backend_error", resp.StatusCode, body.Error.Code)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("the backend was called %d times, want 1 (no retry)", n)
	}
}
