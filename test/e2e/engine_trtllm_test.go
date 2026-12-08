// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bytes"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"hivenet_router/internal/agent"
)

// TestTRTLLMRouterEndToEnd verifies the TRT-LLM engine routes regular and
// streaming chat completions through a real router and agent.
func TestTRTLLMRouterEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}

	baseURL, routerCfg := startRouter(t)
	backend := startStubBackend(t)
	startAgentWithEngine(t, routerCfg, backend.URL, filepath.Join(t.TempDir(), "agent_identity.key"), &agent.TRTLLMEngine{}, nil)
	waitFor(t, 30*time.Second, "TRT-LLM agent registered and healthy", func() bool {
		return modelHealthy(baseURL)
	})

	t.Run("non-streaming", func(t *testing.T) {
		resp, err := postChat(baseURL, false)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions: %v", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200; body: %s", resp.StatusCode, body)
		}
		if !bytes.Contains(body, []byte(`"content":"PONG"`)) {
			t.Fatalf("unexpected completion body: %s", body)
		}
	})

	t.Run("streaming", func(t *testing.T) {
		resp, err := postChat(baseURL, true)
		if err != nil {
			t.Fatalf("POST stream: %v", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200; body: %s", resp.StatusCode, body)
		}
		if !bytes.Contains(body, []byte("data: ")) {
			t.Fatal("no SSE data chunks received")
		}
		if !bytes.Contains(body, []byte("data: [DONE]")) {
			t.Fatalf("stream ended without [DONE]: %s", body)
		}
	})
}
