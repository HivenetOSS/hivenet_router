// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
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
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, want 200; body: %s", resp.StatusCode, body)
		}
		scanner := bufio.NewScanner(resp.Body)
		var dataLines int
		var streamedContent bytes.Buffer
		var sawDone bool
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			data := strings.TrimPrefix(line, "data: ")
			if data == "[DONE]" {
				sawDone = true
				break
			}
			dataLines++
			var chunk struct {
				Choices []struct {
					Delta struct {
						Content string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				t.Fatalf("decode SSE chunk: %v; data: %s", err, data)
			}
			for _, choice := range chunk.Choices {
				streamedContent.WriteString(choice.Delta.Content)
			}
		}
		if dataLines == 0 {
			t.Fatal("no SSE data chunks received")
		}
		if !sawDone {
			t.Fatal("stream ended without [DONE]")
		}
		if got := streamedContent.String(); got != "PONG" {
			t.Fatalf("streamed content = %q, want PONG", got)
		}
	})
}
