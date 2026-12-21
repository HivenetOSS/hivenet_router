// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
	"hivenet_router/test/contenttest"
)

// TestBackendError_NeverPrinted: a backend error holds the backend's body,
// which may echo the prompt; printed with fmt (by value or by pointer) it
// shows none of it.
func TestBackendError_NeverPrinted(t *testing.T) {
	const marker = "canary-agent-91d3"
	be := &agent.BackendError{HTTPStatus: 400, Body: domain.NewContent([]byte("bad input: " + marker))}
	contenttest.NeverPrinted(t, marker, map[string]any{"BackendError": be, "BackendError value": *be})
}

// TestInfinity_ChatRefusalQuotesNothing: the Infinity engine refuses a chat
// with a router-sourced error, which logs and spans show: it names the
// engine, never the request it refused.
func TestInfinity_ChatRefusalQuotesNothing(t *testing.T) {
	const marker = "canary-infinity-3c8e"
	req := domain.ChatRequest{Model: "m", Messages: []domain.ChatCompletionMessage{{Role: "user", Content: marker}},
		RawBytes: domain.NewContent([]byte(`{"messages":[{"role":"user","content":"` + marker + `"}]}`))}
	_, _, err := (&agent.InfinityEngine{}).ForwardChat(context.Background(), "http://unused", http.DefaultClient, "m", req)
	re, ok := err.(*domain.RouterError)
	if !ok || re.Source != domain.SourceRouter || re.Code != domain.ErrCodeRequestInvalid {
		t.Fatalf("err %v, want a router-sourced request_invalid", err)
	}
	contenttest.NeverPrinted(t, marker, map[string]any{"error": err})
	if strings.Contains(re.Message.Reveal(), marker) {
		t.Errorf("the refusal quotes the request: %s", re.Message.Reveal())
	}
}
