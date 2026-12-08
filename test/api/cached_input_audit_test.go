// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"io"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/domain"
)

// TestChatAudit_CachedInput: the audit line of a chat request records the
// prompt tokens the engine reported serving from its prefix cache, next to
// the input tokens, and whether the engine reported them ("exact") or not
// ("unknown", 0: the whole input is billed). Non-streaming responses carry
// the count in their usage; streamed ones in the totals the processor's meter
// publishes. A count above the input is bounded to it; a usage the router
// had to estimate has no cache hit to bill.
func TestChatAudit_CachedInput(t *testing.T) {
	stream := func(prompt, cached int64, known bool) func(*domain.PendingRequest) *domain.ChatResponse {
		return func(p *domain.PendingRequest) *domain.ChatResponse {
			p.StreamedPromptTokens.Store(prompt)
			p.StreamedCompletionTokens.Store(5)
			p.StreamedPromptExact.Store(true)
			p.StreamedCachedTokens.Store(cached)
			p.StreamedCachedKnown.Store(known)
			return &domain.ChatResponse{Body: io.NopCloser(strings.NewReader("data: [DONE]\n\n"))}
		}
	}
	nonStream := func(u domain.Usage) func(*domain.PendingRequest) *domain.ChatResponse {
		return func(*domain.PendingRequest) *domain.ChatResponse {
			return &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)), Usage: u}
		}
	}
	for _, tc := range []struct {
		name    string
		respond func(*domain.PendingRequest) *domain.ChatResponse
		input   int64
		cached  int64
		source  string
	}{
		{"non-stream, cached_tokens reported",
			nonStream(domain.Usage{PromptTokens: 100, CompletionTokens: 5, TotalTokens: 105, CachedTokens: 64, CachedKnown: true}), 100, 64, "exact"},
		{"non-stream, reported zero",
			nonStream(domain.Usage{PromptTokens: 100, CompletionTokens: 5, TotalTokens: 105, CachedKnown: true}), 100, 0, "exact"},
		{"non-stream, no cache info",
			nonStream(domain.Usage{PromptTokens: 100, CompletionTokens: 5, TotalTokens: 105}), 100, 0, "unknown"},
		{"non-stream, cached above the input",
			nonStream(domain.Usage{PromptTokens: 100, CompletionTokens: 5, TotalTokens: 105, CachedTokens: 150, CachedKnown: true}), 100, 100, "exact"},
		{"stream, cached reported", stream(100, 80, true), 100, 80, "exact"},
		{"stream, no cache info", stream(100, 0, false), 100, 0, "unknown"},
		{"stream, cached above the input", stream(100, 150, true), 100, 100, "exact"},
	} {
		q := make(chan *domain.PendingRequest, 1)
		h := learnHandler(q, nil)
		c, _ := newCtx("/v1/chat/completions", []byte(`{"model":"`+b2Model+`","messages":[{"role":"user","content":"hi"}]}`))
		done := make(chan struct{})
		go func() { h.Passthrough(c); close(done) }()
		select {
		case pending := <-q:
			pending.Response <- tc.respond(pending)
		case <-time.After(time.Second):
			t.Fatalf("%s: request was not enqueued", tc.name)
		}
		<-done
		if got, _ := c.Get("audit_input_tokens"); got != tc.input {
			t.Errorf("%s: input_tokens %v, want %d", tc.name, got, tc.input)
		}
		if got, _ := c.Get("audit_cached_input_tokens"); got != tc.cached {
			t.Errorf("%s: cached_input_tokens %v, want %d", tc.name, got, tc.cached)
		}
		if got := c.GetString("audit_cached_source"); got != tc.source {
			t.Errorf("%s: cached_source %q, want %q", tc.name, got, tc.source)
		}
	}
}
