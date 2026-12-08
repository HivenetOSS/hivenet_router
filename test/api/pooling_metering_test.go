// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"net/http"
	"testing"
	"time"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"

	"github.com/gin-gonic/gin"
)

// servePooling sends body to an embeddings or rerank handler, answers the
// queued request with resp (after letting the test inspect the pending
// request), and returns the context and the recorded response.
func servePooling(t *testing.T, lim auth.RateLimiter, path, body string, inspect func(*domain.PendingRequest), resp *domain.ChatResponse) (*gin.Context, int, http.Header) {
	t.Helper()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, lim)
	c, w := newCtx(path, []byte(body))
	c.Set("quota_limits", auth.QuotaLimits{TokensPerDay: 1_000_000})
	done := make(chan struct{})
	go func() {
		if path == "/v1/rerank" {
			h.Rerank(c)
		} else {
			h.Embeddings(c)
		}
		close(done)
	}()
	select {
	case pending := <-q:
		if inspect != nil {
			inspect(pending)
		}
		pending.Response <- resp
	case <-done:
		return c, w.Code, w.Header()
	case <-time.After(time.Second):
		t.Fatal("request was neither queued nor answered")
	}
	<-done
	return c, w.Code, w.Header()
}

// TestPooling_HoldsEstimateBeforeSending: an embedding or rerank request
// holds its estimated input tokens on the daily budgets before it is queued;
// the processor settles the hold with the exact tokens after the response (or
// the estimate for a backend that reports none). A rerank counts the query
// once per document, and token IDs count as given.
func TestPooling_HoldsEstimateBeforeSending(t *testing.T) {
	for _, tc := range []struct {
		name, path, body string
		want             int
	}{
		// 23 bytes at 4 bytes per token, rounded up, plus [CLS] and [SEP].
		{"embedding text", "/v1/embeddings", `{"model":"e","input":"twenty-three bytes long"}`, 6 + 2},
		// 5 token IDs plus 2 special tokens for each of the 2 inputs.
		{"embedding token IDs", "/v1/embeddings", `{"model":"e","input":[[1,2,3],[4,5]]}`, 5 + 2*2},
		// (8+8) + (8+8) bytes for 2 pairs at 4 bytes per token, plus 4 special tokens per pair.
		{"rerank", "/v1/rerank", `{"model":"r","query":"12345678","documents":["abcdefgh","ijklmnop"]}`, 32/4 + 2*4},
	} {
		lim := &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 999_000}
		var pending *domain.PendingRequest
		_, code, hdr := servePooling(t, lim, tc.path, tc.body, func(p *domain.PendingRequest) { pending = p },
			&domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)), Usage: domain.Usage{PromptTokens: 7, TotalTokens: 7}})
		if code != http.StatusOK {
			t.Fatalf("%s: status %d", tc.name, code)
		}
		if lim.inputCalls != 1 || lim.chargedInput != tc.want {
			t.Errorf("%s: held %d in %d calls, want the estimate %d once", tc.name, lim.chargedInput, lim.inputCalls, tc.want)
		}
		if pending.EstimatedInputTokens != tc.want || pending.HeldInputTokens != tc.want || pending.DailyHold == nil {
			t.Errorf("%s: pending estimate %d held %d (hold %v), want %d", tc.name, pending.EstimatedInputTokens, pending.HeldInputTokens, pending.DailyHold, tc.want)
		}
		if pending.TokensPerDay != 1_000_000 {
			t.Errorf("%s: pending TokensPerDay %d, want the key's 1000000 (for the settle)", tc.name, pending.TokensPerDay)
		}
		if got := hdr.Get("X-RateLimit-Remaining-Tokens"); got != "999000" {
			t.Errorf("%s: X-RateLimit-Remaining-Tokens %q, want 999000 left after the hold", tc.name, got)
		}
		// No processor settled it here, so the handler frees it on its way out.
		if lim.released != 1 || len(lim.settled) != 0 {
			t.Errorf("%s: released %d settled %v, want the unsettled hold released", tc.name, lim.released, lim.settled)
		}
	}
}

// TestPooling_RefusedWhenBudgetSpent: a request whose estimate does not fit
// the daily budget gets 429 token_limit_exceeded, is never queued and is not
// charged.
func TestPooling_RefusedWhenBudgetSpent(t *testing.T) {
	lim := &fakeLimiter{remaining: 0, inAllowed: true}
	_, code, _ := servePooling(t, lim, "/v1/embeddings", `{"model":"e","input":"hello"}`, nil, nil)
	if code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", code)
	}
	if lim.inputCalls != 0 {
		t.Errorf("a refused request was charged (%d calls)", lim.inputCalls)
	}
}

// TestPooling_AuditUsage: the audit line gets the kind, the input tokens the
// processor counted, no output tokens, no cached input, and whether the count
// is the backend's; the remaining budget after the true-up is sent to the client.
func TestPooling_AuditUsage(t *testing.T) {
	for _, tc := range []struct {
		name, path, body, kind string
		estimated              bool
		source                 string
	}{
		{"embedding, backend usage", "/v1/embeddings", `{"model":"e","input":"hello"}`, "embedding", false, "exact"},
		{"rerank, estimated", "/v1/rerank", `{"model":"r","query":"q","documents":["d"]}`, "rerank", true, "estimated"},
	} {
		lim := &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 999}
		c, _, hdr := servePooling(t, lim, tc.path, tc.body,
			func(p *domain.PendingRequest) { p.RemainingTokens = 500 },
			&domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)), Usage: domain.Usage{PromptTokens: 26, TotalTokens: 26}, UsageEstimated: tc.estimated})
		if got := c.GetString("audit_kind"); got != tc.kind {
			t.Errorf("%s: kind %q, want %q", tc.name, got, tc.kind)
		}
		if got, _ := c.Get("audit_input_tokens"); got != int64(26) {
			t.Errorf("%s: input_tokens %v, want 26", tc.name, got)
		}
		if got, _ := c.Get("audit_output_tokens"); got != int64(0) {
			t.Errorf("%s: output_tokens %v, want 0", tc.name, got)
		}
		if got := c.GetString("audit_usage_source"); got != tc.source {
			t.Errorf("%s: usage_source %q, want %q", tc.name, got, tc.source)
		}
		// No pooling engine reports a prefix-cache hit: the whole input is billed.
		if got, _ := c.Get("audit_cached_input_tokens"); got != int64(0) || c.GetString("audit_cached_source") != "unknown" {
			t.Errorf("%s: cached_input_tokens %v cached_source %q, want 0 unknown", tc.name, got, c.GetString("audit_cached_source"))
		}
		if got := hdr.Get("X-RateLimit-Remaining-Tokens"); got != "500" {
			t.Errorf("%s: X-RateLimit-Remaining-Tokens %q, want the processor's 500", tc.name, got)
		}
	}
}
