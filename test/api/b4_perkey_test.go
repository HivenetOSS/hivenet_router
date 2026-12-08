// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package api_test contains black-box tests for the serverless per-key caps
// (B4): the per-key occupancy share and the input-token-per-minute rate, plus
// the guarantee that a reserved-mode replica bypasses all of them.
package api_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/admission"
	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/policy"

	"github.com/gin-gonic/gin"
)

// newB4Handlers builds a Handlers with a global occupancy controller (sized so
// only the per-key caps bind), a per-key occupancy controller, and a per-minute
// (ITPM/OTPM) limiter, serving pol for every model.
func newB4Handlers(q chan *domain.PendingRequest, pol *policy.Policy) *api.Handlers {
	exec := policy.NewExecutor(nil, nil, pol, 0, 0)
	return api.NewHandlers(
		nil, nil, q, time.Second,
		exec, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil,
		admission.NewController(1.0, 0), // global budget (fraction 1)
		nil,                             // engine pressure
		admission.NewController(1.0, 0), // per-key occupancy share
		auth.NewMinuteRateLimiter(),     // ITPM/OTPM
		nil,                             // admission reject callback
		nil,                             // estimator
	)
}

// withKey stamps the caller identity and resolved quota limits a serverless
// request would carry.
func withKey(c *gin.Context, limits auth.QuotaLimits) {
	c.Set("tenant_id", "t1")
	c.Set("key_id", "k1")
	c.Set("quota_limits", limits)
}

func serverless(admitBudget int) *policy.Policy {
	return &policy.Policy{Mode: policy.ModeServerless, AdmitBudgetTokens: admitBudget}
}

// TestB4_PerKeyOccupancyShare_DeniesOverShare verifies a key whose in-flight
// footprint would exceed max_occupancy_share × admit_budget_tokens is denied with
// 429 rate_limit_exceeded, even though the global budget has room.
func TestB4_PerKeyOccupancyShare_DeniesOverShare(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newB4Handlers(q, serverless(1000)) // global budget 1000
	// share 0.40 → per-key budget 400. The key already holds 400 (input 4 +
	// max_tokens 396); the next 504 does not fit its share, though the global
	// budget has room.
	share := func(c *gin.Context) { withKey(c, auth.QuotaLimits{MaxOccupancyShare: 0.40}) }
	holdBudget(t, h, q, b2Body(396), share)
	c, w := newCtx("/v1/chat/completions", b2Body(500))
	withKey(c, auth.QuotaLimits{MaxOccupancyShare: 0.40})

	h.Passthrough(c)

	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 over per-key share, got %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), string(domain.ErrCodeRateLimitExceeded)) {
		t.Errorf("expected %q in body, got %s", domain.ErrCodeRateLimitExceeded, w.Body.String())
	}
	if len(q) != 1 { // the request holding the key's share
		t.Errorf("a denied request must not be queued, depth=%d", len(q))
	}
}

// TestB4_WithinShare_Passes verifies a request within the per-key share admits.
func TestB4_WithinShare_Passes(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newB4Handlers(q, serverless(1000))
	// footprint = 4 + 300 = 304 <= per-key budget 400.
	c, w := newCtx("/v1/chat/completions", b2Body(300))
	withKey(c, auth.QuotaLimits{MaxOccupancyShare: 0.40})

	runAndRespond(t, h, c, q)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200 within the per-key share, got %d", w.Code)
	}
}

// TestB4_ITPMDeniesOverRate verifies the per-key input-token-per-minute cap
// denies a request whose input exceeds the remaining rate with 429.
func TestB4_ITPMDeniesOverRate(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newB4Handlers(q, serverless(0)) // no occupancy budget; only ITPM gates
	// content 40 chars → input estimate 40/4 + 4 = 14 tokens, over the ITPM burst of 10.
	c, w := newCtx("/v1/chat/completions", textBody(40, 0))
	withKey(c, auth.QuotaLimits{InputTokensPerMinute: 10})

	h.Passthrough(c)

	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 over ITPM, got %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), string(domain.ErrCodeRateLimitExceeded)) {
		t.Errorf("expected %q in body, got %s", domain.ErrCodeRateLimitExceeded, w.Body.String())
	}
}

// TestB4_ITPMChargesBackendPromptTokens: the input-tokens-per-minute bucket
// counts the prompt the backend reports, not only the admission estimate. A
// 40-character prompt is estimated at 14 tokens and admitted under an ITPM of
// 100; the backend reports 95, so after the response the 81 tokens beyond
// the estimate are charged, and the same request is refused next.
func TestB4_ITPMChargesBackendPromptTokens(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newB4Handlers(q, serverless(0))
	limits := auth.QuotaLimits{InputTokensPerMinute: 100}
	c, w := newCtx("/v1/chat/completions", textBody(40, 0))
	withKey(c, limits)
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	select {
	case pending := <-q:
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)),
			Usage: domain.Usage{PromptTokens: 95, CompletionTokens: 1, TotalTokens: 96}}
	case <-time.After(time.Second):
		t.Fatal("request was not enqueued")
	}
	<-done
	if w.Code != http.StatusOK {
		t.Fatalf("first request: %d, want 200", w.Code)
	}
	c2, w2 := newCtx("/v1/chat/completions", textBody(40, 0))
	withKey(c2, limits)
	h.Passthrough(c2)
	if w2.Code != http.StatusTooManyRequests {
		t.Errorf("after the backend counted 95 prompt tokens against an ITPM of 100: %d, want 429", w2.Code)
	}
}

// TestB4_ReservedModeBypassesAllCaps verifies a reserved-mode replica ignores all
// four B4 caps: a request that would breach the per-key share AND the ITPM cap is
// admitted anyway (only the global circuit breaker applies on reserved replicas).
func TestB4_ReservedModeBypassesAllCaps(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	// Reserved (default mode) with a large global budget so B2 doesn't gate.
	h := newB4Handlers(q, &policy.Policy{AdmitBudgetTokens: 1_000_000})
	// These caps WOULD deny under serverless: tiny share and tiny ITPM.
	c, w := newCtx("/v1/chat/completions", textBody(40, 500)) // input 14, footprint 514
	withKey(c, auth.QuotaLimits{MaxOccupancyShare: 0.0001, InputTokensPerMinute: 2, OutputTokensPerMinute: 2})

	runAndRespond(t, h, c, q)
	if w.Code != http.StatusOK {
		t.Errorf("reserved mode must bypass all B4 caps; expected 200, got %d", w.Code)
	}
}

// TestB4_FullContextRequestPassesAllCaps verifies a legitimate request passes all
// serverless caps when they are sized to admit it (D16: never throttle legit
// traffic) — the caps admit a normal request rather than clamping it.
func TestB4_FullContextRequestPassesAllCaps(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newB4Handlers(q, serverless(1_000_000)) // roomy global + per-key budgets
	c, w := newCtx("/v1/chat/completions", textBody(40, 100))
	withKey(c, auth.QuotaLimits{
		MaxOccupancyShare:     0.64,
		InputTokensPerMinute:  519_540,
		OutputTokensPerMinute: 47_424,
	})

	runAndRespond(t, h, c, q)
	if w.Code != http.StatusOK {
		t.Errorf("a legit serverless request must pass all B4 caps; expected 200, got %d", w.Code)
	}
}

// TestB4_ITPMDenialDoesNotChargeDailyBudget verifies the gate order: a request
// rejected by the per-key input-rate cap must not have spent the tenant's daily
// token budget (the per-minute caps are enforced before the daily charge).
func TestB4_ITPMDenialDoesNotChargeDailyBudget(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	exec := policy.NewExecutor(nil, nil, serverless(0), 0, 0)
	lim := &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000}
	h := api.NewHandlers(
		nil, nil, q, time.Second,
		exec, nil, lim,
		nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, auth.NewMinuteRateLimiter(), nil, nil,
	)
	c, w := newCtx("/v1/chat/completions", textBody(40, 0)) // input 14 > ITPM burst 10
	withKey(c, auth.QuotaLimits{TokensPerDay: 1_000_000, InputTokensPerMinute: 10})

	h.Passthrough(c)

	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 from ITPM, got %d", w.Code)
	}
	if lim.inputCalls != 0 {
		t.Errorf("an ITPM-denied request must not charge the daily budget; AllowInputTokens called %d times", lim.inputCalls)
	}
}

// runAndRespond runs Passthrough in a goroutine, answers the queued request, and
// waits for completion — the shared drive-to-success helper for admit tests.
func runAndRespond(t *testing.T, h *api.Handlers, c *gin.Context, q chan *domain.PendingRequest) {
	t.Helper()
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	select {
	case pending := <-q:
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{"ok":true}`))}
	case <-time.After(time.Second):
		t.Fatal("request was not enqueued")
	}
	<-done
}

// TestB4_ShareScalesWithHealthyReplicas verifies the per-key occupancy share is
// a fraction of the replica-scaled pool budget — the same pool the global gate
// admits against — so a key's slice grows with the pool. With two healthy
// replicas, share 0.40 of a 1000-per-replica budget is 800; a 504-token
// footprint that a single replica's share (400) would deny must pass.
func TestB4_ShareScalesWithHealthyReplicas(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	exec := policy.NewExecutor(nil, nil, serverless(1000), 0, 0)
	h := api.NewHandlers(
		nil, nil, q, time.Second,
		exec, nil, nil,
		nil, nil, nil, nil, nil, nil,
		func(string) int { return 2 }, nil,
		admission.NewController(1.0, 0),
		nil,
		admission.NewController(1.0, 0),
		auth.NewMinuteRateLimiter(),
		nil, nil,
	)
	c, w := newCtx("/v1/chat/completions", b2Body(500)) // footprint 504
	withKey(c, auth.QuotaLimits{MaxOccupancyShare: 0.40})

	runAndRespond(t, h, c, q)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200 within the scaled per-key share, got %d", w.Code)
	}
}
