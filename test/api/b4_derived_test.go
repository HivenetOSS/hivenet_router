// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Black-box tests for the serverless per-key limits a model derives from its
// certified limits (policy certified block): they bound a key that sets no
// limits of its own, a key's own value wins, the key's factor scales them,
// the per-model request bucket is apart from every other bucket, and a
// reserved pool is never charged.
package api_test

import (
	"context"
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

// certifiedPolicy is a serverless policy whose certified block derives,
// per key: share = max(100/1000, 0.40) = 0.40, ITPM = clamp(0.40×50,
// 2×10, 50) = 20, OTPM = 0.40×40 = 16, RPM = 2×ceil(sellableRPM).
func certifiedPolicy(sellableRPM float64) *policy.Policy {
	return &policy.Policy{
		Mode:              policy.ModeServerless,
		AdmitBudgetTokens: 1000,
		MaxInputTokens:    10,
		Certified: &policy.CertifiedLimits{
			MaxModelLen: 100, ITPMCeiling: 50, OTPMCeiling: 40, SellableRPM: sellableRPM,
		},
	}
}

// derivedHandlers wires every B4 dependency: the global and per-key
// occupancy controllers, the per-minute token limiter and the request-rate
// limiter (both returned so a test can read their buckets), and a reject
// callback recording the last reason.
func derivedHandlers(q chan *domain.PendingRequest, pol *policy.Policy, reason *string) (*api.Handlers, *auth.MinuteRateLimiter, *auth.InMemoryLimiter) {
	minute := auth.NewMinuteRateLimiter()
	rpm := auth.NewInMemoryLimiter()
	h := api.NewHandlers(
		nil, nil, q, time.Second,
		policy.NewExecutor(nil, nil, pol, 0, 0), nil, rpm,
		nil, nil, nil, nil, nil, nil, nil, nil,
		admission.NewController(1.0, 0), nil,
		admission.NewController(1.0, 0), minute,
		func(r, _ string) {
			if reason != nil {
				*reason = r
			}
		}, nil,
	)
	return h, minute, rpm
}

// sendDerived serves one chat request (content of n characters: n/4 + 4 estimated
// input tokens) for the key with the given limits and answers it when it
// is queued. It returns the status.
func sendDerived(t *testing.T, h *api.Handlers, q chan *domain.PendingRequest, path string, n int, limits auth.QuotaLimits, prep ...func(*gin.Context)) *responseOf {
	t.Helper()
	c, w := newCtx(path, textBody(n, 0))
	withKey(c, limits)
	for _, p := range prep {
		p(c)
	}
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	select {
	case pending := <-q:
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`))}
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("request neither answered nor queued")
	}
	<-done
	return &responseOf{code: w.Code, body: w.Body.String(), retryAfter: w.Header().Get("Retry-After")}
}

type responseOf struct {
	code       int
	body       string
	retryAfter string
}

// A key with no limits of its own is bounded by its model's derived ITPM
// (20): a 14-token request passes, the next one does not.
func TestB4Derived_ITPMDefaultBindsKeyWithoutValues(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), &reason)
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, auth.QuotaLimits{}); r.code != http.StatusOK {
		t.Fatalf("first request: %d, want 200", r.code)
	}
	r := sendDerived(t, h, q, "/v1/chat/completions", 40, auth.QuotaLimits{})
	if r.code != http.StatusTooManyRequests || reason != "b4_itpm" {
		t.Fatalf("second request: %d reason %q, want 429 b4_itpm", r.code, reason)
	}
	if r.retryAfter != "1" || !strings.Contains(r.body, string(domain.ErrCodeRateLimitExceeded)) {
		t.Errorf("want rate_limit_exceeded with Retry-After 1, got %q %s", r.retryAfter, r.body)
	}
}

// Without the certified block the same key is unlimited: the behaviour
// before derived limits existed.
func TestB4Derived_NoCertifiedNoLimit(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	pol := certifiedPolicy(100)
	pol.Certified = nil
	h, _, _ := derivedHandlers(q, pol, nil)
	for i := 0; i < 5; i++ {
		if r := sendDerived(t, h, q, "/v1/chat/completions", 40, auth.QuotaLimits{}); r.code != http.StatusOK {
			t.Fatalf("request %d: %d, want 200", i, r.code)
		}
	}
}

// The key's own ITPM wins over the derived one.
func TestB4Derived_KeyValueWins(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), nil)
	own := auth.QuotaLimits{InputTokensPerMinute: 1000}
	for i := 0; i < 3; i++ {
		if r := sendDerived(t, h, q, "/v1/chat/completions", 40, own); r.code != http.StatusOK {
			t.Fatalf("request %d: %d, want 200 under the key's own ITPM", i, r.code)
		}
	}
}

// A factor of 2 doubles the derived ITPM to 40: two 14-token requests pass,
// the third does not.
func TestB4Derived_FactorScales(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), nil)
	key := auth.QuotaLimits{ServerlessLimitFactor: 2}
	for i := 0; i < 2; i++ {
		if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusOK {
			t.Fatalf("request %d: %d, want 200", i, r.code)
		}
	}
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusTooManyRequests {
		t.Fatalf("third request: %d, want 429", r.code)
	}
}

// A per-model-shape key (quota.per_model) gets the derived limits too.
func TestB4Derived_PerModelKey(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), &reason)
	key := auth.QuotaLimits{PerModel: map[string]auth.PerModelQuotaLimits{"m": {RequestsPerMinutePerReplica: 100, TokensPerDay: 1 << 30}}}
	sendDerived(t, h, q, "/v1/chat/completions", 40, key)
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusTooManyRequests || reason != "b4_itpm" {
		t.Fatalf("second request: %d reason %q, want 429 b4_itpm", r.code, reason)
	}
}

// The derived occupancy share (0.40 of 1000) bounds a key with no share.
func TestB4Derived_OccupancyShareDefault(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), &reason)
	key := func(c *gin.Context) { withKey(c, auth.QuotaLimits{InputTokensPerMinute: 1 << 20}) }
	holdBudget(t, h, q, b2Body(396), key) // footprint 400: the key's whole share
	c, w := newCtx("/v1/chat/completions", b2Body(100))
	key(c)
	h.Passthrough(c)
	if w.Code != http.StatusTooManyRequests || reason != "b4_occupancy" {
		t.Fatalf("over the derived share: %d reason %q, want 429 b4_occupancy", w.Code, reason)
	}
}

// The per-(key, model) request bucket: RPM = 2 × ceil(0.4) = 2, so the third
// request in a burst is refused with b4_rpm, and told to retry when one
// request has refilled: 60 / 2 = 30 s.
func TestB4Derived_RequestRate(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(0.4), &reason)
	key := auth.QuotaLimits{InputTokensPerMinute: 1 << 20, OutputTokensPerMinute: 1 << 20}
	for i := 0; i < 2; i++ {
		if r := sendDerived(t, h, q, "/v1/chat/completions", 4, key); r.code != http.StatusOK {
			t.Fatalf("request %d: %d, want 200", i, r.code)
		}
	}
	r := sendDerived(t, h, q, "/v1/chat/completions", 4, key)
	if r.code != http.StatusTooManyRequests || reason != "b4_rpm" || r.retryAfter != "30" {
		t.Fatalf("third request: %d reason %q Retry-After %q, want 429 b4_rpm with Retry-After 30", r.code, reason, r.retryAfter)
	}
}

// A request refused by the request bucket spends nothing of the input
// bucket: with a factor of 0.5 the RPM is 1; the second request is refused
// and the key's ITPM bucket still holds what the first left.
func TestB4Derived_RequestRefusalSpendsNoInputTokens(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h, minute, _ := derivedHandlers(q, certifiedPolicy(1), nil) // RPM 2 × 0.5 = 1
	key := auth.QuotaLimits{InputTokensPerMinute: 28, ServerlessLimitFactor: 0.5}
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusOK {
		t.Fatalf("first request: %d", r.code)
	}
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusTooManyRequests {
		t.Fatalf("second request: %d, want 429 from the request bucket", r.code)
	}
	if !minute.AllowInputTokens("t1", "k1", "m", 28, 14) {
		t.Error("the refused request was charged to the input bucket")
	}
}

// The per-model request bucket never collides with the per-model quota
// shape's own (key, model) bucket: draining one leaves the other full.
func TestB4Derived_RequestBucketApartFromPerModelBucket(t *testing.T) {
	l := auth.NewInMemoryLimiter()
	if ok, _, _ := l.AllowRequest("t1", "k1", "m", 1); !ok {
		t.Fatal("per-model bucket: first request refused")
	}
	if ok, _, _ := l.AllowRequest("t1", "k1", "m", 1); ok {
		t.Fatal("per-model bucket: not drained")
	}
	if !l.RequestAvailable("t1", "k1", auth.ServerlessRPMModel("m"), 1) {
		t.Fatal("the serverless request bucket shares the per-model bucket")
	}
	if ok, _, _ := l.AllowRequest("t1", "k1", auth.ServerlessRPMModel("m"), 1); !ok {
		t.Fatal("the serverless request bucket was charged by the per-model one")
	}
}

// count_tokens is exempt from every per-key rate, the derived request
// bucket included.
func TestB4Derived_CountTokensExempt(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h, _, _ := derivedHandlers(q, certifiedPolicy(0.4), nil) // RPM 2
	for i := 0; i < 4; i++ {
		if r := sendDerived(t, h, q, "/v1/messages/count_tokens", 40, auth.QuotaLimits{}); r.code != http.StatusOK {
			t.Fatalf("count_tokens %d: %d, want 200", i, r.code)
		}
	}
}

// Output tokens are charged to the derived OTPM (16): after a response
// with 100 completion tokens, the key's next request is refused.
func TestB4Derived_OutputRate(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), &reason)
	key := auth.QuotaLimits{InputTokensPerMinute: 1 << 20}
	c, w := newCtx("/v1/chat/completions", textBody(4, 0))
	withKey(c, key)
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	pending := <-q
	pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)),
		Usage: domain.Usage{PromptTokens: 5, CompletionTokens: 100, TotalTokens: 105}}
	<-done
	if w.Code != http.StatusOK {
		t.Fatalf("first request: %d", w.Code)
	}
	if r := sendDerived(t, h, q, "/v1/chat/completions", 4, key); r.code != http.StatusTooManyRequests || reason != "b4_otpm" {
		t.Fatalf("after 100 output tokens against an OTPM of 16: %d reason %q, want 429 b4_otpm", r.code, reason)
	}
}

// An embedding request is charged to the derived ITPM: 27 estimated input
// tokens over an ITPM of 20.
func TestB4Derived_EmbeddingsCharged(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(100), &reason)
	c, w := newCtx("/v1/embeddings", []byte(`{"model":"m","input":"`+strings.Repeat("a", 100)+`"}`))
	withKey(c, auth.QuotaLimits{})
	h.Embeddings(c)
	if w.Code != http.StatusTooManyRequests || reason != "b4_itpm" {
		t.Fatalf("embedding over the derived ITPM: %d reason %q, want 429 b4_itpm", w.Code, reason)
	}
}

// A reserved pool is never charged: the key's requests to its own replicas
// pass whatever the derived limits, and the backend's prompt count is not
// charged to the key's ITPM bucket after the response either.
func TestB4Derived_ReservedPoolNeverCharged(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h, minute, rpm := derivedHandlers(q, certifiedPolicy(0.4), nil)
	reserved := func(c *gin.Context) { c.Set("reservation", "acme") }
	key := auth.QuotaLimits{InputTokensPerMinute: 100}
	for i := 0; i < 4; i++ {
		c, w := newCtx("/v1/chat/completions", textBody(40, 0))
		withKey(c, key)
		reserved(c)
		done := make(chan struct{})
		go func() { h.Passthrough(c); close(done) }()
		pending := <-q
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)),
			Usage: domain.Usage{PromptTokens: 95, CompletionTokens: 1, TotalTokens: 96}}
		<-done
		if w.Code != http.StatusOK {
			t.Fatalf("reserved request %d: %d, want 200", i, w.Code)
		}
	}
	if !minute.AllowInputTokens("t1", "k1", "m", 100, 100) {
		t.Error("a reserved pool's request was charged to the key's ITPM bucket")
	}
	if !rpm.RequestAvailable("t1", "k1", auth.ServerlessRPMModel("m"), 2) {
		t.Error("a reserved pool's request was charged to the per-model request bucket")
	}
}

// Without authentication there is no key: the derived limits would put all
// anonymous traffic in one bucket, so they do not apply, as before derived
// limits existed.
func TestB4Derived_NoKeyNoDerivedLimits(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, _, _ := derivedHandlers(q, certifiedPolicy(0.4), &reason) // RPM 2, ITPM 20
	for i := 0; i < 5; i++ {
		c, w := newCtx("/v1/chat/completions", textBody(40, 0)) // 14 tokens each
		c.Set("tenant_id", "default")
		c.Set("key_id", "")
		c.Set("quota_limits", auth.QuotaLimits{})
		done := make(chan struct{})
		go func() { h.Passthrough(c); close(done) }()
		select {
		case p := <-q:
			p.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`))}
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("request neither answered nor queued")
		}
		<-done
		if w.Code != http.StatusOK {
			t.Fatalf("anonymous request %d: %d (reason %q), want 200", i, w.Code, reason)
		}
	}
}

// leaseFleet is a site of two routers whose shared store answers and
// never syncs during the test: each router may spend half of what a bucket
// held at the last sync (its per-sync lease).
type leaseFleet struct{}

func (leaseFleet) Record(byte, string, int, int) {}
func (leaseFleet) Size() int                     { return 2 }
func (leaseFleet) DegradedEpoch() uint64         { return 0 }
func (leaseFleet) SyncSeq() uint64               { return 1 }
func (leaseFleet) Silent() int                   { return 0 }
func (leaseFleet) SilentEpoch() uint64           { return 0 }
func (leaseFleet) ResyncEpoch() uint64           { return 0 }
func (leaseFleet) DailyTotal(context.Context, string) (int, string, error) {
	return 0, "", nil
}

// With shared counters a router's request bucket can still hold tokens
// while its per-sync lease is spent: the request is refused by the request
// bucket before the input bucket is charged, so the refusal spends no
// input tokens.
func TestB4Derived_RequestLeaseRefusalSpendsNoInputTokens(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	var reason string
	h, minute, rpm := derivedHandlers(q, certifiedPolicy(5), &reason) // RPM 10, lease 10/2 = 5
	rpm.SetFleet(leaseFleet{})
	key := auth.QuotaLimits{InputTokensPerMinute: 6 * 14, OutputTokensPerMinute: 1 << 20}
	for i := 0; i < 5; i++ {
		if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusOK {
			t.Fatalf("request %d: %d, want 200", i, r.code)
		}
	}
	if r := sendDerived(t, h, q, "/v1/chat/completions", 40, key); r.code != http.StatusTooManyRequests || reason != "b4_rpm" {
		t.Fatalf("sixth request: %d reason %q, want 429 b4_rpm (lease spent)", r.code, reason)
	}
	if !minute.AllowInputTokens("t1", "k1", "m", 6*14, 14) {
		t.Error("the request refused by the lease was charged to the input bucket")
	}
}
