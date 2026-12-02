// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/billing"
	"hivenet_router/internal/domain"
)

// billingService answers lookups from a fixed table and records usage.
type billingService struct {
	srv   *httptest.Server
	mu    sync.Mutex
	users map[string]billing.Snapshot
	usage []billing.UsageRecord
}

func newBillingService(t *testing.T, users ...billing.Snapshot) *billingService {
	b := &billingService{users: map[string]billing.Snapshot{}}
	for _, u := range users {
		b.users[string(u.UserID)] = u
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		s, ok := b.users[r.PathValue("id")]
		b.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		s.Prices = map[string]billing.Price{"*": {Output: 1}} // the service owns pricing
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("POST /usage", func(w http.ResponseWriter, r *http.Request) {
		var batch billing.UsageBatch
		_ = json.NewDecoder(r.Body).Decode(&batch)
		b.mu.Lock()
		b.usage = append(b.usage, batch.Records...)
		b.mu.Unlock()
	})
	mux.HandleFunc("POST /subs", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{}`)) })
	mux.HandleFunc("GET /push", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	b.srv = httptest.NewServer(mux)
	t.Cleanup(b.srv.Close)
	return b
}

func (b *billingService) final(id string) (billing.UsageRecord, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.usage {
		if r.Final && r.RequestID == id {
			return r, true
		}
	}
	return billing.UsageRecord{}, false
}

func newBillingGate(t *testing.T, url string) *billing.Gate {
	t.Helper()
	g, err := billing.New(billing.Config{URLs: []string{url}, RouterID: "r-test",
		DrainInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	t.Cleanup(g.Close)
	return g
}

// TestPassthrough_BillingRefusesBlockedUser: a tenant the billing service
// blocks gets 402 insufficient_credits and is never queued.
func TestPassthrough_BillingRefusesBlockedUser(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: false, Reason: "no_credits", Version: 1})
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))

	c, w := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	c.Set("tenant_id", "acme")
	h.Passthrough(c)

	if w.Code != http.StatusPaymentRequired {
		t.Fatalf("status %d, want 402; body %s", w.Code, w.Body.String())
	}
	var body domain.RouterErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Error == nil ||
		body.Error.Code != domain.ErrCodeInsufficientCredits {
		t.Fatalf("body %s, want code %s", w.Body.String(), domain.ErrCodeInsufficientCredits)
	}
	if len(q) != 0 {
		t.Fatal("a refused request was queued")
	}
}

// TestPassthrough_BillingFailClosed: with the billing service unreachable
// and nothing cached, the request is refused with 503 and Retry-After.
func TestPassthrough_BillingFailClosed(t *testing.T) {
	svc := newBillingService(t)
	g := newBillingGate(t, svc.srv.URL)
	svc.srv.Close()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(g)

	c, w := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	c.Set("tenant_id", "newcomer")
	h.Passthrough(c)

	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Fatalf("status %d, Retry-After %q; want 503 with Retry-After", w.Code, w.Header().Get("Retry-After"))
	}
	if len(q) != 0 {
		t.Fatal("a refused request was queued")
	}
}

// TestPassthrough_BillingRecordsUsage: an admitted request carries the
// billing meter to the processor, and its usage is drained as a final record
// once the response is written.
func TestPassthrough_BillingRecordsUsage(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: true, Amount: 1000, Subscribers: 1, Version: 1})
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))

	c, w := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	c.Set("tenant_id", "acme")
	c.Set("key_id", "key-1")
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()

	var id string
	select {
	case pending := <-q:
		if pending.Usage == nil {
			t.Fatal("admitted request has no billing meter")
		}
		id = pending.ID
		pending.Response <- &domain.ChatResponse{
			RawBytes:    []byte(`{"ok":true}`),
			ProcessedBy: "agent-1",
			Usage:       domain.Usage{PromptTokens: 11, CompletionTokens: 22, TotalTokens: 33},
		}
	case <-time.After(2 * time.Second):
		t.Fatal("admitted request was not queued")
	}
	<-done
	if w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if r, ok := svc.final(id); ok {
			if r.UserID != "acme" || r.KeyID != "key-1" || r.InputTokens != 11 || r.OutputTokens != 22 ||
				!r.Exact || r.Outcome != billing.OutcomeOK {
				t.Fatalf("final record %+v", r)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no final usage record reached the billing service")
}

// TestPassthrough_BillingOffByDefault: without SetBilling nothing changes:
// the request is queued and carries no meter.
func TestPassthrough_BillingOffByDefault(t *testing.T) {
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	c, _ := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	select {
	case pending := <-q:
		if pending.Usage != nil {
			t.Fatal("billing meter set with billing off")
		}
		pending.Response <- &domain.ChatResponse{RawBytes: []byte(`{}`)}
	case <-time.After(2 * time.Second):
		t.Fatal("request not queued")
	}
	<-done
}

// TestPassthrough_BillingReservedNeverCallsService: a key with a reservation
// runs on dedicated replicas and is never billed through the service: no
// lookup, no meter, no usage.
func TestPassthrough_BillingReservedNeverCallsService(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/push" {
			calls.Add(1)
		}
		http.Error(w, "should not be called", http.StatusTeapot)
	}))
	defer srv.Close()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, srv.URL))

	c, w := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	c.Set("tenant_id", "acme")
	c.Set("reservation", "acme-dedicated")
	done := make(chan struct{})
	go func() { h.Passthrough(c); close(done) }()
	select {
	case pending := <-q:
		if pending.Usage != nil {
			t.Fatal("reserved request carries a billing meter")
		}
		pending.Response <- &domain.ChatResponse{RawBytes: []byte(`{}`), ProcessedBy: "agent-1",
			Usage: domain.Usage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2}}
	case <-time.After(2 * time.Second):
		t.Fatalf("reserved request not queued (status %d)", w.Code)
	}
	<-done
	time.Sleep(100 * time.Millisecond) // a drain would have run by now
	if n := calls.Load(); n != 0 {
		t.Fatalf("reserved traffic made %d calls to the billing service", n)
	}
	if v, _ := c.Get("audit_billing_mode"); v != "reserved" {
		t.Fatalf("billing_mode = %v, want reserved", v)
	}
}

// TestPassthrough_BillingRefusesAnonymous: with billing on, a request with no
// account to bill (API auth off) is refused without asking the service.
func TestPassthrough_BillingRefusesAnonymous(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/push" {
			calls.Add(1)
		}
		http.Error(w, "should not be called", http.StatusTeapot)
	}))
	defer srv.Close()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, srv.URL))

	c, w := newCtx("/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	h.Passthrough(c) // no tenant_id: anonymous
	if w.Code != http.StatusPaymentRequired {
		t.Fatalf("status %d, want 402; body %s", w.Code, w.Body.String())
	}
	if len(q) != 0 {
		t.Fatal("an anonymous request was queued")
	}
	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Fatalf("anonymous request made %d calls to the billing service", n)
	}
}
