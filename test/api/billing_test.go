// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"hivenet_router/internal/api"
	"hivenet_router/internal/billing"
	"hivenet_router/internal/domain"
)

const billedChat = `{"model":"m","messages":[{"role":"user","content":"hi"}]}`

// serveBilled runs one request through BillingAdmit and Passthrough, as the
// server chains them, with the caller identity the auth middleware would
// set (keys: tenant_id, key_id, reservation). It returns the gin context
// the handler saw, once the response is written.
func serveBilled(h *api.Handlers, path, body string, ids map[string]string) (*gin.Context, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	var seen *gin.Context
	r := gin.New()
	r.POST(path, func(c *gin.Context) {
		for k, v := range ids {
			c.Set(k, v)
		}
		seen = c
		c.Next()
	}, h.BillingAdmit(), h.Passthrough)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	return seen, w
}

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
	g, err := billing.New(billing.Config{URLs: []string{url}, RouterID: "r-test", AllowInsecure: true,
		DrainInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	t.Cleanup(g.Close)
	return g
}

// countUserCalls is a billing service that counts calls about users
// (lookups, subscriptions, usage records), not the router's own heartbeats
// or push connects, and refuses them all.
func countUserCalls(calls *atomic.Int32) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/push":
		case "/usage":
			var b billing.UsageBatch
			_ = json.NewDecoder(r.Body).Decode(&b)
			for _, rec := range b.Records {
				if !rec.Heartbeat {
					calls.Add(1)
				}
			}
			return
		default:
			calls.Add(1)
		}
		http.Error(w, "should not be called", http.StatusTeapot)
	})
}

// TestPassthrough_BillingRefusesBlockedUser: a tenant the billing service
// blocks gets 402 insufficient_credits and is never queued.
func TestPassthrough_BillingRefusesBlockedUser(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: false, Reason: "no_credits", Version: 1})
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))

	_, w := serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "acme"})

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

	_, w := serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "newcomer"})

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

	var w *httptest.ResponseRecorder
	done := make(chan struct{})
	go func() {
		_, w = serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "acme", "key_id": "key-1"})
		close(done)
	}()

	var id string
	select {
	case pending := <-q:
		if pending.Usage == nil {
			t.Fatal("admitted request has no billing meter")
		}
		id = pending.ID
		pending.Response <- &domain.ChatResponse{
			RawBytes:    domain.NewContent([]byte(`{"ok":true}`)),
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
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`))}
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
	srv := httptest.NewServer(countUserCalls(&calls))
	defer srv.Close()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, srv.URL))

	var c *gin.Context
	done := make(chan struct{})
	go func() {
		c, _ = serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "acme", "reservation": "acme-dedicated"})
		close(done)
	}()
	select {
	case pending := <-q:
		if pending.Usage != nil {
			t.Fatal("reserved request carries a billing meter")
		}
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{}`)), ProcessedBy: "agent-1",
			Usage: domain.Usage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2}}
	case <-time.After(2 * time.Second):
		t.Fatal("reserved request not queued")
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
	srv := httptest.NewServer(countUserCalls(&calls))
	defer srv.Close()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, srv.URL))

	// no tenant at all, the no-auth tenant, and the router's own identities
	for _, tenant := range []string{"", "default", "Default", "admin", "anonymous"} {
		ids := map[string]string{}
		if tenant != "" {
			ids["tenant_id"] = tenant
		}
		_, w := serveBilled(h, "/v1/chat/completions", billedChat, ids)
		if w.Code != http.StatusPaymentRequired {
			t.Fatalf("tenant %q: status %d, want 402; body %s", tenant, w.Code, w.Body.String())
		}
		if len(q) != 0 {
			t.Fatalf("tenant %q: request was queued", tenant)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Fatalf("anonymous request made %d calls to the billing service", n)
	}
}

// TestBillingAdmit_CountTokensNotBilled: count_tokens generates nothing, so
// it never asks the service, even for a blocked user.
func TestBillingAdmit_CountTokensNotBilled(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: false, Reason: "no_credits", Version: 1})
	h := newTestHandlers(make(chan *domain.PendingRequest, 1), &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))
	_, w := serveBilled(h, "/v1/messages/count_tokens", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		map[string]string{"tenant_id": "acme"})
	if w.Code == http.StatusPaymentRequired {
		t.Fatal("count_tokens was refused by billing")
	}
}

// TestBillingAdmit_ProviderAnswerNotBilled: a request a customer's own
// provider answered (BYOK) is paid to that provider: its ticket is
// discarded and no usage reaches the billing service.
func TestBillingAdmit_ProviderAnswerNotBilled(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: true, Amount: 1000, Subscribers: 1, Version: 1})
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))
	done := make(chan struct{})
	go func() {
		serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "acme"})
		close(done)
	}()
	var id string
	select {
	case pending := <-q:
		id = pending.ID
		pending.Response <- &domain.ChatResponse{RawBytes: domain.NewContent([]byte(`{"ok":true}`)),
			ProcessedBy: domain.BYOKProcessedByPrefix + "openai",
			Usage:       domain.Usage{PromptTokens: 5, CompletionTokens: 7, TotalTokens: 12}}
	case <-time.After(2 * time.Second):
		t.Fatal("request not queued")
	}
	<-done
	time.Sleep(150 * time.Millisecond) // several drains
	if r, ok := svc.final(id); ok {
		t.Fatalf("a provider-answered request was billed: %+v", r)
	}
}

// TestBillingAdmit_TruncatedStreamIsNotBilledWhenClientCloses: a stream the
// backend broke is interrupted (not billed) even when the client's context is
// already done when the request ends (it closed on the error frame).
func TestBillingAdmit_TruncatedStreamIsNotBilledWhenClientCloses(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: true, Amount: 1000, Subscribers: 1, Version: 1})
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w := httptest.NewRecorder()
		r := gin.New()
		r.POST("/v1/chat/completions", func(c *gin.Context) {
			c.Set("tenant_id", "acme")
			c.Next()
		}, h.BillingAdmit(), h.Passthrough)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader([]byte(billedChat))).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
	}()

	var id string
	select {
	case pending := <-q:
		id = pending.ID
		pr, pw := io.Pipe()
		pending.StreamDone = make(chan struct{})
		pending.StreamedCompletionTokens.Store(40)
		pending.StreamedPromptTokens.Store(3)
		pending.StreamTruncated.Store("missing_terminal")
		go func() {
			_, _ = pw.Write([]byte("data: {}\n\n"))
			cancel() // the client closes on the error frame
			close(pending.StreamDone)
			pw.Close()
		}()
		pending.Response <- &domain.ChatResponse{Body: pr, ProcessedBy: "agent-1"}
	case <-time.After(2 * time.Second):
		t.Fatal("request not queued")
	}
	<-done
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if r, ok := svc.final(id); ok {
			if r.Outcome != billing.OutcomeInterrupted || r.Reason != billing.ReasonMissingTerm {
				t.Fatalf("final = %+v, want interrupted/missing_terminal", r)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no final usage record reached the billing service")
}

// finalOf waits for the billing service to receive the request's final record.
func (b *billingService) finalOf(t *testing.T, id string) billing.UsageRecord {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if r, ok := b.final(id); ok {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no final usage record reached the billing service")
	return billing.UsageRecord{}
}

// serveUnanswered sends one billed chat request, hands the pending request to
// answer (which may reply on its channels or leave it unanswered), and returns
// the request id with the HTTP status the client got.
func serveUnanswered(t *testing.T, svc *billingService, answer func(*domain.PendingRequest)) (string, int) {
	t.Helper()
	q := make(chan *domain.PendingRequest, 1)
	h := newTestHandlers(q, &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000})
	h.SetBilling(newBillingGate(t, svc.srv.URL))
	status := make(chan int, 1)
	go func() {
		_, w := serveBilled(h, "/v1/chat/completions", billedChat, map[string]string{"tenant_id": "acme"})
		status <- w.Code
	}()
	var pending *domain.PendingRequest
	select {
	case pending = <-q:
	case <-time.After(2 * time.Second):
		t.Fatal("request not queued")
	}
	pending.DispatchedAgentID.Store("agent-1") // handed to a backend that never answers
	answer(pending)
	select {
	case code := <-status:
		return pending.ID, code
	case <-time.After(5 * time.Second):
		t.Fatal("request never ended")
	}
	return "", 0
}

// TestBillingAdmit_TimeoutWithNoResponseBillsNothing: the client gets a 504
// and pays nothing. Finish with an estimate would raise the zero counts back
// to the admission's input estimate.
func TestBillingAdmit_TimeoutWithNoResponseBillsNothing(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: true, Amount: 1000, Subscribers: 1, Version: 1})
	id, code := serveUnanswered(t, svc, func(*domain.PendingRequest) {}) // never answered: the 2 s timeout fires
	if code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", code)
	}
	r := svc.finalOf(t, id)
	if r.InputTokens != 0 || r.OutputTokens != 0 || !r.Exact {
		t.Fatalf("final = %+v, want exact 0/0: a timeout with no response is not billed", r)
	}
}

// TestBillingAdmit_BackendErrorWithoutUsageBillsNothing: same for a backend 500.
func TestBillingAdmit_BackendErrorWithoutUsageBillsNothing(t *testing.T) {
	svc := newBillingService(t, billing.Snapshot{UserID: "acme", Authorized: true, Amount: 1000, Subscribers: 1, Version: 1})
	id, code := serveUnanswered(t, svc, func(p *domain.PendingRequest) { p.Error <- errors.New("backend exploded") })
	if code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", code)
	}
	r := svc.finalOf(t, id)
	if r.InputTokens != 0 || r.OutputTokens != 0 {
		t.Fatalf("final = %+v, want 0/0: a backend error without usage is not billed", r)
	}
}
