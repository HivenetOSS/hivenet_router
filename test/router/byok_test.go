// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"
	"hivenet_router/internal/policy"
	"hivenet_router/internal/router"
)

// byokProvider is an OpenAI-compatible endpoint that records the bearer it got.
func byokProvider(t *testing.T, gotAuth *atomic.Value, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		gotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "x", "object": "chat.completion", "model": "gpt-client",
			"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": "hi"}, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4},
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

// When every local step is exhausted, a key with an external fallback is
// served by its own provider account, with its own credential, and never when
// the request is bound to a scope. A key without one gets the local error: the
// router never sends a request to an operator's provider account.
func TestBYOK_Fallback(t *testing.T) {
	var gotAuth atomic.Value
	var calls atomic.Int32
	srv := byokProvider(t, &gotAuth, &calls)

	base := srv.URL
	run := func(t *testing.T, scope domain.Scope, fb *domain.ExternalFallback, edit ...func(*domain.PendingRequest)) (*domain.ChatResponse, error) {
		lister := &stubAgentLister{agents: map[string][]*domain.Agent{}}
		stor := &stubStorage{}
		m := metrics.NewRouterMetrics()
		counters := metrics.NewUniversalCounterStore(stor, m)
		pol := &policy.Policy{RoutingPolicy: policy.PolicyStep{Strategy: "least-loaded", MaxTries: 1}}
		exec := policy.NewExecutor(lister, policy.NewEvaluator(stor, counters), pol, 3, 0)
		queue := make(chan *domain.PendingRequest, 1)
		p := router.NewRequestProcessor(queue, exec, nil, m, counters, 10, nil,
			router.WithProviderBaseURLs(map[string]string{"openai": base}))
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go p.Start(ctx)
		pending := domain.NewPendingRequest("req", &domain.ChatRequest{Model: testModel, Messages: []domain.ChatCompletionMessage{{Role: "user", Content: "hi"}}}, time.Minute)
		pending.Capability = domain.CapabilityLLM
		pending.Ctx = context.Background()
		pending.Scope = scope
		pending.ExternalFallback = fb
		for _, e := range edit {
			e(pending)
		}
		queue <- pending
		select {
		case r := <-pending.Response:
			return r, nil
		case err := <-pending.Error:
			return nil, err
		case <-time.After(5 * time.Second):
			t.Fatal("no answer")
		}
		return nil, nil
	}
	byok := &domain.ExternalFallback{Provider: "openai", Model: "gpt-client", APIKey: domain.NewSecret("sk-client-0123456789")}

	t.Run("BYOK first, with the client's key", func(t *testing.T) {
		calls.Store(0)
		resp, err := run(t, "", byok)
		if err != nil || resp == nil || resp.ProcessedBy != "byok:openai" || calls.Load() != 1 {
			t.Fatalf("resp %+v err %v byok calls %d", resp, err, calls.Load())
		}
		if a, _ := gotAuth.Load().(string); a != "Bearer sk-client-0123456789" {
			t.Errorf("provider got Authorization %q, want the client's key", a)
		}
		if !resp.ServedByProvider() {
			t.Error("a BYOK response must count as served off-box")
		}
		var body struct {
			Choices []struct {
				Message struct{ Content string } `json:"message"`
			} `json:"choices"`
			ProcessedBy string `json:"processed_by"`
		}
		if err := json.Unmarshal(resp.RawBytes.Bytes(), &body); err != nil || len(body.Choices) != 1 || body.Choices[0].Message.Content != "hi" || body.ProcessedBy != "" {
			t.Errorf("body %s: want the provider's answer as OpenAI JSON, without processed_by", resp.RawBytes.Bytes())
		}
	})
	t.Run("scope all still allows it", func(t *testing.T) {
		calls.Store(0)
		if resp, err := run(t, domain.ScopeAll, byok); err != nil || resp.ProcessedBy != "byok:openai" {
			t.Fatalf("resp %+v err %v", resp, err)
		}
	})
	t.Run("a scoped request never leaves", func(t *testing.T) {
		calls.Store(0)
		resp, err := run(t, "country:FR", byok)
		if err == nil || resp != nil || calls.Load() != 0 {
			t.Fatalf("resp %+v err %v byok calls %d, want an error and no provider call", resp, err, calls.Load())
		}
	})
	t.Run("no BYOK: the local error, no provider", func(t *testing.T) {
		calls.Store(0)
		resp, err := run(t, "", nil)
		var re *domain.RouterError
		if resp != nil || !errors.As(err, &re) || re.Code != domain.ErrCodeModelNotFound || calls.Load() != 0 {
			t.Fatalf("resp %+v err %v byok calls %d, want model_not_found and no provider call", resp, err, calls.Load())
		}
	})
	// Only a non-streaming chat completion goes out: the providers' clients
	// send and decode only that shape.
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens", "/v1/completions"} {
		t.Run("not for "+path, func(t *testing.T) {
			calls.Store(0)
			resp, err := run(t, "", byok, func(p *domain.PendingRequest) { p.Path = path })
			if err == nil || resp != nil || calls.Load() != 0 {
				t.Fatalf("resp %+v err %v byok calls %d, want an error and no provider call", resp, err, calls.Load())
			}
		})
	}
	t.Run("chat completions path explicitly", func(t *testing.T) {
		calls.Store(0)
		if resp, err := run(t, "", byok, func(p *domain.PendingRequest) { p.Path = "/v1/chat/completions" }); err != nil || resp.ProcessedBy != "byok:openai" {
			t.Fatalf("resp %+v err %v", resp, err)
		}
	})
	t.Run("not for a streaming request, and the error says why", func(t *testing.T) {
		calls.Store(0)
		resp, err := run(t, "", byok, func(p *domain.PendingRequest) { p.Request.Stream = true })
		if resp != nil || calls.Load() != 0 {
			t.Fatalf("resp %+v byok calls %d, want no provider call", resp, calls.Load())
		}
		var re *domain.RouterError
		if !errors.As(err, &re) || !strings.Contains(re.Message.Reveal(), "only non-streaming") {
			t.Fatalf("err %v, want a message about non-streaming requests", err)
		}
	})
	t.Run("the provider's explanation reaches the client", func(t *testing.T) {
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"Incorrect API key provided","type":"invalid_request_error"}}`))
		}))
		t.Cleanup(bad.Close)
		base = bad.URL
		t.Cleanup(func() { base = srv.URL })
		_, err := run(t, "", byok)
		var re *domain.RouterError
		if !errors.As(err, &re) || !strings.Contains(re.Message.Reveal(), "Incorrect API key provided") || re.Source != domain.SourceBackend {
			t.Fatalf("err %v, want the provider's message, from the backend", err)
		}
	})
}

// fakeReservation records reservation lifecycle calls.
type fakeReservation struct {
	released atomic.Bool
	grown    atomic.Int64
}

func (f *fakeReservation) Grow(tokens int) { f.grown.Add(int64(tokens)) }
func (f *fakeReservation) Adjust(int)      {}
func (f *fakeReservation) Release()        { f.released.Store(true) }

var _ domain.Reservation = (*fakeReservation)(nil)

// TestBYOK_ReleasesOccupancyReservation: a request the local pool cannot serve
// goes to the client's own provider account, not local GPU capacity, so the
// processor frees its occupancy reservation when it leaves. Otherwise phantom
// load would sit against the local KV budget for the provider call's
// duration, exactly while the degraded pool needs its admission headroom.
func TestBYOK_ReleasesOccupancyReservation(t *testing.T) {
	var gotAuth atomic.Value
	var calls atomic.Int32
	srv := byokProvider(t, &gotAuth, &calls)

	// No agents for the model → Select fails → the external fallback fires.
	lister := &stubAgentLister{agents: map[string][]*domain.Agent{}}
	stor := &stubStorage{}
	m := metrics.NewRouterMetrics()
	counters := metrics.NewUniversalCounterStore(stor, m)
	pol := &policy.Policy{RoutingPolicy: policy.PolicyStep{Strategy: "least-loaded", MaxTries: 1}}
	exec := policy.NewExecutor(lister, policy.NewEvaluator(stor, counters), pol, 3, 0)
	queue := make(chan *domain.PendingRequest, 1)
	p := router.NewRequestProcessor(queue, exec, nil, m, counters, 10, nil,
		router.WithProviderBaseURLs(map[string]string{"openai": srv.URL}))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go p.Start(ctx)

	pending := domain.NewPendingRequest("req-byok", &domain.ChatRequest{Model: testModel, Messages: []domain.ChatCompletionMessage{{Role: "user", Content: "hi"}}}, time.Minute)
	pending.Capability = domain.CapabilityLLM
	pending.Ctx = context.Background()
	pending.ExternalFallback = &domain.ExternalFallback{Provider: "openai", Model: "gpt-client", APIKey: domain.NewSecret("sk-client-0123456789")}
	res := &fakeReservation{}
	pending.Reservation = res
	queue <- pending

	resp, err := awaitResult(t, pending)
	if err != nil {
		t.Fatalf("the client's provider must serve the request, got error: %v", err)
	}
	if resp.ProcessedBy != "byok:openai" || calls.Load() != 1 {
		t.Fatalf("ProcessedBy %q, provider calls %d, want byok:openai and 1", resp.ProcessedBy, calls.Load())
	}
	if !res.released.Load() {
		t.Error("the occupancy reservation must be released when the request goes to the provider")
	}
}
