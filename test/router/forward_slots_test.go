// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/router"
)

// TestProcessor_ForwardSlotTimeout: with one forward slot and no share, a
// request that cannot get the slot before its deadline gets request_timeout
// (504) and is never forwarded; a request whose client left gets no answer;
// neither keeps a slot, so the next request is forwarded once the first ends.
func TestProcessor_ForwardSlotTimeout(t *testing.T) {
	exec, counters, m := newExec(t)
	queue := make(chan *domain.PendingRequest, 4)
	unblock := make(chan struct{})
	forwarded := make(chan string, 4)
	p := router.NewRequestProcessor(queue, exec, nil, m, counters, 1, nil,
		router.WithForwardFunc(func(_ context.Context, a *domain.Agent, pr *domain.PendingRequest) (*domain.ChatResponse, float64, error) {
			forwarded <- pr.ID
			if pr.ID == "first" {
				<-unblock
			}
			a.DecrementLoad()
			return &domain.ChatResponse{ProcessedBy: a.ID.String()}, 5, nil
		}),
		router.WithPeerCloser(&fakePeerCloser{}))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go p.Start(ctx)

	pend := func(id string, timeout time.Duration) *domain.PendingRequest {
		pr := domain.NewPendingRequest(id, &domain.ChatRequest{Model: testModel}, timeout)
		pr.Capability = domain.CapabilityLLM
		pr.Ctx = context.Background()
		return pr
	}
	first := pend("first", time.Minute)
	queue <- first
	if id := <-forwarded; id != "first" {
		t.Fatalf("forwarded %s, want first", id)
	}

	late := pend("late", 200*time.Millisecond)
	start := time.Now()
	queue <- late
	_, err := awaitResult(t, late)
	var re *domain.RouterError
	if !errors.As(err, &re) || re.Code != domain.ErrCodeRequestTimeout || domain.HTTPStatusFor(re.Code) != 504 {
		t.Fatalf("late request: %v, want request_timeout (504)", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("late request answered after %v, want at its 200 ms deadline", d)
	}

	gone := pend("gone", time.Minute)
	goneCtx, leave := context.WithCancel(context.Background())
	gone.Ctx = goneCtx
	queue <- gone
	time.Sleep(50 * time.Millisecond)
	leave()
	select {
	case err := <-gone.Error:
		t.Fatalf("the request whose client left got an answer: %v", err)
	case <-gone.Response:
		t.Fatal("the request whose client left was served")
	case <-time.After(300 * time.Millisecond):
	}

	close(unblock)
	if _, err := awaitResult(t, first); err != nil {
		t.Fatalf("first request: %v", err)
	}
	next := pend("next", time.Minute)
	queue <- next
	if _, err := awaitResult(t, next); err != nil {
		t.Fatalf("next request: %v (a failed wait kept the slot?)", err)
	}
	for range len(forwarded) {
		if id := <-forwarded; id == "late" || id == "gone" {
			t.Errorf("%s was forwarded", id)
		}
	}
}
