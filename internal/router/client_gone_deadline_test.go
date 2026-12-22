// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"testing"
	"time"

	"hivenet_router/internal/domain"
)

// The handler's own deadline cancels the request context (net/http). That is a
// timeout the agent must be charged for (consecutive_timeouts gate), not a
// client leaving.
func TestClientGoneOf(t *testing.T) {
	canceled := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}
	tests := []struct {
		name string
		p    *domain.PendingRequest
		want bool
	}{
		{"live context", &domain.PendingRequest{Ctx: context.Background(), Deadline: time.Now().Add(time.Minute)}, false},
		{"client left before the deadline", &domain.PendingRequest{Ctx: canceled(), Deadline: time.Now().Add(time.Minute)}, true},
		{"context ended by the deadline", &domain.PendingRequest{Ctx: canceled(), Deadline: time.Now().Add(-time.Millisecond)}, false},
		{"no deadline set", &domain.PendingRequest{Ctx: canceled()}, true},
		{"no context", &domain.PendingRequest{Deadline: time.Now().Add(time.Minute)}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := clientGoneOf(tc.p); got != tc.want {
				t.Fatalf("clientGoneOf = %v, want %v", got, tc.want)
			}
		})
	}
}
