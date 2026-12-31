// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"hivenet_router/internal/billing"
)

func TestBillingOutcomeCancelledContext(t *testing.T) {
	gin.SetMode(gin.TestMode)
	now := time.Now().UnixNano()
	cases := []struct {
		name          string
		forceClosedAt int64 // 0 = never
		ctxEnded      int64 // 0 = not recorded
		outcome       string
		reason        string
	}{
		{"client left, no shutdown", 0, now, billing.OutcomeAborted, billing.ReasonClientGone},
		{"cancelled by the force-close", now, now + 1, billing.OutcomeInterrupted, billing.ReasonShutdown},
		{"cancelled at the force-close instant", now, now, billing.OutcomeInterrupted, billing.ReasonShutdown},
		{"client left during the grace, before the force-close", now, now - int64(time.Second), billing.OutcomeAborted, billing.ReasonClientGone},
		{"end not recorded yet, after a force-close", now, 0, billing.OutcomeInterrupted, billing.ReasonShutdown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forceClosedAt.Store(tc.forceClosedAt)
			t.Cleanup(func() { forceClosedAt.Store(0) })
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil).WithContext(ctx)
			if tc.ctxEnded != 0 {
				ended := &atomic.Int64{}
				ended.Store(tc.ctxEnded)
				c.Set(ctxKeyCtxEnded, ended)
			}
			outcome, reason := billingOutcome(c)
			if outcome != tc.outcome || reason != tc.reason {
				t.Fatalf("got %s/%s, want %s/%s", outcome, reason, tc.outcome, tc.reason)
			}
		})
	}
}

func TestBillingOutcomeStreamTruncation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		truncated, outcome, reason string
	}{
		{streamCutByDeadline, billing.OutcomeAborted, billing.ReasonTimeout},
		{"upstream_error", billing.OutcomeInterrupted, "upstream_error"},
		{"missing_terminal", billing.OutcomeInterrupted, "missing_terminal"},
		{billing.ReasonShutdown, billing.OutcomeInterrupted, billing.ReasonShutdown},
	}
	for _, tc := range cases {
		t.Run(tc.truncated, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			c.Set(ctxKeyStreamTruncated, tc.truncated)
			outcome, reason := billingOutcome(c)
			if outcome != tc.outcome || reason != tc.reason {
				t.Fatalf("got %s/%s, want %s/%s", outcome, reason, tc.outcome, tc.reason)
			}
		})
	}
}
