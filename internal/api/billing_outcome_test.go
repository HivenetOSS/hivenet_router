// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"hivenet_router/internal/billing"
)

func TestBillingOutcomeCancelledContext(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name        string
		forceClosed bool
		outcome     string
		reason      string
	}{
		{"client left", false, billing.OutcomeAborted, billing.ReasonClientGone},
		{"router force-closed on shutdown", true, billing.OutcomeInterrupted, billing.ReasonShutdown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forceClosed.Store(tc.forceClosed)
			t.Cleanup(func() { forceClosed.Store(false) })
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil).WithContext(ctx)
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
