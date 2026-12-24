// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/billing"
	"hivenet_router/internal/domain"
)

// SetBilling connects the handlers to a billing service (internal/billing).
// nil, the default, leaves billing off. Call before serving.
func (h *Handlers) SetBilling(g *billing.Gate) { h.billing = g }

// ctxKeyUsageExact marks a response whose token counts came from the
// backend's usage object rather than the router's estimate.
const ctxKeyUsageExact = "billing_usage_exact"

// ctxKeyBillingTicket carries the request's billing ticket from the
// BillingAdmit middleware to the handler (nil: not billed).
const ctxKeyBillingTicket = "billing_ticket"

// ctxKeyStreamTruncated carries why the processor ended a stream the backend
// broke, for the billing outcome (set by the handler after the stream).
const ctxKeyStreamTruncated = "billing_stream_truncated"

// ctxKeyUnservedResponse marks a non-streaming request that ended without
// delivering a response (the client left, or the router shut down). Nothing
// was served, so it is billed as exact zero rather than against the admission
// input estimate.
const ctxKeyUnservedResponse = "billing_unserved_response"

// ctxKeyCtxEnded carries the *atomic.Int64 holding when the request's context ended.
const ctxKeyCtxEnded = "billing_ctx_ended"

// ctxKeyForceClosedAt carries the *atomic.Int64 holding when the request's
// own server force-closed its connections (Handlers.forceClosedAt).
const ctxKeyForceClosedAt = "billing_force_closed_at"

// streamCutByDeadline is the router's StreamTruncated reason for a stream the
// request deadline cut. It must match the router package's truncDeadline.
const streamCutByDeadline = "deadline"

// streamDoneWait bounds how long the handler waits for the processor to store
// a stream's totals after the client went away.
const streamDoneWait = 5 * time.Second

// billingRetryAfter is the Retry-After of a fail-closed refusal, in seconds.
const billingRetryAfter = "5"

// Billing modes of a request, in the audit log's billing_mode field.
const (
	billingModeCentralGate = "central-gate"
	// billingModeReserved: the key runs on its own reserved (dedicated)
	// replicas, paid for as capacity, so the billing service is never asked
	// and nothing is drained to it.
	billingModeReserved = "reserved"
)

// auditKeyBillingMode records how a request was billed (absent when
// billing is off).
const auditKeyBillingMode = "audit_billing_mode"

// BillingAdmit asks the billing service whether the caller may be served,
// before a scaled-to-zero model is woken or any capacity is reserved, and
// ends the request's ticket once the handler has written the response. It
// sits after the quota middleware and before WakeHold. No-op when billing is
// off, for count_tokens (it generates nothing), and for keys with a
// reservation (dedicated replicas, billed as capacity).
func (h *Handlers) BillingAdmit() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h.billing == nil {
			c.Next()
			return
		}
		kind := billingKind(c.FullPath())
		if kind == "" {
			c.Next()
			return
		}
		if requestPool(c) != "" {
			c.Set(auditKeyBillingMode, billingModeReserved)
			c.Next()
			return
		}
		c.Set(auditKeyBillingMode, billingModeCentralGate)
		tenant, key, _ := callerIDs(c)
		if auth.IsReservedTenant(tenant) {
			// No customer account to bill (API auth off, an admin key): the
			// service cannot be asked about it and serving it would be unpaid.
			writeRouterError(c, http.StatusPaymentRequired, domain.ErrCodeInsufficientCredits,
				"inference is not available without an account: billing needs an API key with an owner", domain.SourceRouter)
			c.Abort()
			return
		}
		t, d := h.billing.Admit(c.Request.Context(), tenant, key, peekModel(c), kind, requestIDFrom(c), 0)
		if !d.Admitted() {
			if d.Status == http.StatusServiceUnavailable {
				c.Header("Retry-After", billingRetryAfter)
				writeRouterError(c, http.StatusServiceUnavailable, domain.ErrCodeBillingUnavailable,
					"billing is unavailable, please retry", domain.SourceRouter)
			} else {
				writeRouterError(c, http.StatusPaymentRequired, domain.ErrCodeInsufficientCredits,
					"inference is not available for this account: "+d.Reason, domain.SourceRouter)
			}
			c.Abort()
			return
		}
		c.Set(ctxKeyBillingTicket, t)
		// When this request's context ends, so a disconnect during the shutdown
		// grace is told apart from the force-close that follows it.
		ended := &atomic.Int64{}
		c.Set(ctxKeyCtxEnded, ended)
		c.Set(ctxKeyForceClosedAt, &h.forceClosedAt)
		stopWatch := context.AfterFunc(c.Request.Context(), func() { ended.Store(time.Now().UnixNano()) })
		defer stopWatch()
		defer finishBilling(c, t)
		c.Next()
	}
}

// billingKind maps an inference route to the usage record's kind; "" for a
// route that is not billed.
func billingKind(route string) string {
	switch {
	case strings.HasSuffix(route, "/chat/completions"), strings.HasSuffix(route, "/messages"):
		return billing.KindChat
	case strings.HasSuffix(route, "/embeddings"):
		return billing.KindEmbedding
	case strings.HasSuffix(route, "/rerank"):
		return billing.KindRerank
	}
	return "" // count_tokens and anything else
}

// billingTicket is the request's ticket, or nil when it is not billed.
func billingTicket(c *gin.Context) *billing.Ticket {
	t, _ := c.Value(ctxKeyBillingTicket).(*billing.Ticket)
	return t
}

// finishBilling ends the ticket with the counts the audit log carries:
//
//   - never reached a backend (no agent, no tokens): discarded, nothing billed;
//   - answered by a provider (the customer's own, BYOK): discarded, the
//     customer pays that provider;
//   - a stream the request deadline cut: aborted/timeout, billed for what was served;
//   - a stream the backend broke (truncated): interrupted, not billed;
//   - the router force-closed the connection on shutdown: interrupted, not billed;
//   - the client went away: aborted, billed for what was served;
//   - an error after reaching a backend: error, billed for what it reports (an
//     error that reports nothing, such as a deadline with no response or a
//     backend 500, bills nothing);
//   - otherwise ok.
//
// A request billing cut is recorded as aborted by the ticket itself.
func finishBilling(c *gin.Context, t *billing.Ticket) {
	agent := c.GetString(auditKeyAgentID)
	in, out := auditInt(c, auditKeyInputTokens), auditInt(c, auditKeyOutputTokens)
	if agent == "" && in == 0 && out == 0 {
		t.Discard()
		return
	}
	if domain.IsProviderAgent(agent) {
		t.Discard()
		return
	}
	outcome, reason := billingOutcome(c)
	if c.GetString(auditKeyCachedSource) == cachedSourceExact {
		t.SetCached(auditInt(c, auditKeyCachedInputTokens)) // only what the backend reported
	}
	if c.GetBool(ctxKeyUnservedResponse) {
		t.Finish(0, 0, true, outcome, reason)
		return
	}
	if outcome == billing.OutcomeError && in == 0 && out == 0 {
		// The request failed before any output, and the handler recorded zero
		// tokens: the deadline passed with no response, or the backend errored
		// without usage. Bill nothing: an estimate must not raise those zeros.
		t.FinishUnserved(outcome, reason)
		return
	}
	t.Finish(in, out, c.GetBool(ctxKeyUsageExact), outcome, reason)
}

// cutByShutdown reports whether the request's context ended because Shutdown
// force-closed its connection: it ended at or after the force-close. A request that
// ended earlier, while the grace was still running, was a client leaving. A context
// whose end was not recorded yet ended just now, so it counts as after.
func cutByShutdown(c *gin.Context) bool {
	mark, ok := c.Value(ctxKeyForceClosedAt).(*atomic.Int64)
	if !ok {
		return false
	}
	at := mark.Load()
	if at == 0 {
		return false
	}
	if ended, ok := c.Value(ctxKeyCtxEnded).(*atomic.Int64); ok {
		if t := ended.Load(); t != 0 {
			return t >= at
		}
	}
	return true
}

// billingOutcome classifies how the request ended, in the order finishBilling documents.
func billingOutcome(c *gin.Context) (outcome, reason string) {
	outcome = billing.OutcomeOK
	switch status := c.Writer.Status(); {
	// Truncation first: drainStream leaves it empty when the client really
	// left, so a set reason is a platform failure. A client that closes on
	// the error frame must not turn it into a charge.
	case c.GetString(ctxKeyStreamTruncated) == streamCutByDeadline:
		outcome, reason = billing.OutcomeAborted, billing.ReasonTimeout
	case c.GetString(ctxKeyStreamTruncated) != "":
		outcome, reason = billing.OutcomeInterrupted, c.GetString(ctxKeyStreamTruncated)
	case c.Request.Context().Err() != nil && cutByShutdown(c):
		outcome, reason = billing.OutcomeInterrupted, billing.ReasonShutdown
	case c.Request.Context().Err() != nil:
		outcome, reason = billing.OutcomeAborted, billing.ReasonClientGone
	case status >= 400 && c.GetString(auditKeyErrorCode) != "":
		outcome = billing.OutcomeError
	}
	return outcome, reason
}

func auditInt(c *gin.Context, key string) int {
	switch v := c.Value(key).(type) {
	case int64:
		return int(v)
	case int:
		return v
	}
	return 0
}
