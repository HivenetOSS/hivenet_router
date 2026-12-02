// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"net/http"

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

// admitBilling asks billing whether the caller may be served. It returns the
// request's ticket (nil when billing is off or the key is reserved) and false
// after writing the refusal. The billed user is the key's tenant.
func (h *Handlers) admitBilling(c *gin.Context, model string, m reqMeta, inputEstimate int) (*billing.Ticket, bool) {
	if h.billing == nil {
		return nil, true
	}
	if requestPool(c) != "" {
		c.Set(auditKeyBillingMode, billingModeReserved)
		return nil, true
	}
	c.Set(auditKeyBillingMode, billingModeCentralGate)
	if m.tenantID == "" || m.tenantID == auth.AnonymousID {
		// No account to bill (API auth off, or a key without an owner): the
		// service cannot be asked about it and serving it would be unpaid.
		writeRouterError(c, http.StatusPaymentRequired, domain.ErrCodeInsufficientCredits,
			"inference is not available without an account: billing needs an API key with an owner", domain.SourceRouter)
		return nil, false
	}
	t, d := h.billing.Admit(c.Request.Context(), m.tenantID, m.keyID, model, m.requestID, inputEstimate)
	if d.Admitted() {
		return t, true
	}
	if d.Status == http.StatusServiceUnavailable {
		c.Header("Retry-After", billingRetryAfter)
		writeRouterError(c, http.StatusServiceUnavailable, domain.ErrCodeBillingUnavailable,
			"billing is unavailable, please retry", domain.SourceRouter)
		return nil, false
	}
	writeRouterError(c, http.StatusPaymentRequired, domain.ErrCodeInsufficientCredits,
		"inference is not available for this account: "+d.Reason, domain.SourceRouter)
	return nil, false
}

// finishBilling ends the ticket with the counts the audit log carries. A
// request that never reached a backend (no agent recorded) is discarded:
// nothing was served. A request billing cut is recorded as aborted by the
// ticket itself.
func finishBilling(c *gin.Context, t *billing.Ticket) {
	if t == nil {
		return
	}
	agent := c.GetString(auditKeyAgentID)
	in, out := auditInt(c, auditKeyInputTokens), auditInt(c, auditKeyOutputTokens)
	if agent == "" && in == 0 && out == 0 {
		t.Discard()
		return
	}
	outcome := billing.OutcomeOK
	switch status := c.Writer.Status(); {
	case status >= 400 && c.GetString(auditKeyErrorCode) != "":
		outcome = billing.OutcomeError
	case c.Request.Context().Err() != nil:
		outcome = billing.OutcomeAborted // the client went away
	}
	t.Finish(in, out, c.GetBool(ctxKeyUsageExact), outcome)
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
