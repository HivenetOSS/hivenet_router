// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import "net/http"

// ErrorCode identifies the category of a routing or backend failure.
type ErrorCode string

const (
	ErrCodeUnauthorized          ErrorCode = "unauthorized"
	ErrCodeModelForbidden        ErrorCode = "model_forbidden"
	ErrCodeRequestInvalid        ErrorCode = "request_invalid"
	ErrCodeContextLengthExceeded ErrorCode = "context_length_exceeded"
	ErrCodeInvalidParameter      ErrorCode = "invalid_parameter"
	ErrCodeModelNotFound         ErrorCode = "model_not_found"
	ErrCodeNoAgentsAvailable     ErrorCode = "no_agents_available"
	ErrCodeNoCapacity            ErrorCode = "no_capacity"
	ErrCodeAgentDisconnected     ErrorCode = "agent_disconnected"
	ErrCodeBackendUnavailable    ErrorCode = "backend_unavailable"
	ErrCodeBackendError          ErrorCode = "backend_error"
	ErrCodeQueueFull             ErrorCode = "queue_full"
	ErrCodeRequestTimeout        ErrorCode = "request_timeout"
	ErrCodeRateLimitExceeded     ErrorCode = "rate_limit_exceeded"
	ErrCodeTokenLimitExceeded    ErrorCode = "token_limit_exceeded"
	ErrCodeInputTooLong          ErrorCode = "input_too_long"
	ErrCodeConcurrencyLimit      ErrorCode = "concurrency_limit_exceeded"
	// ErrCodeModelRedirected is the body of a 307 to a sibling site
	// (internal/redirect); clients that follow redirects never see it.
	ErrCodeModelRedirected ErrorCode = "model_redirected"
	// ErrCodeModelWaking: the model is scaled to zero here and is waking, but
	// it did not wake within the hold budget, or too many requests already
	// wait for it. RouterError.RetryAfter says when to retry.
	ErrCodeModelWaking ErrorCode = "model_waking"
	// ErrCodeWakeLimitExceeded: the model is scaled to zero here, and
	// waking it would go over a wake limit (the owner's, or the one for all
	// owners at this location). Models already up are still served.
	// RouterError.RetryAfter says when a wake is expected to free up.
	ErrCodeWakeLimitExceeded ErrorCode = "wake_limit_exceeded"
	// ErrCodeRoutingStrategyForbidden: the request asked for a routing
	// strategy (X-Hivenet-Routing-Strategy) its API key does not allow.
	ErrCodeRoutingStrategyForbidden ErrorCode = "routing_strategy_forbidden"
	// ErrCodeScopeForbidden: the request asked for a scope (X-Hivenet-Scope)
	// wider than its API key's scope_max.
	ErrCodeScopeForbidden ErrorCode = "scope_forbidden"
	// ErrCodeAdminScopeForbidden: an admin token of the admin tokens file
	// called an admin route outside its scopes.
	ErrCodeAdminScopeForbidden ErrorCode = "admin_scope_forbidden"
	// ErrCodeInsufficientCredits: the billing service (internal/billing)
	// says the user may not use inference now: no credits left, blocked, or
	// this router's outage share spent. Also the code of a stream billing cut.
	ErrCodeInsufficientCredits ErrorCode = "insufficient_credits"
	// ErrCodeBillingUnavailable: the billing service cannot be reached and
	// the router holds no usable answer for the user (fail closed).
	ErrCodeBillingUnavailable ErrorCode = "billing_unavailable"
)

// ErrorSource identifies which layer produced the error.
type ErrorSource string

const (
	SourceRouter  ErrorSource = "router"
	SourceBackend ErrorSource = "backend"
)

// RouterError is the structured error propagated from backend/agent through the
// router to the HTTP client. It implements the error interface so it can be sent
// on the existing chan error without changing any channel types.
//
// Usage and AgentID are internal-only audit metadata — excluded from the JSON
// response body so they are never exposed to API clients. They are populated only
// when inference actually completed before the error was raised (e.g. output token
// budget exceeded after a successful agent response).
type RouterError struct {
	Code ErrorCode `json:"code"`
	// Message is for the client: a backend's text (often an echo of the
	// input) for SourceBackend, so a Text, redacted in logs and traces.
	Message Text        `json:"message"`
	Source  ErrorSource `json:"source"`
	// RetryAfter, in seconds, is set on errors the client should retry later
	// (model_waking); it repeats the Retry-After header in the body.
	RetryAfter int `json:"retry_after,omitempty"`

	// Audit metadata — not sent to clients.
	Usage   *Usage `json:"-"`
	AgentID string `json:"-"`
}

// Error is the error as logs and traces see it. Only the router's own
// messages (SourceRouter), which carry no request content, are shown. Any
// other message can be a backend's text, which often echoes the prompt: for
// an error from the backend, and for one whose source the router does not
// know (as a body decoded from an agent's response can claim), Error is the
// code only. The client still gets the message, in the JSON body (Message).
func (e *RouterError) Error() string {
	switch e.Source {
	case SourceRouter:
		return e.Message.Reveal()
	case SourceBackend:
		return string(e.Code) + " (from the backend)"
	default:
		return string(e.Code) + " (from an unknown source)"
	}
}

// RouterErrorResponse is the top-level JSON envelope returned to clients:
//
//	{"error": {"code": "...", "message": "...", "source": "..."}}
type RouterErrorResponse struct {
	Error *RouterError `json:"error"`
}

// NewRouterError constructs a RouterError.
func NewRouterError(code ErrorCode, message string, source ErrorSource) *RouterError {
	return &RouterError{Code: code, Message: NewText(message), Source: source}
}

// HTTPStatusFor maps an ErrorCode to the appropriate HTTP status code.
// Unknown codes return 500.
func HTTPStatusFor(code ErrorCode) int {
	switch code {
	case ErrCodeModelRedirected:
		return http.StatusTemporaryRedirect
	case ErrCodeUnauthorized:
		return http.StatusUnauthorized
	case ErrCodeModelForbidden, ErrCodeRoutingStrategyForbidden, ErrCodeScopeForbidden, ErrCodeAdminScopeForbidden:
		return http.StatusForbidden
	case ErrCodeRequestInvalid, ErrCodeContextLengthExceeded, ErrCodeInvalidParameter,
		ErrCodeInputTooLong:
		return http.StatusBadRequest
	case ErrCodeModelNotFound:
		return http.StatusNotFound
	case ErrCodeInsufficientCredits:
		return http.StatusPaymentRequired
	case ErrCodeNoAgentsAvailable, ErrCodeNoCapacity, ErrCodeAgentDisconnected,
		ErrCodeBackendUnavailable, ErrCodeQueueFull, ErrCodeModelWaking, ErrCodeBillingUnavailable:
		return http.StatusServiceUnavailable
	case ErrCodeBackendError:
		return http.StatusBadGateway
	case ErrCodeRequestTimeout:
		return http.StatusGatewayTimeout
	case ErrCodeRateLimitExceeded, ErrCodeTokenLimitExceeded, ErrCodeConcurrencyLimit, ErrCodeWakeLimitExceeded:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}
