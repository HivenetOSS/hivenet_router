// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// PendingRequest represents a queued request waiting for processing
type PendingRequest struct {
	ID       string
	attempts atomic.Int32 // forward attempts so far: see ForwardID
	Request  *ChatRequest
	Response chan *ChatResponse
	Error    chan error
	Deadline time.Time

	// Ctx carries the trace context from the inbound HTTP request so the
	// processor can propagate it when forwarding to agents. The deadline
	// is still managed via Deadline (not ctx) to keep cancellation explicit.
	Ctx          context.Context
	TenantID     string // billing unit; "default" when auth mode is none (NoAuthProvider)
	KeyID        string // API key identifier; "anonymous" when auth mode is none
	DeploymentID string // model_deployment UUID; "unset" until the processor stamps it from the selected agent's metadata

	// RoutingStrategy is the ranking strategy this request's API key chose
	// (its default, or the X-Hivenet-Routing-Strategy header within the key's
	// list); empty means the model's policy decides. It replaces the strategy
	// of every policy step; nothing else of the policy changes.
	RoutingStrategy string
	// RoutingStrategySource says where RoutingStrategy came from: "header",
	// "key", or "" when the model's policy decides.
	RoutingStrategySource string

	// Scope bounds the agents that may serve this request by the country
	// they declare ("all", "EU" or "country:XX"); empty means no bound. Set
	// from X-Hivenet-Scope, the key's home_country or its scope_max.
	Scope Scope

	// Pool is the pool this request may use: its key's reservation, served
	// only by the agents reserved for it (dedicated replicas), or
	// SharedPool ("") for the agents reserved for no one.
	Pool string

	// ExternalFallback is the key's own provider account (BYOK), used when
	// every local policy step is exhausted; nil = none.
	ExternalFallback *ExternalFallback

	// Capability is the inference type required by this request: "llm", "embedding",
	// or "reranker". The policy executor uses it to filter agents — only agents whose
	// Metadata.Capability matches this value are considered. Defaults to "llm".
	Capability string

	// PrefixAnchors is HeaderPrefixAnchors for this request, empty when its
	// policy does not route on prefixes.
	PrefixAnchors string
	// PrefillTokens is HeaderPrefillTokens for the current forward attempt.
	PrefillTokens int
	// PredictedBlocks is the leading prompt blocks the current attempt's
	// agent holds in cache by its engine's confirmed cache events
	// (prefix-aware), as of PredictedAt (unix nanos), to check against the
	// engine's report.
	PredictedBlocks []uint64
	PredictedAt     int64

	// Path is the agent-facing HTTP path the processor forwards this request to
	// (e.g. "/v1/messages" for the Anthropic passthrough). Empty means the
	// default "/v1/chat/completions", so existing chat requests are unaffected.
	Path string

	// TokensPerDay is the key's configured daily token budget (0 = unlimited).
	// Copied from QuotaLimits at enqueue time so the processor can enforce it
	// without re-reading the Gin context.
	TokensPerDay int

	// TenantTokensPerDay is the daily token budget of the key's tenant, shared
	// by all its keys (0 = unlimited). Copied like TokensPerDay.
	TenantTokensPerDay int

	// QuotaModel selects the limiter bucket for AllowOutputTokens. Empty for
	// flat keys (one bucket per key); set to the requested model name for
	// per-model keys (one bucket per (key, model)). Stamped by the
	// handler at enqueue time so the processor charges the SAME bucket the
	// front-door admission charged AllowInputTokens against.
	QuotaModel string

	// RemainingTokens is set by the processor after AllowOutputTokens succeeds.
	// -1 means "not set" (limiter disabled or unlimited tenant); the handler skips
	// the header update in that case. 0 is a valid value meaning the budget is
	// exactly exhausted after this response.
	// The handler reads this to populate X-RateLimit-Remaining-Tokens on the response.
	RemainingTokens int

	// DispatchedAgentID is stored atomically by the processor the moment an agent
	// is selected and the HTTP call is about to start. The handler reads it on the
	// timeout path to record which agent was in-flight when the deadline was exceeded.
	// Written by the processor goroutine, read by the handler goroutine — must be atomic.
	DispatchedAgentID atomic.Value // stores string; zero value → no agent dispatched yet

	// StreamedPromptTokens / StreamedCompletionTokens carry the streaming token
	// totals from the processor's meter goroutine back to the handler so the audit
	// log records the real counts (the handler initially has only resp.Usage, which
	// is zero for streaming because the processor returns before the body finishes).
	// The processor writes them inside the streaming goroutine BEFORE pw.Close(); the
	// handler reads them AFTER io.Copy returns — so by the LIFO defer order the values
	// are guaranteed visible. Zero for non-streaming responses (audit uses resp.Usage).
	StreamedPromptTokens     atomic.Int64
	StreamedCompletionTokens atomic.Int64

	// StreamedPromptExact is true when StreamedPromptTokens came from an exact
	// backend usage object rather than a fallback estimate — so the handler only
	// feeds an exact count into the learned token estimator. Written by the
	// processor's meter goroutine before pw.Close(), read by the handler after
	// io.Copy returns (same visibility guarantee as the token totals).
	StreamedPromptExact atomic.Bool

	// StreamedCompletionExact is true when the completion count is the backend's
	// closing usage. A stream cut before it has an estimated completion even
	// when the prompt is exact, and its billing record is not exact.
	StreamedCompletionExact atomic.Bool

	// StreamTruncated is why the processor ended a stream the backend broke
	// ("upstream_error", "missing_terminal"), or "" when it was not. Written
	// with the streamed totals, read by the handler after io.Copy returns
	// (same visibility guarantee): billing records such a stream as
	// interrupted, not billed.
	StreamTruncated atomic.Value // string

	// StreamDone is closed by the processor's streaming goroutine once the
	// totals above are stored. Set (before the handler sees the response) only
	// for a streamed response. A handler whose copy failed (the client went
	// away) waits on it, so the totals it reads are the final ones.
	StreamDone chan struct{}

	// StreamedCachedTokens is the prompt tokens the engine reported serving
	// from its prefix cache on a streamed response, bounded to
	// StreamedPromptTokens, and StreamedCachedKnown whether it reported them
	// at all. Billed as cached input on the audit line; never a router
	// prediction. Same writer, reader and visibility as the token totals.
	StreamedCachedTokens atomic.Int64
	StreamedCachedKnown  atomic.Bool

	// Reservation is the occupancy-budget reservation this request holds, or nil
	// when the budget gate is inert for its model. The processor grows it as
	// undeclared output streams; the handler releases it exactly once when the
	// request finishes. Set by the handler before enqueue.
	Reservation Reservation

	// EstimatedInputTokens is the prompt-token estimate charged at admission,
	// stashed so the handler can true up the reservation by the difference once
	// the backend reports the exact prompt_tokens.
	EstimatedInputTokens int

	// TokensPerByte is the model's tokens-per-byte ratio at admission, the
	// one EstimatedInputTokens was computed with. The processor estimates
	// streamed output with it when the backend reports no usage. 0 means
	// unknown (the cold-start ratio is used).
	TokensPerByte float64

	// ReservedInputTokens is the input estimate the occupancy reservation was
	// charged: EstimatedInputTokens with the images' upper bound instead of
	// their point estimate. 0 means EstimatedInputTokens.
	ReservedInputTokens int

	// EstimatedImageTokens is the images' point estimate within
	// EstimatedInputTokens, compared after the response with what the backend
	// counted for them.
	EstimatedImageTokens int

	// DailyHold is the daily budgets' hold on HeldInputTokens, the prompt
	// estimate, set at admission; nil when nothing was held (no budgets, or
	// count_tokens). Once the response's usage is known the processor settles
	// it with the tokens actually used (SettleDaily): the daily budgets count
	// what the backend processed, never the router's estimate of it. The
	// handler releases it on every other path.
	DailyHold       TokenHold
	HeldInputTokens int

	// Usage meters this request for the billing service, or nil when billing
	// is off. Set by the handler before enqueue; the handler also ends it.
	Usage UsageMeter
}

// UsageMeter is the processor's view of a billed request (internal/billing):
// it reports streamed output as it grows and lets billing stop the backend
// call. Implementations are safe for concurrent use.
type UsageMeter interface {
	// Bind registers the cancel func of the backend call; billing calls it
	// to cut the request (at once if it was already cut).
	Bind(cancel context.CancelFunc)
	// Track reports the output tokens streamed so far.
	Track(outputTokens int)
	// Cut reports why billing stopped the request ("" if it did not).
	Cut() string
}

// TokenHold is tokens held on a request's daily budgets until it is known
// how many it used (auth.DailyHold).
type TokenHold interface {
	Settle(actual int) (allowed bool, remaining int, err error)
	Release()
}

// Reservation is the occupancy-budget slot a request holds for its lifetime.
// The concrete implementation lives in internal/admission; this interface keeps
// domain free of that dependency. All methods are safe on a nil receiver.
type Reservation interface {
	// Grow adds streamed output tokens for an undeclared request (a no-op for a
	// declared one, so it may be called unconditionally per output chunk).
	Grow(tokens int)
	// Adjust applies a signed true-up correction (exact input − estimated input).
	Adjust(delta int)
	// Release returns the reservation to the budget; idempotent.
	Release()
}

// HeaderTimeout carries, from the router to the agent, how many milliseconds
// a forwarded request has left. The agent stops the backend call when they
// run out: the router has answered 504 and released the request's occupancy
// by then, so an engine still running it would hold capacity no one counts.
// A duration, not a time, so the hosts' clocks do not matter.
const HeaderTimeout = "X-Hivenet-Timeout-Ms"

// HeaderPrefixAnchors carries, from router to agent, the request's prefix
// anchors (prefixhash.EncodeAnchors): keyed hashes of its message prefixes,
// never text. The agent reports which blocks each anchor maps to once the
// engine has the prompt's tokens, and never forwards the header.
const HeaderPrefixAnchors = "X-Hivenet-Prefix-Anchors"

// HeaderPrefillTokens carries, from router to agent, the prompt tokens the
// router expects the engine to prefill for this request (those not already
// in its cache). The agent sums them over the requests it has not started
// answering and reports the sum to every router.
const HeaderPrefillTokens = "X-Hivenet-Prefill-Tokens"

// TimeoutHeader is the value of HeaderTimeout for a request due at deadline.
func TimeoutHeader(deadline time.Time) string {
	return strconv.FormatInt(max(time.Until(deadline).Milliseconds(), 1), 10)
}

// NewPendingRequest creates a new pending request
func NewPendingRequest(id string, request *ChatRequest, timeout time.Duration) *PendingRequest {
	return &PendingRequest{
		ID:              id,
		Request:         request,
		Response:        make(chan *ChatResponse, 1),
		Error:           make(chan error, 1),
		Deadline:        time.Now().Add(timeout),
		RemainingTokens: -1, // sentinel: processor has not set a value yet
	}
}

// IsExpired checks if the request has exceeded its deadline
func (p *PendingRequest) IsExpired() bool {
	return time.Now().After(p.Deadline)
}

// clientCredentialHeaders are the headers a client uses to authenticate to the
// router. They are the client's router credentials, so they must never travel
// on to agents or backend engines.
var clientCredentialHeaders = []string{"Authorization", "Proxy-Authorization", "X-Api-Key", "Cookie"}

// StripClientCredentials removes the client's router credentials from h. Call
// it on any client header set that will be forwarded downstream.
func StripClientCredentials(h http.Header) {
	for _, k := range clientCredentialHeaders {
		h.Del(k)
	}
}

func CopyHttpHeaders(dst, src http.Header) {
	if dst == nil {
		return
	}
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
	dst.Del("Content-Length") // The handler will set the correct Content-Length.
}

func IsStreamingResponse(headers http.Header) bool {
	// OpenAI and vLLM both use "text/event-stream" for streaming responses.
	return strings.Contains(headers.Get("Content-Type"), "text/event-stream")
}

// ForwardID returns the request ID to send to the backend for the next
// forward attempt: the request ID for the first one, then the request ID
// with "-2", "-3", ... A backend such as vLLM uses the header as its own
// request ID and may still be running an earlier attempt (a same-agent
// retry after a dropped stream), so each attempt gets its own ID; the
// prefix keeps every attempt findable by the request ID.
func (p *PendingRequest) ForwardID() string {
	n := p.attempts.Add(1)
	if n == 1 {
		return p.ID
	}
	return p.ID + "-" + strconv.Itoa(int(n))
}

// SettleDaily settles the request's daily hold with the tokens it used:
// prompt (the backend's count; the held estimate when it reported none) plus
// completion. ok is false when no hold was set, so the caller charges the
// budgets itself.
func (p *PendingRequest) SettleDaily(prompt, completion int) (ok, allowed bool, remaining int, err error) {
	if p.DailyHold == nil {
		return false, true, -1, nil
	}
	if prompt <= 0 {
		prompt = p.HeldInputTokens
	}
	allowed, remaining, err = p.DailyHold.Settle(prompt + completion)
	return true, allowed, remaining, err
}

// ReleaseDaily frees the request's daily hold, if any, without charging:
// after SettleDaily it does nothing.
func (p *PendingRequest) ReleaseDaily() {
	if p.DailyHold != nil {
		p.DailyHold.Release()
	}
}
