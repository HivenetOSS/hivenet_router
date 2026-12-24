// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package provider

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"
)

// Provider is the abstraction for a closed-source AI API used as last-resort fallback.
// When all local routing steps are exhausted and the request's API key carries an
// external_fallback (bring your own key), the processor builds a provider with the
// client's credential and calls Complete, forwarding the original request with the
// model overridden by the one the external_fallback names.
type Provider interface {
	// Name returns the canonical provider name ("openai", "anthropic").
	Name() string

	// Complete forwards the request to the external API using model as the target
	// model (overriding req.Model). Returns a domain.ChatResponse on success.
	Complete(ctx context.Context, req *domain.ChatRequest, model string) (*domain.ChatResponse, error)
}

// Config holds parameters needed to construct a Provider.
type Config struct {
	// Name identifies the provider: "openai" or "anthropic".
	Name string

	// APIKey is passed in the provider-specific auth header. Required.
	APIKey string

	// BaseURL overrides the provider's default API endpoint (e.g. to target an
	// OpenAI-compatible proxy or a local mock). Empty means the provider's
	// canonical public URL. No trailing slash.
	BaseURL string

	// Timeout for individual HTTP calls. 0 means 120 seconds. Ignored with
	// HTTPClient.
	Timeout time.Duration

	// HTTPClient, when set, makes the calls instead of a client of the
	// provider's own: providers built per call (one per BYOK credential)
	// then share its connections. Nil means a new client.
	HTTPClient *http.Client

	// Metrics records outbound HTTP client durations. May be nil.
	Metrics *metrics.RouterMetrics
}

// HTTPError is a provider's non-2xx answer. Error leaves the body out: a
// provider may echo the prompt in it, and errors end up in logs and traces.
// ClientMessage carries it, for the client that sent the request.
type HTTPError struct {
	Provider string
	Status   int
	Body     domain.Text // customer content: the provider may echo the prompt
}

func (e *HTTPError) Error() string { return fmt.Sprintf("%s: HTTP %d", e.Provider, e.Status) }

// ClientMessage is the error with the provider's own explanation, for the
// client only.
func (e *HTTPError) ClientMessage() string {
	return fmt.Sprintf("%s: HTTP %d: %s", e.Provider, e.Status, e.Body.Reveal())
}

// clientFor returns cfg.HTTPClient, or a new client with timeout.
func clientFor(cfg Config, timeout time.Duration) *http.Client {
	if cfg.HTTPClient != nil {
		return cfg.HTTPClient
	}
	return &http.Client{Timeout: timeout}
}
