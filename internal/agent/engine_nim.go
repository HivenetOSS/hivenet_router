// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"hivenet_router/internal/domain"
)

// NIMEngine implements Engine for NVIDIA NIM.
//
// A NIM container is a profile layer over an inference engine: a vLLM-backed
// profile and an SGLang-backed profile. NIMEngine detects the profile in
// WaitForReady — GET /version answers only on the vLLM profile, GET
// /server_info only on the SGLang profile — and delegates everything else to
// VLLMEngine or SGLangEngine, so NIM inherits token-precise prefix routing,
// KV events, the cache salt, version reporting and future engine work. Only
// the paths where NIM differs from the engines are handled here: readiness
// on /v1/health/ready, metrics on /v1/metrics, and the NIM release on
// /v1/version. The release is logged, never reported as the engine version:
// the router's cache-salt gates are written against the engine version.
type NIMEngine struct {
	mu sync.Mutex
	// backend is the detected profile's engine (VLLMEngine or SGLangEngine),
	// set by WaitForReady or, for a caller that skipped it, by the first
	// delegating call.
	backend Engine
	profile string

	// unknownMetricsOnce guards the unknown-profile debug log so the metrics
	// poller emits it once per engine instance instead of every scrape.
	unknownMetricsOnce sync.Once
	// nimReleaseOnce logs the NIM release once, at the first version read.
	nimReleaseOnce sync.Once
}

// Profile names, as detected from the NIM container.
const (
	nimProfileVLLM   = "vllm"
	nimProfileSGLang = "sglang"
)

func (e *NIMEngine) Name() string { return "nim" }

// resolveBackend returns the backend engine, detecting the profile from the
// NIM container when WaitForReady has not done it yet. The vLLM profile is
// the only one that serves GET /version; the SGLang profile serves GET
// /server_info. Neither answering with a version is an error: the engine
// behind the NIM container is unknown.
func (e *NIMEngine) resolveBackend(ctx context.Context, baseURL string, httpClient *http.Client) (Engine, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.backend != nil {
		return e.backend, nil
	}
	if _, err := readVersionField(ctx, httpClient, baseURL+"/version", "version"); err == nil {
		e.backend, e.profile = &VLLMEngine{}, nimProfileVLLM
		return e.backend, nil
	}
	if _, err := readVersionField(ctx, httpClient, baseURL+"/server_info", "version"); err == nil {
		e.backend, e.profile = &SGLangEngine{}, nimProfileSGLang
		return e.backend, nil
	}
	return nil, fmt.Errorf("cannot identify the NIM profile: neither /version (vLLM profile) nor /server_info (SGLang profile) reports a version")
}

func (e *NIMEngine) WaitForReady(ctx context.Context, baseURL string, httpClient *http.Client) error {
	if _, err := e.resolveBackend(ctx, baseURL, httpClient); err != nil {
		return err
	}
	resp, err := httpClient.Get(baseURL + "/v1/health/ready")
	if err != nil {
		return fmt.Errorf("cannot reach NIM server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("NIM health check failed: status %d", resp.StatusCode)
	}
	return nil
}

func (e *NIMEngine) DiscoverModels(ctx context.Context, baseURL string, httpClient *http.Client) ([]string, error) {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return nil, err
	}
	return backend.DiscoverModels(ctx, baseURL, httpClient)
}

// EngineVersion reports the backend engine's version (vLLM /version, SGLang
// /server_info), not the NIM release: the router's cache-salt gates compare
// the version an agent reports against engine thresholds (cachesalt.Support).
// The NIM release is read once from /v1/version and logged alongside it.
func (e *NIMEngine) EngineVersion(ctx context.Context, baseURL string, httpClient *http.Client) (string, error) {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return "", err
	}
	vr, ok := backend.(VersionReporter)
	if !ok {
		return "", fmt.Errorf("nim profile %s does not report an engine version", e.profile)
	}
	v, err := vr.EngineVersion(ctx, baseURL, httpClient)
	if err != nil {
		return "", err
	}
	e.nimReleaseOnce.Do(func() {
		release, err := readVersionField(ctx, httpClient, baseURL+"/v1/version", "release")
		if err != nil {
			log.Debugf("nim version: /v1/version carries no release: %v", err)
			return
		}
		log.Infof("NIM release %s (engine %s version %s)", release, backend.Name(), v)
	})
	return v, nil
}

func (e *NIMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return nil, nil, err
	}
	return backend.ForwardChat(ctx, baseURL, httpClient, model, req, options...)
}

// ScrapeMetrics implements MetricsProvider for NIM. NIM exposes its
// Prometheus text on /v1/metrics (not the engines' /metrics), produced by the
// backend engine: the first non-comment sample names the metric family
// (vllm:... or sglang:...), and the body is handed to that engine's parser,
// yielding the same BackendMetrics the engine itself would report — both
// profiles ship routing metrics. A body in neither family returns (nil, nil)
// — no borrowed or zero figures. The body is capped at 8 MiB; a non-200
// status is an error, and scrape failures are non-fatal (the poller logs them
// and the heartbeat proceeds).
func (e *NIMEngine) ScrapeMetrics(ctx context.Context, baseURL string, httpClient *http.Client) (*domain.BackendMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/metrics", nil)
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: build request: %w", err)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: GET /v1/metrics: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("nim ScrapeMetrics: /v1/metrics returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: read /v1/metrics: %w", err)
	}

	switch prefix := firstMetricSample(body); {
	case strings.HasPrefix(prefix, "vllm:"):
		return parseVLLMMetricsBody(bytes.NewReader(body))
	case strings.HasPrefix(prefix, "sglang:"):
		// NIM has no SGLangEngine state: decode seconds are raw e2e−TTFT, floored at zero.
		return parseSGLangMetricsBody(bytes.NewReader(body))
	default:
		e.unknownMetricsOnce.Do(func() {
			log.Debugf("nim metrics: /v1/metrics carries no vllm: or sglang: series (unrecognized profile %q); routing metrics unavailable", prefix)
		})
		return nil, nil
	}
}

// firstMetricSample returns the metric name of the body's first non-comment
// sample ("vllm:num_requests_running" for a line "vllm:num_requests_running
// 3"), or "" when the body has none.
func firstMetricSample(body []byte) string {
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		name := line
		if i := bytes.IndexAny(line, "{ \t"); i >= 0 {
			name = line[:i]
		}
		return string(name)
	}
	return ""
}

// Warm delegates to the backend engine when it warms its model (the SGLang
// profile reports healthy before its first request has compiled the kernels
// it needs; the vLLM profile needs no warm-up), and is a no-op otherwise.
func (e *NIMEngine) Warm(ctx context.Context, baseURL string, httpClient *http.Client, model string) error {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return err
	}
	if w, ok := backend.(Warmer); ok {
		return w.Warm(ctx, baseURL, httpClient, model)
	}
	return nil
}

// MessageStartToken implements messageStartProber by delegating to the
// backend engine (vLLM's /tokenize, SGLang's /v1/tokenize).
func (e *NIMEngine) MessageStartToken(ctx context.Context, baseURL string, httpClient *http.Client, model string) (int, error) {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return 0, err
	}
	if p, ok := backend.(messageStartProber); ok {
		return p.MessageStartToken(ctx, baseURL, httpClient, model)
	}
	return 0, fmt.Errorf("nim profile %s cannot probe the message-start token", e.profile)
}

// TokenizeChat implements chatTokenizer by delegating to the backend engine.
func (e *NIMEngine) TokenizeChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, body []byte) ([]int, error) {
	backend, err := e.resolveBackend(ctx, baseURL, httpClient)
	if err != nil {
		return nil, err
	}
	if t, ok := backend.(chatTokenizer); ok {
		return t.TokenizeChat(ctx, baseURL, httpClient, model, body)
	}
	return nil, fmt.Errorf("nim profile %s cannot tokenize a chat request", e.profile)
}

// promptTokensInResponse marks NIM as a candidate for prompt token IDs in the
// response (return_token_ids): the vLLM profile answers it, while the SGLang
// profile fails the probe and the agent falls back to background tokenization.
func (e *NIMEngine) promptTokensInResponse() {}
