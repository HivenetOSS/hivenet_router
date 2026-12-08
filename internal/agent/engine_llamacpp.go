// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"hivenet_router/internal/domain"
)

// LlamaCPPEngine implements Engine for llama.cpp inference servers.
//
// llama.cpp exposes a fully OpenAI-compatible REST API:
//
//	Health check:    GET /health
//	Model discovery: GET /v1/models  (returns the alias set via -a at launch)
//	Chat forwarding: POST /v1/chat/completions
//	Prometheus:      GET /metrics    (requires --metrics at launch)
//
// Launch example:
//
//	./llama-server -m model.gguf -a "ModelAlias" --host 0.0.0.0 --port 8888 --metrics
type LlamaCPPEngine struct{}

func (e *LlamaCPPEngine) Name() string { return "llamacpp" }

func (e *LlamaCPPEngine) WaitForReady(_ context.Context, baseURL string, httpClient *http.Client) error {
	resp, err := httpClient.Get(baseURL + "/health")
	if err != nil {
		return fmt.Errorf("cannot reach llama.cpp server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("llama.cpp health check failed: status %d", resp.StatusCode)
	}
	return nil
}

func (e *LlamaCPPEngine) DiscoverModels(_ context.Context, baseURL string, httpClient *http.Client) ([]string, error) {
	resp, err := httpClient.Get(baseURL + "/v1/models")
	if err != nil {
		return nil, fmt.Errorf("failed to query llama.cpp models: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("llama.cpp models endpoint returned status %d", resp.StatusCode)
	}

	var modelsResp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&modelsResp); err != nil {
		return nil, fmt.Errorf("failed to decode llama.cpp models response: %w", err)
	}

	if len(modelsResp.Data) == 0 {
		return nil, fmt.Errorf("no models found on llama.cpp instance")
	}

	models := make([]string, len(modelsResp.Data))
	for i, m := range modelsResp.Data {
		models[i] = m.ID
	}
	return models, nil
}

// ScrapeMetrics implements MetricsProvider by fetching llama.cpp's /metrics endpoint.
// Requires --metrics at launch. A 5-second timeout is applied via the caller-supplied
// context. Scrape failures are non-fatal: the heartbeat proceeds without backend metrics.
//
// Reuses parsePrometheusTextFull and metricVal from engine_vllm.go (same
// package). PreemptionsTotal is always nil — llama.cpp has no preemption
// mechanism.
func (e *LlamaCPPEngine) ScrapeMetrics(ctx context.Context, baseURL string, httpClient *http.Client) (*domain.BackendMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/metrics", nil)
	if err != nil {
		return nil, fmt.Errorf("llamacpp ScrapeMetrics: build request: %w", err)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("llamacpp ScrapeMetrics: GET /metrics: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("llamacpp ScrapeMetrics: /metrics returned HTTP %d", resp.StatusCode)
	}

	scalars, _, _, _ := parsePrometheusTextFull(resp.Body)

	m := &domain.BackendMetrics{}
	m.KVCacheUtilization = metricVal(scalars, "llamacpp:kv_cache_usage_ratio")
	m.RunningRequests = metricVal(scalars, "llamacpp:requests_processing")
	m.WaitingRequests = metricVal(scalars, "llamacpp:requests_deferred")
	// PreemptionsTotal left nil — llama.cpp has no preemption mechanism.
	// TTFT and ITL are not supported on llama.cpp: it exposes no
	// time-to-first-token or inter-token-latency histogram, so the TTFT/ITL
	// scalar and histogram fields stay nil (no series) on this engine.
	// Token throughput gauges — llama.cpp only.
	m.PredictedTokensPerSecond = metricVal(scalars, "llamacpp:predicted_tokens_seconds")
	m.PromptTokensPerSecond = metricVal(scalars, "llamacpp:prompt_tokens_seconds")
	// Decode-phase counters for the universal output-speed formula:
	// tokens_predicted_total is the cumulative count of sampled
	// (decode-phase) tokens and tokens_predicted_seconds_total the seconds
	// spent producing them, so their rate() ratio is the measured output
	// speed.
	m.DecodeTokensTotal = metricVal(scalars, "llamacpp:tokens_predicted_total")
	m.DecodeSecondsTotal = metricVal(scalars, "llamacpp:tokens_predicted_seconds_total")
	return m, nil
}

func (e *LlamaCPPEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	return forwardOpenAIChatCompletion(ctx, baseURL, httpClient, model, req.RawBytes.Bytes(), e.Name(), options...)
}

// llamaRender renders messages through llama.cpp's /apply-template, then
// tokenizes the prompt with special tokens parsed, as the server does.
func llamaRender(ctx context.Context, httpClient *http.Client, baseURL string, req map[string]any) ([]int, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/apply-template", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("apply-template: HTTP %d", resp.StatusCode)
	}
	var tpl struct {
		Prompt domain.Text `json:"prompt"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(&tpl); err != nil {
		return nil, errors.New(domain.DescribeDecodeError(err)) // a decode error quotes the prompt
	}
	return postTokens(ctx, httpClient, baseURL+"/tokenize", map[string]any{"content": tpl.Prompt.Reveal(), "add_special": true, "parse_special": true})
}

// MessageStartToken implements messageStartProber with llama.cpp's
// /apply-template and /tokenize.
func (e *LlamaCPPEngine) MessageStartToken(ctx context.Context, baseURL string, httpClient *http.Client, _ string) (int, error) {
	return probeMessageStart(func(msgs []map[string]string) ([]int, error) {
		return llamaRender(ctx, httpClient, baseURL, map[string]any{"messages": msgs})
	})
}

// TokenizeChat implements chatTokenizer with llama.cpp's /apply-template and /tokenize.
func (e *LlamaCPPEngine) TokenizeChat(ctx context.Context, baseURL string, httpClient *http.Client, _ string, body []byte) ([]int, error) {
	var p chatParts
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, errors.New(domain.DescribeDecodeError(err))
	}
	req := map[string]any{"messages": p.Messages}
	if len(p.Tools) > 0 && string(p.Tools) != "null" {
		req["tools"] = p.Tools
	}
	return llamaRender(ctx, httpClient, baseURL, req)
}
