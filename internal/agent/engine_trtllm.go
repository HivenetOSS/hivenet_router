// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"hivenet_router/internal/domain"
)

// TRTLLMEngine implements Engine for TensorRT-LLM inference servers.
//
// TensorRT-LLM's /prometheus/metrics endpoint requires return_perf_metrics: true.
// Its own /metrics endpoint exposes iteration statistics cleared on read and is
// never polled. It exposes no ITL histogram or chat-template tokenize endpoint.
type TRTLLMEngine struct {
	metricsWarningOnce sync.Once
}

func (e *TRTLLMEngine) Name() string { return "trtllm" }

func (e *TRTLLMEngine) WaitForReady(_ context.Context, baseURL string, httpClient *http.Client) error {
	resp, err := httpClient.Get(baseURL + "/health")
	if err != nil {
		return fmt.Errorf("cannot reach TensorRT-LLM server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("TensorRT-LLM health check failed: status %d", resp.StatusCode)
	}
	return nil
}

func (e *TRTLLMEngine) DiscoverModels(_ context.Context, baseURL string, httpClient *http.Client) ([]string, error) {
	resp, err := httpClient.Get(baseURL + "/v1/models")
	if err != nil {
		return nil, fmt.Errorf("failed to query TensorRT-LLM models: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("TensorRT-LLM models endpoint returned status %d", resp.StatusCode)
	}

	var modelsResp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&modelsResp); err != nil {
		return nil, fmt.Errorf("failed to decode TensorRT-LLM models response: %w", err)
	}
	if len(modelsResp.Data) == 0 {
		return nil, fmt.Errorf("no models found on TensorRT-LLM instance")
	}

	models := make([]string, len(modelsResp.Data))
	for i, model := range modelsResp.Data {
		models[i] = model.ID
	}
	return models, nil
}

// ScrapeMetrics implements MetricsProvider by reading TensorRT-LLM's
// /prometheus/metrics endpoint. Scrape failures are non-fatal to the agent's
// heartbeat; the caller logs the error and proceeds without backend metrics.
func (e *TRTLLMEngine) ScrapeMetrics(ctx context.Context, baseURL string, httpClient *http.Client) (*domain.BackendMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/prometheus/metrics", nil)
	if err != nil {
		return nil, fmt.Errorf("trtllm ScrapeMetrics: build request: %w", err)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		err = fmt.Errorf("trtllm ScrapeMetrics: GET /prometheus/metrics: %w", err)
		e.warnMetricsUnavailable(err)
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("trtllm ScrapeMetrics: /prometheus/metrics returned HTTP %d", resp.StatusCode)
		e.warnMetricsUnavailable(err)
		return nil, err
	}

	scalars, buckets, _, sums := parsePrometheusTextFull(resp.Body)
	m := &domain.BackendMetrics{}
	m.KVCacheUtilization = metricVal(scalars, "trtllm_kv_cache_utilization")
	// Multi-rank deployments report one series per rank; capacity uses the first
	// series for now (single-rank is in scope; add per-rank summing if needed).
	maxBlocks := metricVal(scalars, "trtllm_kv_cache_max_blocks")
	tokensPerBlock := metricVal(scalars, "trtllm_kv_cache_tokens_per_block")
	if maxBlocks != nil && tokensPerBlock != nil {
		capacity := *maxBlocks * *tokensPerBlock
		m.KVCapacityTokens = &capacity
	}
	m.RunningRequests = metricVal(scalars, "trtllm_num_requests_running")
	m.WaitingRequests = metricVal(scalars, "trtllm_num_requests_waiting")

	const ttftName = "trtllm_time_to_first_token_seconds"
	m.AvgTTFTSeconds = histogramAvg(sums, ttftName+"_sum", ttftName+"_count")
	m.P90TTFTSeconds = histogramQuantile(buckets[ttftName], 0.9)
	m.TTFTHistogram = bucketsToSnapshot(
		buckets[ttftName],
		metricSum(sums, ttftName+"_sum"),
		metricSum(sums, ttftName+"_count"),
	)

	if generationTokens := metricVal(scalars, "trtllm_generation_tokens_total"); generationTokens != nil {
		if decodeRequests := metricVal(scalars, "trtllm_request_decode_time_seconds_count"); decodeRequests != nil {
			decodeTokens := *generationTokens - *decodeRequests
			if decodeTokens < 0 {
				decodeTokens = 0
			}
			m.DecodeTokensTotal = &decodeTokens
		}
	}
	m.DecodeSecondsTotal = metricVal(scalars, "trtllm_request_decode_time_seconds_sum")

	// TRT-LLM has no inter-token histogram, preemption counter, or prefill
	// counters. Leave those fields nil; engineWindow.apply derives decode step
	// timing from the cumulative decode seconds per token.
	return m, nil
}

func (e *TRTLLMEngine) warnMetricsUnavailable(err error) {
	e.metricsWarningOnce.Do(func() {
		log.Warnf("TensorRT-LLM: the agent cannot read routing metrics because return_perf_metrics: true is not enabled on trtllm-serve (or the endpoint is unreachable): %v", err)
	})
}

func (e *TRTLLMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	return forwardOpenAIChatCompletion(ctx, baseURL, httpClient, model, req.RawBytes, e.Name(), options...)
}
