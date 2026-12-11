// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"

	"hivenet_router/internal/domain"
)

// NIMEngine implements Engine for NVIDIA NIM.
//
// NIM is a profile layer; only the vLLM-backed profile is supported. Engine-
// specific metrics arrive under the vllm: prefix (Task 8); isolation is
// unverified.
type NIMEngine struct {
	// unsupportedOnce guards the unsupported-profile debug log so the 500ms
	// metrics poller emits it once per engine instance instead of every scrape.
	unsupportedOnce sync.Once
}

func (e *NIMEngine) Name() string { return "nim" }

func (e *NIMEngine) WaitForReady(_ context.Context, baseURL string, httpClient *http.Client) error {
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

func (e *NIMEngine) DiscoverModels(_ context.Context, baseURL string, httpClient *http.Client) ([]string, error) {
	resp, err := httpClient.Get(baseURL + "/v1/models")
	if err != nil {
		return nil, fmt.Errorf("failed to query NIM models: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("NIM models endpoint returned status %d", resp.StatusCode)
	}

	var modelsResp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&modelsResp); err != nil {
		return nil, fmt.Errorf("failed to decode NIM models response: %w", err)
	}
	if len(modelsResp.Data) == 0 {
		return nil, fmt.Errorf("no models found on NIM instance")
	}

	models := make([]string, len(modelsResp.Data))
	for i, model := range modelsResp.Data {
		models[i] = model.ID
	}
	return models, nil
}

func (e *NIMEngine) EngineVersion(ctx context.Context, baseURL string, httpClient *http.Client) (string, error) {
	return readVersionField(ctx, httpClient, baseURL+"/v1/version", "release")
}

func (e *NIMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	return forwardOpenAIChatCompletion(ctx, baseURL, httpClient, model, req.RawBytes, e.Name(), options...)
}

// ScrapeMetrics implements MetricsProvider for NIM. NIM exposes its Prometheus
// text on /v1/metrics (not vLLM's /metrics). Only the vLLM-backed profile is
// supported: when the body carries vllm:-prefixed series it is handed to the
// shared vLLM parser, yielding the same BackendMetrics a vLLM engine would
// report. Any other profile (SGLang, TensorRT-LLM, ...) exposes no vllm:
// series, and the scrape returns (nil, nil) — no borrowed or zero figures —
// so the agent stays Tier 1 and the heartbeat ships without routing metrics.
// The body is capped at 8 MiB; a non-200 status is an error and scrape
// failures are non-fatal (the poller logs them and the heartbeat proceeds).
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

	if !hasVLLMMetricsSample(body) {
		e.unsupportedOnce.Do(func() {
			log.Debugf("nim metrics: /v1/metrics carries no vllm: series (container is not the vLLM profile); routing metrics unavailable")
		})
		return nil, nil
	}

	return parseVLLMMetricsBody(bytes.NewReader(body))
}

func hasVLLMMetricsSample(body []byte) bool {
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}

		metricName := line
		if i := bytes.IndexAny(line, "{ \t"); i >= 0 {
			metricName = line[:i]
		}
		if bytes.HasPrefix(metricName, []byte("vllm:")) {
			return true
		}
	}
	return false
}
