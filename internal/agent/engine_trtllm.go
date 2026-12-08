// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"hivenet_router/internal/domain"
)

// TRTLLMEngine implements Engine for TensorRT-LLM inference servers.
//
// TensorRT-LLM's /prometheus/metrics endpoint requires return_perf_metrics: true.
// Its own /metrics endpoint exposes iteration statistics cleared on read and is
// never polled. It exposes no ITL histogram or chat-template tokenize endpoint.
type TRTLLMEngine struct{}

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

func (e *TRTLLMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	return forwardOpenAIChatCompletion(ctx, baseURL, httpClient, model, req.RawBytes, e.Name(), options...)
}
