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

// TRTLLMEngine implements Engine for TensorRT-LLM inference servers
// (trtllm-serve 1.3.0 or newer).
//
// Routing metrics come from the /prometheus/metrics endpoint. In 1.3.0 the
// endpoint itself is served only when return_perf_metrics is true (it
// returns 404 otherwise), and it only carries the queue and KV gauges when
// the server runs with BOTH return_perf_metrics: true and
// enable_iter_perf_stats: true: the trtllm_num_requests_* and
// trtllm_kv_cache_* series are set by the iteration-stats loop, which runs
// only when enable_iter_perf_stats is on (default false). Its own /metrics
// endpoint exposes iteration statistics
// cleared on read and is never polled. It exposes no chat-template tokenize
// endpoint.
type TRTLLMEngine struct {
	metricsWarningOnce sync.Once
	metricsWarned      bool // set together with metricsWarningOnce; read by tests
	// finishReasonSeedOnce seeds the known finish reasons at 0 on the first
	// scrape that carries no trtllm_request_success_total series (see
	// ScrapeMetrics).
	finishReasonSeedOnce sync.Once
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

// EngineVersion reads trtllm-serve's version from GET /version
// ({"version": "1.3.0"}).
func (e *TRTLLMEngine) EngineVersion(ctx context.Context, baseURL string, httpClient *http.Client) (string, error) {
	return readVersionField(ctx, httpClient, baseURL+"/version", "version")
}

// agentInFlightEngine is an optional Engine capability: engines whose own
// running-requests gauge does not track in-flight work reliably, so the agent
// reports its own in-flight count for them instead of the engine's gauge.
type agentInFlightEngine interface {
	runningFromAgent()
}

// runningFromAgent marks TRTLLMEngine: trtllm-serve refreshes its iteration
// statistics only when a request completes, so trtllm_num_requests_running
// stays at its last value on an idle server and lags roughly five seconds
// under load. The agent substitutes its own in-flight count for the running
// gauge; the trtllm KV and waiting gauges refresh the same way and stay
// advisory.
func (e *TRTLLMEngine) runningFromAgent() {}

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
		// Transport errors are routine — connection refused while the engine
		// is still loading, for instance — and say nothing about the metrics
		// config: report them to the caller without the config warning.
		return nil, fmt.Errorf("trtllm ScrapeMetrics: GET /prometheus/metrics: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("trtllm ScrapeMetrics: /prometheus/metrics returned HTTP %d", resp.StatusCode)
		if resp.StatusCode == http.StatusNotFound {
			// A 404 means the endpoint itself is not served: on trtllm-serve
			// 1.3.0, /prometheus/metrics exists only when return_perf_metrics
			// is enabled — a config problem, not an older build. Warn once;
			// transport errors above must not spend this warning.
			e.warnMetricsUnavailable(err)
		}
		return nil, err
	}

	scalars, buckets, finishReasons, sums, maxima := parsePrometheusTextFull(resp.Body)
	m := &domain.BackendMetrics{}
	// Attention-data-parallel deployments report one utilization series per
	// rank: the binding rank is the busiest one, so take the max. Single-rank
	// servers expose one series and this is just its value.
	m.KVCacheUtilization = metricMax(maxima, "trtllm_kv_cache_utilization")
	// Capacity is the sum over the ranks: each holds a share of the KV cache.
	maxBlocks := metricSum(sums, "trtllm_kv_cache_max_blocks")
	tokensPerBlock := metricVal(scalars, "trtllm_kv_cache_tokens_per_block")
	if maxBlocks != nil && tokensPerBlock != nil {
		capacity := *maxBlocks * *tokensPerBlock
		m.KVCapacityTokens = &capacity
	}
	// Running is overridden with the agent's own in-flight count in
	// Agent.scrapeEngineMetrics (see agentInFlightEngine); both trtllm figures
	// refresh only when a request completes, so they lag and stay advisory.
	m.RunningRequests = metricVal(scalars, "trtllm_num_requests_running")
	// Waiting and decode time are summed across every reported series like the
	// KV figures: a data-parallel deployment exposes one series per rank, and
	// the first-occurrence scalar map would count a single rank's share.
	m.WaitingRequests = metricSum(sums, "trtllm_num_requests_waiting")

	const ttftName = "trtllm_time_to_first_token_seconds"
	ttftPts := mergeBucketVariants(buckets[ttftName])
	m.AvgTTFTSeconds = histogramAvg(sums, ttftName+"_sum", ttftName+"_count")
	m.P90TTFTSeconds = histogramQuantile(ttftPts, 0.9)
	m.TTFTHistogram = bucketsToSnapshot(
		ttftPts,
		metricSum(sums, ttftName+"_sum"),
		metricSum(sums, ttftName+"_count"),
	)

	// Decode tokens are derived, not read directly: trtllm skips the
	// decode-time observation for a request that produced no token after the
	// first, so generation_tokens_total minus the decode-time count would
	// overstate every single-token answer by one token. Subtract the TTFT
	// histogram count instead — exactly one first token per request.
	if generationTokens := metricSum(sums, "trtllm_generation_tokens_total"); generationTokens != nil {
		if firstTokens := metricSum(sums, ttftName+"_count"); firstTokens != nil {
			decodeTokens := *generationTokens - *firstTokens
			if decodeTokens < 0 {
				decodeTokens = 0
			}
			m.DecodeTokensTotal = &decodeTokens
		}
	}
	m.DecodeSecondsTotal = metricSum(sums, "trtllm_request_decode_time_seconds_sum")

	// Inter-token latency: trtllm's per-output-token time. Unlike vLLM's and
	// SGLang's inter_token_latency_seconds, which observe one sample per
	// generated token, trtllm_time_per_output_token_seconds gets one
	// observation per request — that request's mean time per output token
	// (measured on 1.3.0: 5 observations for 95 decode tokens). The histogram's
	// _count therefore counts requests and its average is request-weighted,
	// so a fleet quantile computed across engines mixes two different
	// distributions. The figures are shipped as-is; changing the semantics
	// silently would skew comparisons the other way.
	const itlName = "trtllm_time_per_output_token_seconds"
	itlPts := mergeBucketVariants(buckets[itlName])
	m.AvgITLSeconds = histogramAvg(sums, itlName+"_sum", itlName+"_count")
	m.P90ITLSeconds = histogramQuantile(itlPts, 0.9)
	m.ITLHistogram = bucketsToSnapshot(
		itlPts,
		metricSum(sums, itlName+"_sum"),
		metricSum(sums, itlName+"_count"),
	)

	// Prefill counters for the agent's windowed prefill speed.
	m.PrefillSecondsTotal = metricSum(sums, "trtllm_request_prefill_time_seconds_sum")
	m.PrefillRequestsTotal = metricSum(sums, "trtllm_request_prefill_time_seconds_count")
	// Cache-hit tokens are excluded: prompt tokens minus the cached ones,
	// clamped at 0 against counter skew.
	if promptTokens := metricSum(sums, "trtllm_prompt_tokens_total"); promptTokens != nil {
		computed := *promptTokens
		if cached := metricSum(sums, "trtllm_prompt_cached_tokens_total"); cached != nil {
			computed -= *cached
		}
		if computed < 0 {
			computed = 0
		}
		m.PrefillComputedTokensTotal = &computed
	}

	// Finish-reason breakdown: parsePrometheusTextFull captures
	// trtllm_request_success_total{finished_reason=...} like vLLM's.
	//
	// trtllm creates the series only after the first request completes, so a
	// freshly started server scrapes with no finish-reason map at all. Seed
	// the known reasons at 0 once — on the first scrape without the series —
	// so the router's engineFinishReasonTracker records a 0/0 baseline
	// instead of taking the engine's first non-empty map as its baseline,
	// which would drop every request counted before that scrape (measured
	// live: router 68 vs engine 76).
	if len(finishReasons) > 0 {
		m.FinishReasonCounts = finishReasons
	} else {
		e.finishReasonSeedOnce.Do(func() {
			m.FinishReasonCounts = map[string]uint64{"stop": 0, "length": 0}
		})
	}

	// A successful scrape (HTTP 200, parsed metrics) that carries neither KV
	// nor running data means the iteration-stats loop is off: both
	// return_perf_metrics and enable_iter_perf_stats are required. Warn once.
	if m.KVCacheUtilization == nil && m.RunningRequests == nil {
		e.warnMetricsUnavailable(fmt.Errorf(
			"the response carries neither trtllm_kv_cache_* nor trtllm_num_requests_* metrics: set BOTH return_perf_metrics: true and enable_iter_perf_stats: true in the trtllm-serve config and start it with trtllm-serve <model> --config <file>"))
	}

	return m, nil
}

// warnMetricsUnavailable logs the metrics-config problem once per process.
func (e *TRTLLMEngine) warnMetricsUnavailable(err error) {
	e.metricsWarningOnce.Do(func() {
		e.metricsWarned = true
		log.Warnf("TensorRT-LLM: the agent cannot read routing metrics: set return_perf_metrics: true and enable_iter_perf_stats: true in the trtllm-serve config (trtllm-serve 1.3.0 or later): %v", err)
	})
}

func (e *TRTLLMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	return forwardOpenAIChatCompletion(ctx, baseURL, httpClient, model, req.RawBytes, e.Name(), options...)
}
