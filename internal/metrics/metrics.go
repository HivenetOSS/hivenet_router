// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package metrics

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hivenet_router/internal/domain"

	logging "github.com/ipfs/go-log/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

var log = logging.Logger("metrics")

// agentLabels are the Prometheus label names carried on every routing-table
// metric that is scoped to a single agent.
var agentLabels = []string{"peer_id", "region", "engine", "model", "capacity", "organization", "machine"}

// RouterMetrics holds all Prometheus collectors for the routing table.
// It is safe for concurrent use after construction.
type RouterMetrics struct {
	// health answers /health and /ready on the metrics server (SetHealthHandler).
	health atomic.Pointer[http.Handler]
	// metricsTokens are the digests of the tokens /metrics accepts
	// (SetMetricsTokens); nil leaves /metrics open.
	metricsTokens atomic.Pointer[[][sha256.Size]byte]

	reapOnce        sync.Once
	admissionReaped prometheus.Counter

	// registry is the private Prometheus registry used by this instance.
	// Using a private registry (instead of the global default) allows multiple
	// RouterMetrics instances to coexist in the same process (e.g. in tests)
	// without MustRegister panicking on duplicate metric names.
	registry *prometheus.Registry

	// agentInfo is set to 1 while an agent is registered in the routing table.
	// Labels: peer_id, region, engine, model, capacity.
	agentInfo *prometheus.GaugeVec

	// agentHealthy tracks the health status of each registered agent.
	// Value is 1 when healthy, 0 when the health monitor marks it unhealthy.
	// Labels: peer_id, region, engine, model, capacity.
	agentHealthy *prometheus.GaugeVec

	// agentLastSeen is the Unix timestamp of the last heartbeat received from
	// the agent. Updated on registration and on every successful heartbeat.
	// Labels: peer_id, region, engine, model, capacity.
	agentLastSeen *prometheus.GaugeVec

	// requestsRouted counts every request successfully forwarded to an agent.
	// Labels: region, engine, model (peer_id omitted — selector may pick
	// different agents per request, keeping cardinality bounded).
	requestsRouted *prometheus.CounterVec

	// requestsFailed counts every request that could not be forwarded
	// (no healthy agent, forwarding error, etc.).
	// Labels: region, engine, model.
	requestsFailed *prometheus.CounterVec

	// --- Universal per-agent metrics (Ticket 2) ---
	// Labels: peer_id, model, engine

	// agentSuccessTotal counts lifetime successful requests per agent (HTTP 200).
	agentSuccessTotal *prometheus.CounterVec

	// agentFailedTotal counts lifetime failed requests per agent.
	agentFailedTotal *prometheus.CounterVec

	// agentSuccessRate is the derived success rate (0–1.0) per agent.
	agentSuccessRate *prometheus.GaugeVec

	// agentCapacityUtil is the real-time ActiveRequests/Capacity ratio per agent.
	agentCapacityUtil *prometheus.GaugeVec

	// agentInputTokens counts lifetime prompt tokens consumed per agent.
	agentInputTokens *prometheus.CounterVec

	// agentOutputTokens counts lifetime completion tokens produced per agent.
	agentOutputTokens *prometheus.CounterVec

	// agentRejectedTotal counts times TryAcquireSlot returned false per agent.
	agentRejectedTotal *prometheus.CounterVec

	// agentDisconnections counts lifetime disconnections per agent.
	agentDisconnections *prometheus.CounterVec

	// agentConnectionResets counts stale-connection evictions performed by the
	// dispatcher when a forward fails on a dead libp2p connection. Labels: model, reason.
	agentConnectionResets *prometheus.CounterVec

	// streamTruncatedTotal counts streamed responses that ended before the
	// backend's terminal marker (finish_reason / [DONE]) — the client received
	// a partial response and the router injected a terminal SSE error frame.
	// Labels: model, reason (upstream_error | missing_terminal).
	streamTruncatedTotal *prometheus.CounterVec

	// agentFailureTotal counts times the health monitor marked an agent unhealthy
	// due to missed heartbeats (network/process death).
	// Labels: peer_id, model, engine, organization, machine.
	agentFailureTotal *prometheus.CounterVec

	// modelBackendFailureTotal counts times an agent reported its backend
	// (vLLM/SGLang/Ollama/etc.) as unhealthy via heartbeat health check.
	// Labels: peer_id, model, engine, organization, machine.
	modelBackendFailureTotal *prometheus.CounterVec

	// --- Per-tenant billing metrics ---
	// Labels: tenant_id, model

	// tenantInputTokens counts lifetime prompt tokens per tenant.
	tenantInputTokens *prometheus.CounterVec

	// tenantOutputTokens counts lifetime completion tokens per tenant.
	tenantOutputTokens *prometheus.CounterVec

	// tenantCachedInputTokens counts lifetime prompt tokens the engine
	// reported serving from its prefix cache per tenant (a subset of
	// tenantInputTokens).
	tenantCachedInputTokens *prometheus.CounterVec

	// cachedInputClamped counts responses whose engine-reported cached prompt
	// tokens exceeded the prompt (or were negative) and were bounded to it.
	// Labels: model.
	cachedInputClamped *prometheus.CounterVec

	// tenantRequestSuccess counts successfully served requests per tenant.
	tenantRequestSuccess *prometheus.CounterVec

	// tenantRequestFailed counts failed/rejected requests per tenant.
	tenantRequestFailed *prometheus.CounterVec

	// tenantRateLimited counts requests rejected due to RPM quota per tenant.
	tenantRateLimited *prometheus.CounterVec

	// cacheIsolationEnabled is 1 when the router isolates tenants' prefix
	// caches (cache salt on), else 0 (SetCacheIsolation).
	cacheIsolationEnabled prometheus.Gauge

	// cacheSaltSecretMismatch counts the live routers of the site whose
	// cache-salt secret differs from this router's (SetCacheSaltSecretMismatch).
	cacheSaltSecretMismatch prometheus.Gauge

	// agentAuthRefused counts agents refused with a signed agent token, by
	// reason (AgentAuthRefused).
	agentAuthRefused *prometheus.CounterVec

	// tenantQuotaRPMLimit exposes the configured RPM limit per tenant (0 = unlimited).
	// Populated only for keys on the legacy flat quota shape. Per-model keys
	// leave this series at its seeded 0 value — see tenantPerModelQuotaRPMLimit
	// for the per-(tenant, model) ceiling.
	tenantQuotaRPMLimit *prometheus.GaugeVec

	// tenantQuotaTPDLimit exposes the configured tokens-per-day limit per tenant
	// (0 = unlimited). Same flat-shape-only semantics as tenantQuotaRPMLimit.
	tenantQuotaTPDLimit *prometheus.GaugeVec

	// tenantPerModelQuotaRPMLimit exposes the effective per-minute RPM ceiling
	// for a (tenant, model) pair. For per-model keys this is
	// requests_per_minute_per_replica × live healthy replicas, refreshed on
	// every admission so the gauge tracks fleet scaling. Unused (and never
	// touched) by the legacy flat path. 0 = unlimited.
	tenantPerModelQuotaRPMLimit *prometheus.GaugeVec

	// tenantPerModelQuotaTPDLimit exposes the configured tokens-per-day budget
	// for a (tenant, model) pair. 0 = unlimited. Unused by the legacy flat path.
	tenantPerModelQuotaTPDLimit *prometheus.GaugeVec

	// tenantTokensUsedToday tracks how many tokens the tenant has consumed so far
	// today (UTC calendar day). Updated on every successful AllowInputTokens /
	// AllowOutputTokens deduction and reset to the new value on UTC midnight rollover.
	// Label: tenant_id.
	tenantTokensUsedToday *prometheus.GaugeVec

	// tenantTokenLimited counts requests rejected due to the daily token budget.
	// Labels: tenant_id, phase (input|output).
	tenantTokenLimited *prometheus.CounterVec

	// tenantRequestDuration is an end-to-end histogram of request duration
	// (from handler entry to response written) per tenant and model.
	// Labels: tenant_id, model.
	tenantRequestDuration *prometheus.HistogramVec

	// requestDuration is an end-to-end histogram of request duration
	// (from handler entry to response written) per tenant, agent, model, and status.
	// Labels: tenant_id, peer_id, model, status_code.
	requestDuration *prometheus.HistogramVec

	// tenantLastRequestTimestamp is the Unix timestamp (seconds) of the most
	// recent request received from the tenant (set at handler entry).
	// Labels: tenant_id.
	tenantLastRequestTimestamp *prometheus.GaugeVec

	// quotaBackendErrors counts Redis quota backend call failures (fail-open events).
	quotaBackendErrors prometheus.Counter

	// --- Admission-control metrics ---

	// admissionRejections counts requests rejected by an admission gate, labelled
	// by the gate that rejected it. reason ∈ {b1, b2, b3, b4_occupancy, b4_itpm,
	// b4_otpm, b4_rpm}; the existing per-tenant RPM path reports via
	// tenantRateLimited (b4_rpm is the serverless per-model request rate).
	// Labels: reason, model.
	admissionRejections *prometheus.CounterVec

	// --- Cross-site redirect metrics (internal/redirect) ---

	// redirects counts 307s written to a sibling site. hop is the redirect
	// count after this one; hop="2" means the sibling map was stale.
	// Labels: model, site, hop, reason (miss, overload).
	redirects *prometheus.CounterVec

	// overloadSpillSkipped counts requests for a model full on this router
	// that the overload spill did not redirect. Labels: model, reason.
	overloadSpillSkipped *prometheus.CounterVec

	// routingStrategies counts requests routed with a strategy their API key
	// chose, by strategy and source (key = the key's default, header =
	// X-Hivenet-Routing-Strategy). Requests left to the model's policy are
	// not counted.
	routingStrategies *prometheus.CounterVec

	// redirectRejections counts refused redirect tokens, by reason ∈
	// {malformed, signature, expired, clock, site, path, scope, replay, key,
	// body}.
	// A rise in "expired" means clients take longer than the token TTL to
	// follow; "replay" means a token was presented twice.
	// Labels: reason.
	redirectRejections *prometheus.CounterVec

	// --- Hold-at-zero metrics (internal/wake) ---

	// wakeHolds counts requests held while a model scaled to zero wakes, by
	// how the hold ended: woken, expired (503 model_waking), full (503
	// model_waking at once) or gone (the client left).
	// Labels: model, outcome.
	wakeHolds *prometheus.CounterVec
	// forwardRefused counts the requests refused at the forward slots, by
	// reason: the router was at its ceiling of forwards in flight
	// (--max-forwards), or no slot freed up within the wait.
	forwardRefused *prometheus.CounterVec

	// wakeHoldSeconds is how long requests released by a wake were held:
	// the wake time as clients see it. Expired and abandoned holds are not
	// observed, so the quantiles are not skewed toward the budget.
	// Labels: model.
	wakeHoldSeconds *prometheus.HistogramVec

	// wakeLimitRefused counts requests refused with 429 wake_limit_exceeded,
	// by the limit that refused them: owner (the key owner's own limit) or
	// total (all owners at this location). No tenant label: the audit log
	// records the tenant of each refused request.
	// Labels: scope.
	wakeLimitRefused *prometheus.CounterVec

	// wakesStarted counts the wakes from zero a request of this router
	// started while wake limits are on (requests joining a wake in progress
	// are not counted). Labels: model, pool.
	wakesStarted *prometheus.CounterVec

	// admissionOccupancyTokens is the current weighted in-flight token sum (Σw)
	// for a model — the numerator of the occupancy-vs-budget utilization.
	admissionOccupancyTokens *prometheus.GaugeVec

	// admissionBudgetTokens is the effective occupancy admit budget (admit_fraction
	// × admit_budget_tokens) for a model — the denominator of the utilization.
	admissionBudgetTokens *prometheus.GaugeVec

	// admissionInflightRequests is the current in-flight request count for a model,
	// against the max_inflight backstop. Label: model.
	admissionInflightRequests *prometheus.GaugeVec

	// admissionMaxInflight is the configured max_inflight backstop for a model —
	// the denominator for the concurrency-utilization panel. 0 = no backstop.
	admissionMaxInflight *prometheus.GaugeVec

	// --- Policy routing metrics ---

	// policyPrimaryRouted counts requests served by the primary routing_policy step.
	// Label: model.
	policyPrimaryRouted *prometheus.CounterVec

	// policyFallbackRouted counts requests served by any fallback chain step.
	// Label: model.
	policyFallbackRouted *prometheus.CounterVec

	// policyExhausted counts requests where all policy steps were exhausted
	// and the client received a 503. Label: model.
	policyExhausted *prometheus.CounterVec

	// --- Per-model wait queue metrics ---

	// queueDepth is the instantaneous number of requests waiting for a
	// concurrency slot per model. Label: model.
	queueDepth *prometheus.GaugeVec

	// admissionQueueDepth is the number of requests waiting for room in the
	// occupancy budget (B2) per model. Label: model.
	admissionQueueDepth *prometheus.GaugeVec

	// queueWaitSeconds is the time each request spends in the per-model wait
	// queue before a slot becomes available and it is dispatched.
	// Label: model.
	queueWaitSeconds *prometheus.HistogramVec

	// apiKeyPushRejected counts admin key pushes refused for an invalid entry.
	apiKeyPushRejected *prometheus.CounterVec
	// prefixRoutingTotal counts prefix-aware selections per model and outcome.
	prefixRoutingTotal *prometheus.CounterVec

	// prefixPrefillRate and prefixDecodeStep are the prefill speed and decode
	// step the prefix-aware cost learned per model, engine and GPU.
	prefixPrefillRate *prometheus.GaugeVec
	prefixDecodeStep  *prometheus.GaugeVec
	// prefixIndexEntries is the size of the prefix memory, per kind.
	prefixIndexEntries *prometheus.GaugeVec
	// prefixChecksTotal counts cache-hit predictions checked against the
	// engines' reports, per model and result.
	prefixChecksTotal *prometheus.CounterVec

	// policyReloadTotal counts policy reload attempts.
	// Labels: trigger (api|sighup), result (success|error).
	policyReloadTotal *prometheus.CounterVec

	// semanticDecisions counts semantic alias decisions.
	// Labels: alias, route, source (pinned|affinity|scored|default|fallback|count, empty
	// on failure), outcome (ok|invalid|forbidden|too_long|unsupported|unavailable).
	// All label values come from operator config or fixed sets, so cardinality
	// is bounded by the alias YAML.
	semanticDecisions *prometheus.CounterVec
	// semanticDecisionSeconds is the time an alias adds to a request (parse,
	// resolve, body rewrite). Label: alias.
	semanticDecisionSeconds *prometheus.HistogramVec
	// imageTokenEstimateRatio is, per answered request with images, the
	// backend's image tokens divided by the router's estimate, by model.
	imageTokenEstimateRatio *prometheus.HistogramVec

	// --- HTTP server RED metrics (Layer 1) ---

	// httpRequestDuration is the per-endpoint request duration histogram.
	// Labels: method, route, status_code.
	httpRequestDuration *prometheus.HistogramVec

	// httpActiveRequests is the number of in-flight HTTP requests.
	// Labels: method, route.
	httpActiveRequests *prometheus.GaugeVec

	// --- HTTP client metrics (Layer 1, provider fallback) ---

	// httpClientDuration is the per-provider outbound call duration histogram.
	// Labels: provider, status_code.
	httpClientDuration *prometheus.HistogramVec

	// agentSRTT is the RFC 6298 smoothed RTT (ms) per agent.
	agentSRTT *prometheus.GaugeVec

	// agentRTTVAR is the RFC 6298 RTT variance (ms) per agent.
	agentRTTVAR *prometheus.GaugeVec

	// --- Hardware metrics (HAI-65) ---
	// GPU labels: peer_id, region, model, engine, gpu_index
	// CPU/memory labels: peer_id, region, model, engine

	// gpuUtil is GPU compute utilization percent per device.
	gpuUtil *prometheus.GaugeVec

	// gpuVRAMUsed is VRAM currently in use per device (bytes).
	gpuVRAMUsed *prometheus.GaugeVec

	// gpuVRAMFree is VRAM available per device (bytes).
	gpuVRAMFree *prometheus.GaugeVec

	// gpuVRAMTotal is total VRAM capacity per device (bytes).
	gpuVRAMTotal *prometheus.GaugeVec

	// gpuTemp is GPU die temperature in Celsius per device.
	gpuTemp *prometheus.GaugeVec

	// gpuPower is GPU power draw in watts per device.
	gpuPower *prometheus.GaugeVec

	// cpuUsage is node-level CPU utilization percent.
	cpuUsage *prometheus.GaugeVec

	// memUsedPct is system memory used as a percentage.
	memUsedPct *prometheus.GaugeVec

	// memAvailable is system memory available in bytes.
	memAvailable *prometheus.GaugeVec

	// memTotal is total system memory in bytes.
	memTotal *prometheus.GaugeVec

	// --- Engine punctual metrics (HAI-60) ---
	// Labels: peer_id, model, engine
	// All pointer-typed in BackendMetrics; nil fields leave the gauge unchanged.

	// engineKVCache is the fraction of GPU KV-cache in use (0.0–1.0).
	// Source: vllm:kv_cache_usage_perc (vLLM) / sglang:token_usage (SGLang).
	engineKVCache *prometheus.GaugeVec

	// engineRunning is the number of requests currently being processed.
	// Source: vllm:num_requests_running (vLLM) / sglang:num_running_reqs (SGLang).
	engineRunning *prometheus.GaugeVec

	// engineWaiting is the number of requests queued in the engine scheduler.
	// Source: vllm:num_requests_waiting (vLLM) / sglang:num_queue_reqs (SGLang).
	engineWaiting *prometheus.GaugeVec

	// enginePreemptions is the cumulative count of requests preempted by the engine.
	// Source: vllm:num_preemptions_total (vLLM only — SGLang has no preemption).
	enginePreemptions *prometheus.GaugeVec

	// engineAvgTTFT is the running average time-to-first-token in seconds.
	// Source: vllm:time_to_first_token_seconds (vLLM) / sglang:time_to_first_token_seconds (SGLang) histogram sum/count.
	engineAvgTTFT *prometheus.GaugeVec

	// engineP90TTFT is the 90th-percentile TTFT. Kept as a scalar gauge
	// alongside the hivenet_agent_engine_ttft_seconds histogram because the
	// Inference Engine dashboard's per-peer status-history panels read it
	// directly (one value per peer, no aggregation needed). For fleet-wide
	// percentiles use histogram_quantile() on the histogram instead.
	engineP90TTFT *prometheus.GaugeVec

	// engineAvgITL is the running average inter-token latency in seconds.
	// Source: vllm:inter_token_latency_seconds (vLLM only — SGLang does not expose an ITL histogram).
	engineAvgITL *prometheus.GaugeVec

	// engineP90ITL is the 90th-percentile ITL. See engineP90TTFT for why
	// this scalar is kept alongside the ITL histogram.
	engineP90ITL *prometheus.GaugeVec

	// engineHistograms re-exports the raw TTFT / ITL / prompt-tokens /
	// generation-tokens histograms from the engine with the router's label
	// set. Implemented as a custom prometheus.Collector because the agent
	// ships pre-aggregated bucket counts, not individual observations.
	engineHistograms *engineHistogramCollector

	// engineFinishReason counts requests completed on the engine, partitioned
	// by their vLLM finished_reason (stop, length, abort, etc.). Incremented
	// per scrape from cumulative-count deltas tracked in engineFinishState.
	engineFinishReason *prometheus.CounterVec

	// engineFinishState tracks last-seen cumulative finish-reason counts per
	// peer so increments can be computed across scrapes and fed to
	// engineFinishReason. Pod restarts are handled as counter resets.
	engineFinishState *engineFinishReasonTracker

	// enginePredictedTPS is the token generation throughput in tokens/sec.
	// Source: llamacpp:predicted_tokens_seconds (llama.cpp only).
	enginePredictedTPS *prometheus.GaugeVec

	// enginePromptTPS is the prompt ingestion throughput in tokens/sec.
	// Source: llamacpp:prompt_tokens_seconds (llama.cpp only).
	enginePromptTPS *prometheus.GaugeVec
}

// NewRouterMetrics creates and registers all routing-table Prometheus collectors.
// Each call returns an independent instance backed by its own private registry,
// so multiple instances can coexist in the same process without panicking.
func NewRouterMetrics() *RouterMetrics {
	m := &RouterMetrics{
		registry: prometheus.NewRegistry(),
		agentInfo: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_routing_agent_info",
				Help: "Constant 1 for each agent currently registered in the routing table.",
			},
			agentLabels,
		),
		agentHealthy: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_routing_agent_healthy",
				Help: "1 if the agent is healthy, 0 if the health monitor has marked it unhealthy.",
			},
			agentLabels,
		),
		agentLastSeen: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_routing_agent_last_seen_timestamp",
				Help: "Unix timestamp of the last heartbeat received from the agent.",
			},
			agentLabels,
		),
		requestsRouted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_routing_requests_routed_total",
				Help: "Total number of inference requests successfully forwarded to an agent.",
			},
			[]string{"region", "engine", "model", "tenant_id"},
		),
		requestsFailed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_routing_requests_failed_total",
				Help: "Total number of inference requests that could not be forwarded.",
			},
			[]string{"region", "engine", "model", "tenant_id"},
		),
		// Per-tenant billing metrics
		tenantInputTokens: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_input_tokens_total",
				Help: "Lifetime prompt tokens per tenant, API key, and deployment.",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		tenantOutputTokens: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_output_tokens_total",
				Help: "Lifetime completion tokens per tenant, API key, and deployment.",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		tenantCachedInputTokens: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_cached_input_tokens_total",
				Help: "Lifetime prompt tokens the engine reported serving from its prefix cache, per tenant, API key, and deployment (a subset of hivenet_tenant_input_tokens_total).",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		cachedInputClamped: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_cached_input_clamped_total",
				Help: "Responses whose engine-reported cached prompt tokens were out of range (above the prompt tokens, or negative) and were bounded to the prompt.",
			},
			[]string{"model"},
		),
		tenantRequestSuccess: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_requests_success_total",
				Help: "Successfully served requests per tenant, API key, and deployment.",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		tenantRequestFailed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_requests_failed_total",
				Help: "Failed or rejected requests per tenant, API key, and deployment.",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		tenantRateLimited: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_rate_limited_total",
				Help: "Requests rejected due to RPM quota per tenant and API key.",
			},
			[]string{"tenant_id", "key_id"},
		),
		cacheIsolationEnabled: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "hivenet_cache_isolation_enabled",
			Help: "1 when the router isolates tenants' prefix caches on the engines that support it (cache salt on), else 0.",
		}),
		agentAuthRefused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hivenet_agent_auth_refused_total",
			Help: "Agents refused with signed agent tokens, by reason: malformed, signature, expired, audience, claims, claim_mismatch (declared model, reservation or country differs from the token), replica_mismatch (registered replica differs from the token), duplicate_replica (another connected agent has the replica), revoked (session ended by a removed public key).",
		}, []string{"reason"}),
		cacheSaltSecretMismatch: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "hivenet_cache_salt_secret_mismatch",
			Help: "Live routers of the site whose cache-salt setting differs from this router's: another secret, or the salt off where this one has it on (and the reverse); compared through the shared store.",
		}),
		tenantQuotaRPMLimit: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_quota_rpm_limit",
				Help: "Configured RPM limit per tenant (0 = unlimited).",
			},
			[]string{"tenant_id"},
		),
		tenantQuotaTPDLimit: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_quota_tpd_limit",
				Help: "Configured tokens-per-day limit per tenant (0 = unlimited). Flat-shape keys only — per-model keys are reported via hivenet_tenant_per_model_quota_tpd_limit.",
			},
			[]string{"tenant_id"},
		),
		tenantPerModelQuotaRPMLimit: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_per_model_quota_rpm_limit",
				Help: "Effective per-minute RPM ceiling for a (tenant, model) pair on a per-model quota key. For per-replica quotas this is per_replica × live_healthy_replicas, refreshed on admission. 0 = unlimited.",
			},
			[]string{"tenant_id", "model"},
		),
		tenantPerModelQuotaTPDLimit: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_per_model_quota_tpd_limit",
				Help: "Configured tokens-per-day budget for a (tenant, model) pair on a per-model quota key (0 = unlimited).",
			},
			[]string{"tenant_id", "model"},
		),
		tenantTokensUsedToday: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_tokens_used_today",
				Help: "Tokens the tenant's keys were charged today (UTC calendar day) on chat and messages, with or without a daily budget; with shared counters, the site total (aggregate with max, not sum). Resets at midnight UTC.",
			},
			[]string{"tenant_id"},
		),
		tenantTokenLimited: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_tenant_token_limited_total",
				Help: "Requests rejected due to daily token budget per tenant, API key, and deployment, by phase (input|output).",
			},
			[]string{"tenant_id", "key_id", "deployment_id", "phase"},
		),
		quotaBackendErrors: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "hivenet_quota_backend_errors_total",
				Help: "Redis quota backend call failures (fail-open events).",
			},
		),
		admissionRejections: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_admission_rejections_total",
				Help: "Requests rejected by an admission gate, by gate/reason (b1, b2, b3, b4_occupancy, b4_itpm, b4_otpm, b4_rpm) and model.",
			},
			[]string{"reason", "model"},
		),
		routingStrategies: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_routing_strategy_requests_total",
				Help: "Requests routed with a strategy chosen by their API key, by strategy and source (key = the key's default, header = X-Hivenet-Routing-Strategy).",
			},
			[]string{"strategy", "source"},
		),
		redirects: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_redirects_total",
				Help: "307 redirects to a sibling site, by model, target site, hop count (2 = the sibling map was stale) and reason (miss = no healthy agent here serves the model, overload = it is served here but full).",
			},
			[]string{"model", "site", "hop", "reason"},
		),
		overloadSpillSkipped: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_overload_spill_skipped_total",
				Help: "Requests for a model full on this router that the overload spill did not redirect, by model and reason (hints_expired, no_candidate, all_full).",
			},
			[]string{"model", "reason"},
		),
		redirectRejections: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_redirect_rejections_total",
				Help: "Refused redirect tokens, by reason (malformed, signature, expired, clock, site, path, scope, replay, key, body).",
			},
			[]string{"reason"},
		),
		forwardRefused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hivenet_forward_refused_total",
			Help: "Requests refused at the forward slots, by reason: ceiling (503 no_capacity: the router was at its ceiling of forwards in flight, --max-forwards) or no_slot (429 concurrency_limit_exceeded: a request above its pool's share found no free slot within the wait). A ceiling count that grows means this router needs more memory and a higher ceiling, or the site needs more routers.",
		}, []string{"reason"}),
		wakeHolds: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_wake_holds_total",
				Help: "Requests held while a model scaled to zero wakes, by pool (\"\" for the shared one, the reservation for a reserved one) and outcome (woken, expired, full, gone).",
			},
			[]string{"model", "pool", "outcome"},
		),
		wakeHoldSeconds: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_wake_hold_seconds",
				Help:    "How long requests released by a model waking were held, in seconds, by pool.",
				Buckets: []float64{1, 5, 10, 30, 60, 120, 180, 240, 300, 450, 600, 900},
			},
			[]string{"model", "pool"},
		),
		wakeLimitRefused: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_wake_limit_refused_total",
				Help: "Requests for a model at zero refused with 429 wake_limit_exceeded, by the limit that refused them (owner, total).",
			},
			[]string{"scope"},
		),
		wakesStarted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_wakes_started_total",
				Help: "Wakes from zero started by a request of this router while wake limits are on, by model and pool (\"\" for the shared one).",
			},
			[]string{"model", "pool"},
		),
		admissionOccupancyTokens: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_admission_occupancy_tokens",
				Help: "Current weighted in-flight token sum (Σw) per model and pool — the occupancy-budget numerator.",
			},
			[]string{"model", "pool"},
		),
		admissionBudgetTokens: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_admission_budget_tokens",
				Help: "Effective occupancy admit budget (admit_fraction × admit_budget_tokens) per model and pool — the occupancy-budget denominator.",
			},
			[]string{"model", "pool"},
		),
		admissionInflightRequests: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_admission_inflight_requests",
				Help: "Current in-flight request count per model and pool, against the max_inflight backstop.",
			},
			[]string{"model", "pool"},
		),
		admissionMaxInflight: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_admission_max_inflight",
				Help: "Configured max_inflight backstop per model and pool — the concurrency-utilization denominator. 0 = no backstop.",
			},
			[]string{"model", "pool"},
		),
		agentSuccessTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_requests_success_total",
				Help: "Lifetime successful requests (HTTP 200) per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentFailedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_requests_failed_total",
				Help: "Lifetime failed requests per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentSuccessRate: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_success_rate",
				Help: "Derived success rate (0–1.0) per agent; recomputed on every write.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentCapacityUtil: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_capacity_utilization",
				Help: "Real-time ActiveRequests/Capacity ratio per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentInputTokens: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_input_tokens_total",
				Help: "Lifetime prompt tokens consumed per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentOutputTokens: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_output_tokens_total",
				Help: "Lifetime completion tokens produced per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentRejectedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_rejected_requests_total",
				Help: "Times TryAcquireSlot returned false (agent at full capacity) per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentDisconnections: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_disconnections_total",
				Help: "Lifetime disconnection count per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentConnectionResets: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_connection_resets_total",
				Help: "Stale-connection evictions performed by the dispatcher on a connection-level forward failure.",
			},
			[]string{"model", "reason"},
		),
		streamTruncatedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_stream_truncated_total",
				Help: "Streamed responses that ended before the backend's terminal marker (finish_reason / [DONE]), leaving the client a partial response.",
			},
			[]string{"model", "reason"},
		),
		agentSRTT: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_srtt_ms",
				Help: "RFC 6298 smoothed RTT in milliseconds per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentRTTVAR: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_rttvar_ms",
				Help: "RFC 6298 RTT variance in milliseconds per agent.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),

		// Hardware metrics — HAI-65
		gpuUtil: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_utilization_percent",
				Help: "GPU compute utilization percent per device.",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		gpuVRAMUsed: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_vram_used_bytes",
				Help: "VRAM currently in use per device (bytes).",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		gpuVRAMFree: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_vram_free_bytes",
				Help: "VRAM available per device (bytes).",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		gpuVRAMTotal: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_vram_total_bytes",
				Help: "Total VRAM capacity per device (bytes).",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		gpuTemp: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_temperature_celsius",
				Help: "GPU die temperature in Celsius per device.",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		gpuPower: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_gpu_power_watts",
				Help: "GPU power draw in watts per device.",
			},
			[]string{"peer_id", "region", "model", "engine", "gpu_index", "gpu_id", "organization", "machine"},
		),
		cpuUsage: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_cpu_usage_percent",
				Help: "Node-level CPU utilization percent.",
			},
			[]string{"peer_id", "region", "model", "engine", "organization", "machine"},
		),
		memUsedPct: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_memory_used_percent",
				Help: "System memory used as a percentage.",
			},
			[]string{"peer_id", "region", "model", "engine", "organization", "machine"},
		),
		memAvailable: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_memory_available_bytes",
				Help: "System memory available in bytes.",
			},
			[]string{"peer_id", "region", "model", "engine", "organization", "machine"},
		),
		memTotal: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_memory_total_bytes",
				Help: "Total system memory in bytes.",
			},
			[]string{"peer_id", "region", "model", "engine", "organization", "machine"},
		),

		// Engine punctual metrics — HAI-60
		engineKVCache: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_kv_cache_utilization",
				Help: "Fraction of pre-allocated GPU KV-cache in use (0.0–1.0). Near 1.0 signals imminent preemptions.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineRunning: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_running_requests",
				Help: "Number of requests currently being processed by the inference engine.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineWaiting: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_waiting_requests",
				Help: "Number of requests queued in the engine scheduler. Non-zero means the scheduler is saturated.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		enginePreemptions: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_preemptions_total",
				Help: "Cumulative count of requests preempted by the engine. Use rate() in Prometheus to detect KV-cache thrashing.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineAvgTTFT: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_avg_ttft_seconds",
				Help: "Running average time-to-first-token in seconds (histogram sum/count). Absent when no requests have completed.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineP90TTFT: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_p90_ttft_seconds",
				Help: "P90 time-to-first-token in seconds (histogram quantile). Absent when no requests have completed.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineAvgITL: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_avg_itl_seconds",
				Help: "Running average inter-token latency in seconds (histogram sum/count). Absent when no tokens have been generated.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineP90ITL: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_p90_itl_seconds",
				Help: "P90 inter-token latency in seconds (histogram quantile). Absent when no tokens have been generated.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		engineHistograms: newEngineHistogramCollector(),
		engineFinishReason: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_engine_request_success_total",
				Help: "Requests completed on the inference engine, partitioned by vLLM finished_reason (stop|length|abort|...). Incremented from cumulative-count deltas observed across scrapes; pod restarts are handled as counter resets.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine", "finished_reason"},
		),
		engineFinishState: newEngineFinishReasonTracker(),
		enginePredictedTPS: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_predicted_tps",
				Help: "Token generation throughput in tokens/sec (last-second average). Source: llamacpp:predicted_tokens_seconds.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		enginePromptTPS: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_agent_engine_prompt_tps",
				Help: "Prompt ingestion throughput in tokens/sec (last-second average). Source: llamacpp:prompt_tokens_seconds.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		agentFailureTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_agent_failure_total",
				Help: "Total number of times an agent was marked unhealthy due to missed heartbeats (network/process death).",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		modelBackendFailureTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_model_backend_failure_total",
				Help: "Total number of times an agent reported its inference backend as unhealthy via heartbeat health check.",
			},
			[]string{"peer_id", "model", "engine", "organization", "machine"},
		),
		// HTTP server RED metrics — Layer 1
		httpRequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "http_server_request_duration_seconds",
				Help:    "HTTP request duration in seconds per endpoint (method, route, status_code).",
				Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
			},
			[]string{"method", "route", "status_code"},
		),
		httpActiveRequests: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "http_server_active_requests",
				Help: "Number of in-flight HTTP requests (method, route).",
			},
			[]string{"method", "route"},
		),
		httpClientDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "http_client_request_duration_seconds",
				Help:    "Outbound HTTP request duration in seconds for provider fallback calls.",
				Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
			},
			[]string{"provider", "status_code"},
		),
		policyPrimaryRouted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_policy_primary_routed_total",
				Help: "Total requests served by the primary routing_policy step.",
			},
			[]string{"model"},
		),
		policyFallbackRouted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_policy_fallback_routed_total",
				Help: "Total requests served by a fallback chain step (primary step was skipped or exhausted).",
			},
			[]string{"model"},
		),
		policyExhausted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_policy_exhausted_total",
				Help: "Total requests where all policy steps were exhausted and the client received a 503.",
			},
			[]string{"model"},
		),
		queueDepth: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_queue_depth",
				Help: "Current number of requests waiting for a concurrency slot per model and pool (pool=\"\" is the shared replicas, else the reservation of dedicated ones).",
			},
			[]string{"model", "pool"},
		),
		admissionQueueDepth: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_admission_queue_depth",
				Help: "Current number of requests waiting for room in the occupancy budget per model and pool (pool=\"\" is the shared replicas).",
			},
			[]string{"model", "pool"},
		),
		prefixPrefillRate: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_prefix_prefill_rate_tokens_per_second",
				Help: "Prefill speed the prefix-aware cost learned from the engines, pooled over the replicas of a model, engine and GPU (0 = not learned yet).",
			},
			[]string{"model", "engine", "gpu"},
		),
		prefixDecodeStep: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_prefix_decode_step_seconds",
				Help: "Decode step the prefix-aware cost learned from the engines, pooled over the replicas of a model, engine and GPU (0 = not learned yet).",
			},
			[]string{"model", "engine", "gpu"},
		),
		prefixRoutingTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_prefix_routing_total",
				Help: "Prefix-aware routing selections per model and outcome: hit (the chosen agent holds blocks of the prompt), pending (the same new text was just sent there), miss, busy (every candidate busy: least-loaded), no_anchor (no prompt text: least-loaded).",
			},
			[]string{"model", "outcome"},
		),
		prefixIndexEntries: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_prefix_index_entries",
				Help: "Entries in the router's prefix memory, per kind: memo (text prefixes), memo_ends (memo entries indexed by their last block; follows memo), blocks (cached blocks on the board), pending (notes for text in flight).",
			},
			[]string{"kind"},
		),
		prefixChecksTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_prefix_checks_total",
				Help: "Prefix-aware checks of the blocks an agent's engine confirmed holding against the cached tokens it reported, per model: held (half or more came true), missed, or evicted (evicted before the request reached the engine: not judged).",
			},
			[]string{"model", "result"},
		),
		queueWaitSeconds: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_queue_wait_seconds",
				Help:    "Time requests spend waiting in the per-pool capacity queue before being dispatched. pool=\"\" is the shared replicas; another value is the reservation of dedicated replicas.",
				Buckets: prometheus.ExponentialBuckets(0.01, 2, 13), // 10ms to ~40s (0.01 × 2^12 = 40.96s)
			},
			[]string{"model", "pool"},
		),
		tenantRequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_tenant_request_duration_seconds",
				Help:    "End-to-end request duration in seconds per tenant, API key, deployment, and model (handler entry to response written).",
				Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
			},
			[]string{"tenant_id", "key_id", "deployment_id", "model"},
		),
		requestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_request_duration_seconds",
				Help:    "End-to-end request duration from handler entry to response, labeled by tenant, agent, model, and status.",
				Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
			},
			[]string{"tenant_id", "peer_id", "model", "status_code"},
		),
		tenantLastRequestTimestamp: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "hivenet_tenant_last_request_timestamp",
				Help: "Unix timestamp (seconds) of the most recent request per tenant, API key, and deployment. Use max() to get last-used time per key.",
			},
			[]string{"tenant_id", "key_id", "deployment_id"},
		),
		apiKeyPushRejected: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_api_key_push_rejected_total",
				Help: "Admin API key pushes refused with 400 because an entry is invalid, by endpoint (upsert|replace). Nothing in a refused push is applied: a refused replace also leaves the keys it would have revoked in force.",
			},
			[]string{"endpoint"},
		),
		policyReloadTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_policy_reload_total",
				Help: "Total number of routing policy reload attempts, partitioned by trigger (api|sighup) and result (success|error).",
			},
			[]string{"trigger", "result"},
		),
		semanticDecisions: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "hivenet_semantic_decisions_total",
				Help: "Semantic alias decisions by alias, chosen route, decision source and outcome (ok|invalid|forbidden|too_long|unsupported|unavailable).",
			},
			[]string{"alias", "route", "source", "outcome"},
		),
		semanticDecisionSeconds: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_semantic_decision_seconds",
				Help:    "Time a semantic alias adds to a request (parse, resolve, body rewrite), by alias.",
				Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.3},
			},
			[]string{"alias"},
		),
		imageTokenEstimateRatio: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "hivenet_image_token_estimate_ratio",
				Help:    "Per answered request with images: the image tokens the backend counted divided by the router's estimate before sending, by model. 1 is exact; above 1 the estimate was low.",
				Buckets: []float64{0.25, 0.5, 0.67, 0.8, 0.9, 1.1, 1.25, 1.5, 2, 4},
			},
			[]string{"model"},
		),
	}

	m.registry.MustRegister(
		m.agentInfo,
		m.agentHealthy,
		m.agentLastSeen,
		m.requestsRouted,
		m.requestsFailed,
		// Tenant billing metrics
		m.tenantInputTokens,
		m.tenantOutputTokens,
		m.tenantCachedInputTokens,
		m.cachedInputClamped,
		m.tenantRequestSuccess,
		m.tenantRequestFailed,
		m.tenantRateLimited,
		m.cacheIsolationEnabled,
		m.cacheSaltSecretMismatch,
		m.agentAuthRefused,
		m.tenantQuotaRPMLimit,
		m.tenantQuotaTPDLimit,
		m.tenantPerModelQuotaRPMLimit,
		m.tenantPerModelQuotaTPDLimit,
		m.tenantTokensUsedToday,
		m.tenantTokenLimited,
		m.tenantRequestDuration,
		m.requestDuration,
		m.tenantLastRequestTimestamp,
		m.quotaBackendErrors,
		m.admissionRejections,
		m.redirects,
		m.overloadSpillSkipped,
		m.routingStrategies,
		m.redirectRejections,
		m.wakeHolds,
		m.forwardRefused,
		m.wakeHoldSeconds,
		m.wakeLimitRefused,
		m.wakesStarted,
		m.admissionOccupancyTokens,
		m.admissionBudgetTokens,
		m.admissionInflightRequests,
		m.admissionMaxInflight,
		m.agentSuccessTotal,
		m.agentFailedTotal,
		m.agentSuccessRate,
		m.agentCapacityUtil,
		m.agentInputTokens,
		m.agentOutputTokens,
		m.agentRejectedTotal,
		m.agentDisconnections,
		m.agentConnectionResets,
		m.streamTruncatedTotal,
		m.agentSRTT,
		m.agentRTTVAR,
		// Hardware metrics
		m.gpuUtil,
		m.gpuVRAMUsed,
		m.gpuVRAMFree,
		m.gpuVRAMTotal,
		m.gpuTemp,
		m.gpuPower,
		m.cpuUsage,
		m.memUsedPct,
		m.memAvailable,
		m.memTotal,
		// Engine punctual metrics
		m.engineKVCache,
		m.engineRunning,
		m.engineWaiting,
		m.enginePreemptions,
		m.engineAvgTTFT,
		m.engineP90TTFT,
		m.engineAvgITL,
		m.engineP90ITL,
		m.engineHistograms,
		m.engineFinishReason,
		m.enginePredictedTPS,
		m.enginePromptTPS,
		// Failure counters
		m.agentFailureTotal,
		m.modelBackendFailureTotal,
		// HTTP server RED metrics
		m.httpRequestDuration,
		m.httpActiveRequests,
		m.httpClientDuration,
		// Policy routing counters
		m.policyPrimaryRouted,
		m.policyFallbackRouted,
		m.policyExhausted,
		// Wait queue metrics
		m.queueDepth,
		m.admissionQueueDepth,
		m.queueWaitSeconds,
		m.prefixRoutingTotal,
		m.prefixPrefillRate,
		m.prefixDecodeStep,
		m.prefixIndexEntries,
		m.prefixChecksTotal,
		// Policy management
		m.policyReloadTotal,
		m.apiKeyPushRejected,
		// Semantic alias routing
		m.semanticDecisions,
		m.semanticDecisionSeconds,
		m.imageTokenEstimateRatio,
	)

	// Go runtime metrics: goroutine count, memory, GC, scheduler latency.
	m.registry.MustRegister(collectors.NewGoCollector(
		collectors.WithGoCollectorRuntimeMetrics(
			collectors.MetricsGC, collectors.MetricsMemory, collectors.MetricsScheduler,
		),
	))
	// Process metrics: open FDs, resident memory, CPU seconds.
	m.registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	return m
}

// AgentRegistered sets the info and healthy gauges to 1 and records the
// current time as last-seen for a newly registered agent.
//
// Counter initialisation: Bootstrap() is called before AgentRegistered() in
// handleAgentRegister. On first registration Bootstrap seeds all CounterVec
// series with the historical baselines loaded from diskDB (so Grafana shows
// lifetime totals immediately). On reconnect within the same router run,
// Bootstrap skips seeding (Prometheus already holds the accumulated values).
// The Add(0) calls below are a safety net that creates the label set in
// Prometheus even when Bootstrap produced zero baselines (brand-new agent).
// Add(0) is a no-op on an already-seeded counter, so order is not sensitive.
//
// Gauge metrics (successRate, SRTT, RTTVAR) are intentionally NOT reset to 0
// here — Bootstrap already pushed the diskDB-restored values via
// AgentUniversalUpdated(). Calling Set(0) would wipe them.
//
// Called from handleAgentRegister.
func (m *RouterMetrics) AgentRegistered(peerID, region, engine, model, capacity, organization, machine string) {
	labels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"engine":       engine,
		"model":        model,
		"capacity":     capacity,
		"organization": organization,
		"machine":      machine,
	}
	m.agentInfo.With(labels).Set(1)
	m.agentHealthy.With(labels).Set(1)
	m.agentLastSeen.With(labels).Set(float64(time.Now().UnixMilli()))

	uLabels := prometheus.Labels{"peer_id": peerID, "model": model, "engine": engine, "organization": organization, "machine": machine}
	m.agentSuccessTotal.With(uLabels).Add(0)
	m.agentFailedTotal.With(uLabels).Add(0)
	m.agentInputTokens.With(uLabels).Add(0)
	m.agentOutputTokens.With(uLabels).Add(0)
	m.agentRejectedTotal.With(uLabels).Add(0)
	m.agentDisconnections.With(uLabels).Add(0)
	m.agentFailureTotal.With(uLabels).Add(0)
	m.modelBackendFailureTotal.With(uLabels).Add(0)
}

// AgentUnregistered deletes all Prometheus time series for a fully removed agent.
// This ensures that agents with a new peer ID (e.g. after docker compose down -v)
// do not leave zombie rows in Grafana tables. Historical counters are preserved in
// diskDB and will be reloaded if the agent reconnects with the same peer ID.
func (m *RouterMetrics) AgentUnregistered(peerID, region, engine, model, capacity, organization, machine string) {
	labels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"engine":       engine,
		"model":        model,
		"capacity":     capacity,
		"organization": organization,
		"machine":      machine,
	}
	m.agentInfo.Delete(labels)
	m.agentHealthy.Delete(labels)
	m.agentLastSeen.Delete(labels)

	uLabels := prometheus.Labels{"peer_id": peerID, "model": model, "engine": engine, "organization": organization, "machine": machine}
	m.agentSuccessTotal.Delete(uLabels)
	m.agentFailedTotal.Delete(uLabels)
	m.agentSuccessRate.Delete(uLabels)
	m.agentCapacityUtil.Delete(uLabels)
	m.agentInputTokens.Delete(uLabels)
	m.agentOutputTokens.Delete(uLabels)
	m.agentRejectedTotal.Delete(uLabels)
	m.agentDisconnections.Delete(uLabels)
	m.agentSRTT.Delete(uLabels)
	m.agentRTTVAR.Delete(uLabels)
	m.agentFailureTotal.Delete(uLabels)
	m.modelBackendFailureTotal.Delete(uLabels)
}

// SeedAgentFailureCounters seeds the agent and backend failure counters from diskDB history
// on the first registration of a peer after a router restart. This restores lifetime failure
// counts in Prometheus immediately, before any new failures occur.
func (m *RouterMetrics) SeedAgentFailureCounters(peerID, model, engine, organization, machine string, agentFailures, backendFailures int64) {
	labels := prometheus.Labels{"peer_id": peerID, "model": model, "engine": engine, "organization": organization, "machine": machine}
	if agentFailures > 0 {
		m.agentFailureTotal.With(labels).Add(float64(agentFailures))
	}
	if backendFailures > 0 {
		m.modelBackendFailureTotal.With(labels).Add(float64(backendFailures))
	}
}

// AgentHealthUpdated sets the healthy gauge to 1 or 0 and, when healthy,
// updates the last-seen timestamp. Called from handleAgentHeartbeat
// (healthy=true) and healthMonitor (healthy=false).
func (m *RouterMetrics) AgentHealthUpdated(peerID, region, engine, model, capacity, organization, machine string, healthy bool) {
	labels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"engine":       engine,
		"model":        model,
		"capacity":     capacity,
		"organization": organization,
		"machine":      machine,
	}
	val := 0.0
	if healthy {
		val = 1.0
		m.agentLastSeen.With(labels).Set(float64(time.Now().UnixMilli()))
	}
	m.agentHealthy.With(labels).Set(val)
}

// AgentFailure increments the agent failure counter when the health monitor marks
// an agent unhealthy due to a missed heartbeat (network/process death).
func (m *RouterMetrics) AgentFailure(peerID, model, engine, organization, machine string) {
	m.agentFailureTotal.WithLabelValues(peerID, model, engine, organization, machine).Inc()
}

// ModelBackendFailure increments the backend failure counter when an agent
// reports its inference backend as unhealthy via the heartbeat payload.
func (m *RouterMetrics) ModelBackendFailure(peerID, model, engine, organization, machine string) {
	m.modelBackendFailureTotal.WithLabelValues(peerID, model, engine, organization, machine).Inc()
}

// RequestRouted increments the routed counter for the given agent dimensions.
// Called from RequestProcessor after a successful forward.
func (m *RouterMetrics) RequestRouted(region, engine, model, tenantID string) {
	m.requestsRouted.With(prometheus.Labels{
		"region":    region,
		"engine":    engine,
		"model":     model,
		"tenant_id": tenantID,
	}).Inc()
}

// RequestFailed increments the failed counter for the given agent dimensions.
// Called from RequestProcessor when no agent is available or forwarding fails.
func (m *RouterMetrics) RequestFailed(region, engine, model, tenantID string) {
	m.requestsFailed.With(prometheus.Labels{
		"region":    region,
		"engine":    engine,
		"model":     model,
		"tenant_id": tenantID,
	}).Inc()
}

// PrimeTenantCounters materialises the tenant success/failure and token
// counters at 0 so a scrape can anchor increase() on the first non-zero
// sample. Without it, a series that first appears at value N (deployment's
// first request lands before the first scrape) is invisible to increase(),
// which then undercounts by N for the lifetime of that series — trivial for
// success/failed (N=1), painful for tokens (N=prompt/completion length).
func (m *RouterMetrics) PrimeTenantCounters(tenantID, keyID, deploymentID, model string) {
	labels := prometheus.Labels{"tenant_id": tenantID, "key_id": keyID, "deployment_id": deploymentID, "model": model}
	m.tenantRequestSuccess.With(labels).Add(0)
	m.tenantRequestFailed.With(labels).Add(0)
	m.tenantInputTokens.With(labels).Add(0)
	m.tenantOutputTokens.With(labels).Add(0)
	m.tenantCachedInputTokens.With(labels).Add(0)
}

// TenantRequestSucceeded increments the tenant success counter and adds token
// counts. cachedInputTokens is the part of inputTokens the engine reported
// serving from its prefix cache (0 when it reported none); the caller bounds
// it to inputTokens.
func (m *RouterMetrics) TenantRequestSucceeded(tenantID, keyID, deploymentID, model string, inputTokens, outputTokens, cachedInputTokens int) {
	labels := prometheus.Labels{"tenant_id": tenantID, "key_id": keyID, "deployment_id": deploymentID, "model": model}
	m.tenantRequestSuccess.With(labels).Inc()
	if inputTokens > 0 {
		m.tenantInputTokens.With(labels).Add(float64(inputTokens))
	}
	if outputTokens > 0 {
		m.tenantOutputTokens.With(labels).Add(float64(outputTokens))
	}
	if cachedInputTokens > 0 {
		m.tenantCachedInputTokens.With(labels).Add(float64(cachedInputTokens))
	}
}

// CachedInputClamped counts a response whose engine-reported cached prompt
// tokens were out of range and were bounded to the prompt tokens.
func (m *RouterMetrics) CachedInputClamped(model string) {
	m.cachedInputClamped.With(prometheus.Labels{"model": model}).Inc()
}

// TenantRequestFailed increments the tenant failure counter.
func (m *RouterMetrics) TenantRequestFailed(tenantID, keyID, deploymentID, model string) {
	m.tenantRequestFailed.With(prometheus.Labels{
		"tenant_id":     tenantID,
		"key_id":        keyID,
		"deployment_id": deploymentID,
		"model":         model,
	}).Inc()
}

// TenantRateLimited increments the rate-limited counter for a tenant.
func (m *RouterMetrics) TenantRateLimited(tenantID, keyID string) {
	m.tenantRateLimited.With(prometheus.Labels{"tenant_id": tenantID, "key_id": keyID}).Inc()
}

// TenantSetQuotaLimit records the configured RPM limit for a tenant.
// This is a gauge — idempotent to call on every authenticated request.
func (m *RouterMetrics) TenantSetQuotaLimit(tenantID string, rpm int) {
	m.tenantQuotaRPMLimit.With(prometheus.Labels{"tenant_id": tenantID}).Set(float64(rpm))
}

// TenantSetTPDLimit records the configured tokens-per-day limit for a tenant.
// This is a gauge — idempotent to call on every authenticated request.
func (m *RouterMetrics) TenantSetTPDLimit(tenantID string, tpd int) {
	m.tenantQuotaTPDLimit.With(prometheus.Labels{"tenant_id": tenantID}).Set(float64(tpd))
}

// TenantSetPerModelQuotaLimit records the effective per-minute RPM ceiling for
// a (tenant, model) pair on a per-model quota key. The value already includes
// the replica multiplication (per_replica × live_healthy_replicas), so the
// gauge reflects the actual ceiling admission would apply at this moment —
// dashboards can compare it against hivenet_tenant_per_model_request_total to
// derive utilization. Idempotent to call on every request; pure overwrite.
func (m *RouterMetrics) TenantSetPerModelQuotaLimit(tenantID, model string, rpm int) {
	m.tenantPerModelQuotaRPMLimit.With(prometheus.Labels{"tenant_id": tenantID, "model": model}).Set(float64(rpm))
}

// TenantForgetQuotaLimits removes a tenant's quota gauges (flat and per
// model): its keys are gone, or its per-model set is about to be rewritten.
func (m *RouterMetrics) TenantForgetQuotaLimits(tenantID string) {
	l := prometheus.Labels{"tenant_id": tenantID}
	m.tenantQuotaRPMLimit.DeletePartialMatch(l)
	m.tenantQuotaTPDLimit.DeletePartialMatch(l)
	m.tenantPerModelQuotaRPMLimit.DeletePartialMatch(l)
	m.tenantPerModelQuotaTPDLimit.DeletePartialMatch(l)
}

// TenantResetQuotaLimits removes every tenant's quota gauges, before they are
// all published again from a registry that was replaced as a whole.
func (m *RouterMetrics) TenantResetQuotaLimits() {
	m.tenantQuotaRPMLimit.Reset()
	m.tenantQuotaTPDLimit.Reset()
	m.tenantPerModelQuotaRPMLimit.Reset()
	m.tenantPerModelQuotaTPDLimit.Reset()
}

// TenantSetPerModelTPDLimit records the configured tokens-per-day budget for a
// (tenant, model) pair on a per-model quota key. Idempotent on every request.
func (m *RouterMetrics) TenantSetPerModelTPDLimit(tenantID, model string, tpd int) {
	m.tenantPerModelQuotaTPDLimit.With(prometheus.Labels{"tenant_id": tenantID, "model": model}).Set(float64(tpd))
}

// AdmissionRejected counts a request rejected by an admission gate, labelled by
// the gate/reason and model. reason ∈ {b1, b2, b3, b4_occupancy, b4_itpm,
// b4_otpm, b4_rpm}. B3 shed rate is rate(...{reason="b3"}); "429 by reason" sums over all.
func (m *RouterMetrics) AdmissionRejected(reason, model string) {
	m.admissionRejections.With(prometheus.Labels{"reason": reason, "model": model}).Inc()
}

// RoutingStrategy counts a request routed with a strategy its API key chose;
// source is "key" or "header".
func (m *RouterMetrics) RoutingStrategy(strategy, source string) {
	m.routingStrategies.With(prometheus.Labels{"strategy": strategy, "source": source}).Inc()
}

// Redirect counts a 307 to a sibling site; reason is miss or overload.
func (m *RouterMetrics) Redirect(model, site string, hop int, reason string) {
	m.redirects.With(prometheus.Labels{"model": model, "site": site, "hop": strconv.Itoa(hop), "reason": reason}).Inc()
}

// OverloadSpillSkipped counts a request for a full model that the overload
// spill did not redirect, by reason.
func (m *RouterMetrics) OverloadSpillSkipped(model, reason string) {
	m.overloadSpillSkipped.With(prometheus.Labels{"model": model, "reason": reason}).Inc()
}

// RedirectRejected counts a refused redirect token, by reason.
func (m *RouterMetrics) RedirectRejected(reason string) {
	m.redirectRejections.With(prometheus.Labels{"reason": reason}).Inc()
}

// RegisterSiblingMap publishes the sibling map's state for the map writer's
// drift dashboard: hivenet_sibling_map_version and
// hivenet_sibling_map_hints_expired (1 while every hint is ignored). Both are
// read at scrape time. Call once, only when cross-site redirect is enabled.
func (m *RouterMetrics) RegisterSiblingMap(version, hintsExpired func() float64) {
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_sibling_map_version",
			Help: "Version of the sibling map this router holds (0 before the first push).",
		}, version),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_sibling_map_hints_expired",
			Help: "1 when the sibling map's hints are expired or absent and every hint is ignored, else 0.",
		}, hintsExpired),
	)
}

// WakeHoldDone records the end of a hold (see internal/wake) in the model's
// pool ("" for the shared one): the outcome and, for a request released by
// a wake, how long it was held.
func (m *RouterMetrics) WakeHoldDone(model, pool, outcome string, held time.Duration) {
	m.wakeHolds.With(prometheus.Labels{"model": model, "pool": pool, "outcome": outcome}).Inc()
	if outcome == "woken" {
		m.wakeHoldSeconds.With(prometheus.Labels{"model": model, "pool": pool}).Observe(held.Seconds())
	}
}

// ForwardRefused counts a request refused at the forward slots
// (hivenet_forward_refused_total): reason is "ceiling" or "no_slot".
func (m *RouterMetrics) ForwardRefused(reason string) {
	if m == nil {
		return
	}
	m.forwardRefused.WithLabelValues(reason).Inc()
}

// WakeLimitRefused counts a request refused by a wake limit of the given
// scope ("owner" or "total").
func (m *RouterMetrics) WakeLimitRefused(scope string) {
	m.wakeLimitRefused.WithLabelValues(scope).Inc()
}

// WakeStarted counts a wake from zero a request of this router started in
// the model's pool ("" for the shared one).
func (m *RouterMetrics) WakeStarted(model, pool string) {
	m.wakesStarted.WithLabelValues(model, pool).Inc()
}

// RegisterPendingDemand publishes hivenet_pending_demand{model, pool}:
// how many distinct requests are held for each model and pool while it
// wakes. demand is read at every scrape and is keyed by pool key
// (domain.PoolKey); pool is "" for the shared pool and the reservation for
// a reserved one. It must return
// every model that may be held here, with 0 when none is held, so an
// autoscaler's query always finds a series; a pool that is no longer listed
// simply disappears, so no series is left behind. Call once, only when
// holding is enabled.
func (m *RouterMetrics) RegisterPendingDemand(demand func() map[string]int) {
	m.registry.MustRegister(&pendingDemandCollector{demand: demand})
}

var pendingDemandDesc = prometheus.NewDesc(
	"hivenet_pending_demand",
	"Distinct requests held on this router while the model, scaled to zero here, wakes, per pool (pool \"\" for the shared one, the reservation for a reserved one). 0 for every other model that may be held.",
	[]string{"model", "pool"}, nil,
)

type pendingDemandCollector struct {
	demand func() map[string]int
}

func (c *pendingDemandCollector) Describe(ch chan<- *prometheus.Desc) { ch <- pendingDemandDesc }

func (c *pendingDemandCollector) Collect(ch chan<- prometheus.Metric) {
	for key, n := range c.demand() {
		model, pool := domain.SplitPoolKey(key)
		ch <- prometheus.MustNewConstMetric(pendingDemandDesc, prometheus.GaugeValue, float64(n), model, pool)
	}
}

// SetAdmissionOccupancy publishes a model's live occupancy: the weighted
// in-flight token sum (Σw), the in-flight request count, and the effective admit
// budget. Called on every admit/release/grow, so occupancy_tokens / budget_tokens
// tracks real utilization. The budget is always written — including 0 — so a
// model with no token budget (max_inflight-only), or one whose budget was
// disabled on reload, reports the true denominator rather than a stale value.
//
// key is a pool key (domain.PoolKey): the model for its shared replicas, or
// the model and a reservation for dedicated ones (label pool).
func (m *RouterMetrics) SetAdmissionOccupancy(key string, sumW int64, count int, budget int64, maxInflight int) {
	model, pool := domain.SplitPoolKey(key)
	labels := prometheus.Labels{"model": model, "pool": pool}
	m.admissionOccupancyTokens.With(labels).Set(float64(sumW))
	m.admissionInflightRequests.With(labels).Set(float64(count))
	m.admissionBudgetTokens.With(labels).Set(float64(budget))
	m.admissionMaxInflight.With(labels).Set(float64(maxInflight))
}

// RegisterPoolReplicas publishes hivenet_pool_healthy_agents{model, pool}:
// the healthy agents of each pool, read at scrape time. pool="" is a model's
// shared replicas, the ones an autoscaler sizes; another value is the
// reservation of dedicated replicas, whose count is fixed by the reservation.
func (m *RouterMetrics) RegisterPoolReplicas(pools func() map[string]int) {
	m.registry.MustRegister(&poolReplicasCollector{pools: pools})
}

var poolReplicasDesc = prometheus.NewDesc(
	"hivenet_pool_healthy_agents",
	"Healthy agents per model and pool. pool=\"\" is the shared replicas (what an autoscaler sizes); another value is the reservation of dedicated replicas.",
	[]string{"model", "pool"}, nil,
)

type poolReplicasCollector struct {
	pools func() map[string]int // pool key (domain.PoolKey) → healthy agents

	mu   sync.Mutex
	seen map[string]struct{} // every pool key reported so far
}

func (c *poolReplicasCollector) Describe(ch chan<- *prometheus.Desc) { ch <- poolReplicasDesc }

// Collect reports every pool, and 0 for a pool whose agents all left (a
// gauge that disappears reads as "no data", not as an empty pool); every
// model's shared pool is reported, 0 when only reserved agents serve it.
func (c *poolReplicasCollector) Collect(ch chan<- prometheus.Metric) {
	now := c.pools()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.seen == nil {
		c.seen = make(map[string]struct{})
	}
	for key := range now {
		c.seen[key] = struct{}{}
		model, _ := domain.SplitPoolKey(key)
		c.seen[domain.PoolKey(model, domain.SharedPool)] = struct{}{}
	}
	for key := range c.seen {
		model, pool := domain.SplitPoolKey(key)
		ch <- prometheus.MustNewConstMetric(poolReplicasDesc, prometheus.GaugeValue, float64(now[key]), model, pool)
	}
}

// Gather returns the current metric families from this instance's registry. It
// exposes the private registry for tests that assert exported metric values.
func (m *RouterMetrics) Gather() ([]*dto.MetricFamily, error) {
	return m.registry.Gather()
}

// TenantSetTokensUsedToday updates the gauge that tracks how many tokens the
// tenant has consumed so far today. Called after every successful token deduction
// in the rate limiter so the value reflects the current dailyBucket.used counter.
// On UTC midnight rollover the first deduction of the new day resets the gauge
// to the post-reset value automatically (the bucket resets before the callback fires).
func (m *RouterMetrics) TenantSetTokensUsedToday(tenantID string, used int) {
	m.tenantTokensUsedToday.With(prometheus.Labels{"tenant_id": tenantID}).Set(float64(used))
}

// TenantTokenLimited increments the token-limited counter for a tenant.
// phase is "input" (pre-check) or "output" (post-check).
func (m *RouterMetrics) TenantTokenLimited(tenantID, keyID, deploymentID, phase string) {
	m.tenantTokenLimited.With(prometheus.Labels{
		"tenant_id":     tenantID,
		"key_id":        keyID,
		"deployment_id": deploymentID,
		"phase":         phase,
	}).Inc()
}

// TenantObserveRequestDuration records the end-to-end duration of a completed
// request (from handler entry to response written).
func (m *RouterMetrics) TenantObserveRequestDuration(tenantID, keyID, deploymentID, model string, seconds float64) {
	m.tenantRequestDuration.With(prometheus.Labels{
		"tenant_id":     tenantID,
		"key_id":        keyID,
		"deployment_id": deploymentID,
		"model":         model,
	}).Observe(seconds)
}

// ObserveRequestDuration records the end-to-end duration of a completed
// request, labeled by tenant, agent, model, and HTTP status code.
func (m *RouterMetrics) ObserveRequestDuration(tenantID, peerID, model, statusCode string, seconds float64) {
	m.requestDuration.With(prometheus.Labels{
		"tenant_id":   tenantID,
		"peer_id":     peerID,
		"model":       model,
		"status_code": statusCode,
	}).Observe(seconds)
}

// TenantSetLastRequestTimestamp records the current time as the most recent
// request received from the tenant.
func (m *RouterMetrics) TenantSetLastRequestTimestamp(tenantID, keyID, deploymentID string) {
	m.tenantLastRequestTimestamp.With(prometheus.Labels{
		"tenant_id":     tenantID,
		"key_id":        keyID,
		"deployment_id": deploymentID,
	}).Set(float64(time.Now().Unix()))
}

// TenantInitCounters previously pre-seeded zero-value counters for a tenant at
// startup. It is now a no-op: the addition of dynamic key_id and deployment_id
// labels makes it impossible to enumerate all combinations in advance.
// Prometheus creates series lazily on first observation.
func (m *RouterMetrics) TenantInitCounters(_ string) {
	// no-op: dynamic key_id/deployment_id labels prevent pre-seeding at startup
}

// QuotaBackendError increments the quota backend error counter.
// Called on every Redis operation failure (fail-open event).
func (m *RouterMetrics) QuotaBackendError() {
	m.quotaBackendErrors.Inc()
}

// PolicyPrimaryRouted increments the counter for requests served by the primary policy step.
func (m *RouterMetrics) PolicyPrimaryRouted(model string) {
	m.policyPrimaryRouted.With(prometheus.Labels{"model": model}).Inc()
}

// PolicyFallbackRouted increments the counter for requests served by a fallback step.
func (m *RouterMetrics) PolicyFallbackRouted(model string) {
	m.policyFallbackRouted.With(prometheus.Labels{"model": model}).Inc()
}

// PolicyExhausted increments the counter for requests where all steps were exhausted (503).
func (m *RouterMetrics) PolicyExhausted(model string) {
	m.policyExhausted.With(prometheus.Labels{"model": model}).Inc()
}

// AgentConnectionReset records that the dispatcher dropped a dead libp2p connection
// to an agent after a connection-level forward failure, so the next attempt re-dials
// a fresh one. reason is the failure category (currently "forward_failure").
func (m *RouterMetrics) AgentConnectionReset(model, reason string) {
	m.agentConnectionResets.With(prometheus.Labels{"model": model, "reason": reason}).Inc()
}

// StreamTruncated records a streamed response that ended before the backend's
// terminal marker (finish_reason / [DONE]) — the client received a partial
// response and the router injected a terminal SSE error frame. reason is
// "upstream_error" (the agent stream died mid-generation) or
// "missing_terminal" (the stream closed cleanly but was incomplete), or
// "deadline" (the request deadline cut it; unlike the others this one is billed,
// so a dashboard that sums every reason as a backend failure should leave it out).
func (m *RouterMetrics) StreamTruncated(model, reason string) {
	m.streamTruncatedTotal.With(prometheus.Labels{"model": model, "reason": reason}).Inc()
}

// ResetAgentSeries clears every per-agent lifetime series so a metrics reset starts
// them from zero. Each series reappears at its post-reset value on the next push.
// Only the universalHistory-backed counters/gauges are reset — liveness gauges
// (agent info/health), capacity utilization, and all tenant/billing series are left
// intact. Called by UniversalCounterStore.ResetAll.
func (m *RouterMetrics) ResetAgentSeries() {
	m.agentSuccessTotal.Reset()
	m.agentFailedTotal.Reset()
	m.agentSuccessRate.Reset()
	m.agentInputTokens.Reset()
	m.agentOutputTokens.Reset()
	m.agentRejectedTotal.Reset()
	m.agentDisconnections.Reset()
	m.agentConnectionResets.Reset()
	m.agentSRTT.Reset()
	m.agentRTTVAR.Reset()
	m.agentFailureTotal.Reset()
	m.modelBackendFailureTotal.Reset()
}

// AgentUniversalUpdated refreshes all universal per-agent Prometheus metrics.
// Called by UniversalCounterStore after every counter mutation.
// successDelta and failedDelta are the increments since the last call (0 or 1).
// inputDelta and outputDelta are token increments.
// rejectedDelta and disconnDelta are increments for rejected/disconnection counters.
func (m *RouterMetrics) AgentUniversalUpdated(
	peerID, model, engine, organization, machine string,
	successDelta, failedDelta int64,
	successRate, capacityUtil float64,
	inputDelta, outputDelta int64,
	rejectedDelta, disconnDelta int64,
	srtt, rttvar float64,
) {
	labels := prometheus.Labels{
		"peer_id":      peerID,
		"model":        model,
		"engine":       engine,
		"organization": organization,
		"machine":      machine,
	}
	if successDelta > 0 {
		m.agentSuccessTotal.With(labels).Add(float64(successDelta))
	}
	if failedDelta > 0 {
		m.agentFailedTotal.With(labels).Add(float64(failedDelta))
	}
	m.agentSuccessRate.With(labels).Set(successRate)
	m.agentCapacityUtil.With(labels).Set(capacityUtil)
	if inputDelta > 0 {
		m.agentInputTokens.With(labels).Add(float64(inputDelta))
	}
	if outputDelta > 0 {
		m.agentOutputTokens.With(labels).Add(float64(outputDelta))
	}
	if rejectedDelta > 0 {
		m.agentRejectedTotal.With(labels).Add(float64(rejectedDelta))
	}
	if disconnDelta > 0 {
		m.agentDisconnections.With(labels).Add(float64(disconnDelta))
	}
	m.agentSRTT.With(labels).Set(srtt)
	m.agentRTTVAR.With(labels).Set(rttvar)
}

// AgentHardwareUpdated refreshes all hardware Prometheus gauges from a snapshot.
// Called by HardwareStore on each heartbeat that carries a non-nil snapshot.
func (m *RouterMetrics) AgentHardwareUpdated(peerID, region, model, engine, organization, machine string, snap *domain.HardwareSnapshot) {
	nodeLabels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"model":        model,
		"engine":       engine,
		"organization": organization,
		"machine":      machine,
	}
	m.cpuUsage.With(nodeLabels).Set(snap.CPU.UsagePercent)
	m.memUsedPct.With(nodeLabels).Set(snap.Memory.UsedPercent)
	m.memAvailable.With(nodeLabels).Set(float64(snap.Memory.AvailableBytes))
	m.memTotal.With(nodeLabels).Set(float64(snap.Memory.TotalBytes))

	for _, gpu := range snap.GPUs {
		gpuIdx := strconv.Itoa(gpu.Index)
		gpuLabels := prometheus.Labels{
			"peer_id":      peerID,
			"region":       region,
			"model":        model,
			"engine":       engine,
			"gpu_index":    gpuIdx,
			"gpu_id":       peerID + "_" + gpuIdx,
			"organization": organization,
			"machine":      machine,
		}
		m.gpuUtil.With(gpuLabels).Set(gpu.UtilPercent)
		m.gpuVRAMUsed.With(gpuLabels).Set(float64(gpu.VRAMUsedBytes))
		m.gpuVRAMFree.With(gpuLabels).Set(float64(gpu.VRAMFreeBytes))
		m.gpuVRAMTotal.With(gpuLabels).Set(float64(gpu.VRAMTotalBytes))
		m.gpuTemp.With(gpuLabels).Set(gpu.TemperatureC)
		m.gpuPower.With(gpuLabels).Set(gpu.PowerWatts)
	}
}

// deleteGPULabelSet removes all Prometheus GPU series for a single GPU index.
// Called from hardware.go when a GPU disappears between heartbeats or on disconnect.
func (m *RouterMetrics) deleteGPULabelSet(peerID, region, model, engine, gpuIndex, organization, machine string) {
	gpuLabels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"model":        model,
		"engine":       engine,
		"gpu_index":    gpuIndex,
		"gpu_id":       peerID + "_" + gpuIndex,
		"organization": organization,
		"machine":      machine,
	}
	m.gpuUtil.Delete(gpuLabels)
	m.gpuVRAMUsed.Delete(gpuLabels)
	m.gpuVRAMFree.Delete(gpuLabels)
	m.gpuVRAMTotal.Delete(gpuLabels)
	m.gpuTemp.Delete(gpuLabels)
	m.gpuPower.Delete(gpuLabels)
}

// AgentHardwareUnregistered removes all hardware Prometheus label sets for peerID.
// gpuIndices holds the actual GPU device indices the agent had; nil/empty for CPU-only nodes.
// Using the actual index list (not a count) correctly handles non-contiguous indices
// produced by CUDA_VISIBLE_DEVICES or MIG partitioning.
// Called by HardwareStore on agent disconnect.
func (m *RouterMetrics) AgentHardwareUnregistered(peerID, region, model, engine, organization, machine string, gpuIndices []int) {
	nodeLabels := prometheus.Labels{
		"peer_id":      peerID,
		"region":       region,
		"model":        model,
		"engine":       engine,
		"organization": organization,
		"machine":      machine,
	}
	m.cpuUsage.Delete(nodeLabels)
	m.memUsedPct.Delete(nodeLabels)
	m.memAvailable.Delete(nodeLabels)
	m.memTotal.Delete(nodeLabels)

	for _, idx := range gpuIndices {
		m.deleteGPULabelSet(peerID, region, model, engine, strconv.Itoa(idx), organization, machine)
	}
}

// AgentEnginePunctualUpdated refreshes engine punctual Prometheus gauges from a
// BackendMetrics snapshot. Nil pointer fields are silently skipped — the gauge
// retains its previous value, preventing false-zero series when the engine does
// not expose a particular metric.
// Called by EnginePunctualStore on each heartbeat that carries backend metrics.
//
// deploymentID labels the engine histograms only (see engineHistogramLabels);
// the scalar gauges keep their shared label set.
func (m *RouterMetrics) AgentEnginePunctualUpdated(peerID, model, engine, organization, machine, deploymentID string, bm *domain.BackendMetrics) {
	labels := prometheus.Labels{"peer_id": peerID, "model": model, "engine": engine, "organization": organization, "machine": machine}
	if bm.KVCacheUtilization != nil {
		m.engineKVCache.With(labels).Set(*bm.KVCacheUtilization)
	}
	if bm.RunningRequests != nil {
		m.engineRunning.With(labels).Set(*bm.RunningRequests)
	}
	if bm.WaitingRequests != nil {
		m.engineWaiting.With(labels).Set(*bm.WaitingRequests)
	}
	if bm.PreemptionsTotal != nil {
		m.enginePreemptions.With(labels).Set(*bm.PreemptionsTotal)
	}
	if bm.AvgTTFTSeconds != nil {
		m.engineAvgTTFT.With(labels).Set(*bm.AvgTTFTSeconds)
	}
	if bm.P90TTFTSeconds != nil {
		m.engineP90TTFT.With(labels).Set(*bm.P90TTFTSeconds)
	}
	if bm.AvgITLSeconds != nil {
		m.engineAvgITL.With(labels).Set(*bm.AvgITLSeconds)
	}
	if bm.P90ITLSeconds != nil {
		m.engineP90ITL.With(labels).Set(*bm.P90ITLSeconds)
	}
	if bm.PredictedTokensPerSecond != nil {
		m.enginePredictedTPS.With(labels).Set(*bm.PredictedTokensPerSecond)
	}
	if bm.PromptTokensPerSecond != nil {
		m.enginePromptTPS.With(labels).Set(*bm.PromptTokensPerSecond)
	}

	// The engine's cumulative decode-phase counters (DecodeTokensTotal /
	// DecodeSecondsTotal) are re-exported by the histogram collector below —
	// prometheus.Counter has no Set, so they flow through the custom collector
	// exactly like the histograms (same labels, same peer keying, same
	// unregister cleanup).

	// Feed the custom collector with any histogram snapshots the engine
	// reported. Nil snapshots leave the prior value unchanged.
	m.engineHistograms.update(peerID, model, engine, organization, machine, deploymentID, bm)

	// Finish-reason counter: compute deltas from the last cumulative snapshot
	// and Add() positive increments. First heartbeat after startup has no
	// prior state, so everything counts from zero (baseline is 0, not the
	// cumulative count on the engine — matches how vLLM's own counters work).
	if len(bm.FinishReasonCounts) > 0 {
		peerKey := engineSnapshotKey(peerID, model, engine, organization, machine)
		for reason, d := range m.engineFinishState.deltas(peerKey, bm.FinishReasonCounts) {
			m.engineFinishReason.With(prometheus.Labels{
				"peer_id":         peerID,
				"model":           model,
				"engine":          engine,
				"organization":    organization,
				"machine":         machine,
				"finished_reason": reason,
			}).Add(float64(d))
		}
	}
}

// AgentEnginePunctualUnregistered removes all engine punctual Prometheus label
// sets for peerID. Called by EnginePunctualStore on agent disconnect.
func (m *RouterMetrics) AgentEnginePunctualUnregistered(peerID, model, engine, organization, machine string) {
	labels := prometheus.Labels{"peer_id": peerID, "model": model, "engine": engine, "organization": organization, "machine": machine}
	m.engineKVCache.Delete(labels)
	m.engineRunning.Delete(labels)
	m.engineWaiting.Delete(labels)
	m.enginePreemptions.Delete(labels)
	m.engineAvgTTFT.Delete(labels)
	m.engineP90TTFT.Delete(labels)
	m.engineAvgITL.Delete(labels)
	m.engineP90ITL.Delete(labels)
	m.enginePredictedTPS.Delete(labels)
	m.enginePromptTPS.Delete(labels)

	// Clear histogram snapshots and finish-reason tracker state so no
	// zombie series linger after the agent disconnects.
	m.engineHistograms.remove(peerID)
	m.engineFinishState.clear(engineSnapshotKey(peerID, model, engine, organization, machine))

	// Remove every finished_reason variant for this peer in one call —
	// the partial match matches the 5 fixed labels and ignores the
	// variable finished_reason one.
	m.engineFinishReason.DeletePartialMatch(prometheus.Labels{
		"peer_id":      peerID,
		"model":        model,
		"engine":       engine,
		"organization": organization,
		"machine":      machine,
	})
}

// QueueDepthUpdated sets the per-pool queue depth gauge; key is a pool key
// (domain.PoolKey), which is the model name for the shared pool.
// Implements policy.QueueMetrics.
func (m *RouterMetrics) QueueDepthUpdated(key string, depth int) {
	model, pool := domain.SplitPoolKey(key)
	m.queueDepth.With(prometheus.Labels{"model": model, "pool": pool}).Set(float64(depth))
}

// AdmissionQueueDepthUpdated sets the per-pool occupancy-budget queue gauge;
// key is a pool key (domain.PoolKey).
func (m *RouterMetrics) AdmissionQueueDepthUpdated(key string, depth int) {
	model, pool := domain.SplitPoolKey(key)
	m.admissionQueueDepth.With(prometheus.Labels{"model": model, "pool": pool}).Set(float64(depth))
}

// QueueWaitObserved records a successful wait duration in the per-pool
// histogram; key is the queue's pool key (domain.PoolKey). Implements
// policy.QueueMetrics.
func (m *RouterMetrics) QueueWaitObserved(key string, durationSeconds float64) {
	model, pool := domain.SplitPoolKey(key)
	m.queueWaitSeconds.With(prometheus.Labels{"model": model, "pool": pool}).Observe(durationSeconds)
}

// APIKeyPushRejected counts one admin key push refused for an invalid entry;
// endpoint is "upsert" or "replace".
func (m *RouterMetrics) APIKeyPushRejected(endpoint string) {
	m.apiKeyPushRejected.With(prometheus.Labels{"endpoint": endpoint}).Inc()
}

// PrefixRouted counts one prefix-aware selection.
// Implements policy.PrefixMetrics.
func (m *RouterMetrics) PrefixRouted(model, outcome string) {
	m.prefixRoutingTotal.With(prometheus.Labels{"model": model, "outcome": outcome}).Inc()
}

// LatencyModel publishes the learned prefill speed and decode step of a
// group of replicas. Implements policy.LatencyMetrics.
func (m *RouterMetrics) LatencyModel(model, engine, gpu string, prefillRate, decodeStep float64) {
	l := prometheus.Labels{"model": model, "engine": engine, "gpu": gpu}
	m.prefixPrefillRate.With(l).Set(prefillRate)
	m.prefixDecodeStep.With(l).Set(decodeStep)
}

// PrefixIndexSize sets the prefix-memory gauges.
func (m *RouterMetrics) PrefixIndexSize(memo, memoEnds, blocks, pending int) {
	m.prefixIndexEntries.With(prometheus.Labels{"kind": "memo"}).Set(float64(memo))
	m.prefixIndexEntries.With(prometheus.Labels{"kind": "memo_ends"}).Set(float64(memoEnds))
	m.prefixIndexEntries.With(prometheus.Labels{"kind": "blocks"}).Set(float64(blocks))
	m.prefixIndexEntries.With(prometheus.Labels{"kind": "pending"}).Set(float64(pending))
}

// PrefixChecked counts one check of an agent's confirmed cache: result is
// held, missed or evicted.
func (m *RouterMetrics) PrefixChecked(model, result string) {
	m.prefixChecksTotal.With(prometheus.Labels{"model": model, "result": result}).Inc()
}

// PolicyReload increments the policy reload counter.
// trigger is "api" (PUT /admin/policy) or "sighup".
// result is "success" or "error".
func (m *RouterMetrics) PolicyReload(trigger, result string) {
	m.policyReloadTotal.With(prometheus.Labels{"trigger": trigger, "result": result}).Inc()
}

// SemanticDecision records one semantic alias decision: its route, source and
// outcome, and the time the alias added (seconds). Matches api.SemanticObserver.
func (m *RouterMetrics) SemanticDecision(alias, route, source, outcome string, seconds float64) {
	m.semanticDecisions.With(prometheus.Labels{"alias": alias, "route": route, "source": source, "outcome": outcome}).Inc()
	m.semanticDecisionSeconds.With(prometheus.Labels{"alias": alias}).Observe(seconds)
}

// ImageTokenEstimate records how the image tokens the backend counted compare
// with the router's estimate before sending: ratio = counted / estimated.
func (m *RouterMetrics) ImageTokenEstimate(model string, ratio float64) {
	m.imageTokenEstimateRatio.With(prometheus.Labels{"model": model}).Observe(ratio)
}

// RegisterSemanticDecisionLog exports the decision log's drop and write-error
// counts (hivenet_semantic_decision_log_dropped_total and
// hivenet_semantic_decision_log_write_errors_total). Call once, when the log is
// opened; the functions are read on every scrape.
func (m *RouterMetrics) RegisterSemanticDecisionLog(dropped, writeErrors func() int64) {
	m.registry.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "hivenet_semantic_decision_log_dropped_total",
			Help: "Semantic decision log records dropped because the write buffer was full or the log was closed.",
		}, func() float64 { return float64(dropped()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "hivenet_semantic_decision_log_write_errors_total",
			Help: "Encode or flush errors hit by the semantic decision log writer (e.g. a full disk).",
		}, func() float64 { return float64(writeErrors()) }),
	)
}

// LoadSources are read at every scrape by RegisterLoad.
type LoadSources struct {
	// InFlight is how many inference requests that passed the quota the
	// router serves, holds or streams now.
	InFlight func() int64
	// Ready reports whether the router's /ready answers 200 now.
	Ready func() bool
	// SlotCeiling returns the ceiling on all forward slots, 0 when none.
	SlotCeiling func() int
	// Held is how many of them are held while their model wakes, each
	// request counted on its own, as InFlight counts them.
	Held func() int
	// Draining reports whether the router is shutting down.
	Draining func() bool
	// Slots returns the forward slots in use, those above the pools' shares
	// (the overflow), the limit on the overflow, and the requests waiting.
	Slots func() (inUse, overflow, limit, waiting int)
}

// RegisterLoad exports the router's load, the input of an autoscaler that
// sizes the number of routers: the inference requests in flight, the forward
// slots, and whether the router is draining. Call once.
func (m *RouterMetrics) RegisterLoad(src LoadSources) {
	slot := func(i int) func() float64 {
		return func() float64 {
			a, b, c, d := src.Slots()
			return float64([]int{a, b, c, d}[i])
		}
	}
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_requests_in_flight",
			Help: "Inference requests this router is serving, holding while a model wakes, or streaming now, counted once they passed authentication, the read of their body and their quota. The router's load: an autoscaler averages it over the routers of a site.",
		}, func() float64 { return float64(src.InFlight()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_ready",
			Help: "1 while the router's /ready answers 200: not starting (keys, agents), not draining, its audit log and admin API up. Select on it to average the load over the routers that take traffic.",
		}, func() float64 {
			if src.Ready != nil && src.Ready() {
				return 1
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_forward_slots_ceiling",
			Help: "The ceiling on all forward slots (--max-forwards), 0 when there is none. hivenet_forward_slots_in_use close to it for a while: the router is about to refuse requests.",
		}, func() float64 {
			if src.SlotCeiling == nil {
				return 0
			}
			return float64(src.SlotCeiling())
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_requests_held",
			Help: "Of hivenet_requests_in_flight, the requests held while their model wakes, each counted on its own (0 when none is, or hold at zero is off). Subtract it to get the requests the router is working on.",
		}, func() float64 { return float64(src.Held()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_draining",
			Help: "1 while the router shuts down: not ready, finishing the requests in progress (--drain-grace).",
		}, func() float64 {
			if src.Draining() {
				return 1
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_forward_slots_in_use",
			Help: "Requests holding a forward slot: sent to an agent, or waiting for a free slot on one of their pool's agents, until their answer starts.",
		}, slot(0)),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_forward_slots_overflow_in_use",
			Help: "Forward slots held above the pools' own shares, which --max-concurrent bounds.",
		}, slot(1)),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_forward_slots_overflow_limit",
			Help: "The limit on the forward slots above the pools' shares (--max-concurrent).",
		}, slot(2)),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_forward_slots_waiting",
			Help: "Requests above their pool's share waiting for a forward slot. Above 0 for a while: the router is saturated.",
		}, slot(3)),
	)
}

// RegisterKeysComplete exports whether the dynamic key registry is complete,
// with either key store. Call once, only when a dynamic registry exists.
func (m *RouterMetrics) RegisterKeysComplete(complete func() bool) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hivenet_keystore_complete",
		Help: "1 once the router waits for no more API keys from the upstream key-sync service (multi-tenant: the live-owner list received and every owner on it replaced or refused), or restored a registry that was complete.",
	}, func() float64 {
		if complete() {
			return 1
		}
		return 0
	}))
}

// KeysWaitingSample is what a per-owner key registry still waits for
// (RegisterKeysWaiting).
type KeysWaitingSample struct {
	ListReceived bool // the live-owner list has arrived since startup
	Pending      int  // owners of the list still waited for
	Refused      int  // owners whose last replace was refused for its content
	Released     int  // owners no longer waited for after curable refusals
}

// RegisterKeysWaiting exports what a multi-tenant router's key registry
// still waits for, read on every scrape: without it a router that stays not
// ready says so in one log line only. Suggested alerts:
// hivenet_keystore_pending_owners > 0 for 15m (a restarted router does not
// get its keys), hivenet_keystore_released_owners > 0 (an owner is served
// without its keys on this router: its replace is refused as stale or for a
// key registered to another owner), and a growing
// hivenet_keystore_refused_owners (pushes with invalid content).
func (m *RouterMetrics) RegisterKeysWaiting(sample func() KeysWaitingSample) {
	g := func(name, help string, v func(KeysWaitingSample) float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 { return v(sample()) })
	}
	m.registry.MustRegister(
		g("hivenet_keystore_owner_list_received", "1 once the live-owner list has arrived from the upstream key-sync service since this router started.", func(s KeysWaitingSample) float64 {
			if s.ListReceived {
				return 1
			}
			return 0
		}),
		g("hivenet_keystore_pending_owners", "Owners of the live-owner list whose API keys this router still waits for before it is complete.", func(s KeysWaitingSample) float64 { return float64(s.Pending) }),
		g("hivenet_keystore_refused_owners", "Owners whose last replace was refused for its content: this router does not wait for them.", func(s KeysWaitingSample) float64 { return float64(s.Refused) }),
		g("hivenet_keystore_released_owners", "Owners this router stopped waiting for because their replace kept being refused as stale or for a key registered to another owner: it serves without their keys.", func(s KeysWaitingSample) float64 { return float64(s.Released) }),
	)
}

// RegisterReadiness exports what a router with --ready-when-synced waits for
// before it reports ready: hivenet_ready_waiting{for} is 1 for the condition
// it waits for now (api_keys, sibling_map or agents), as of the last /ready
// probe, and hivenet_ready_agents_missing the agents other routers serve
// that were not connected to this one at that probe.
func (m *RouterMetrics) RegisterReadiness(waitingFor func() string, agentsMissing func() int) {
	for _, what := range []string{"api_keys", "sibling_map", "agents"} {
		m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "hivenet_ready_waiting",
			Help:        "1 for the condition a router with --ready-when-synced waits for before it reports ready, as of the last /ready probe.",
			ConstLabels: prometheus.Labels{"for": what},
		}, func() float64 {
			if waitingFor() == what {
				return 1
			}
			return 0
		}))
	}
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hivenet_ready_agents_missing",
		Help: "Agents that other routers of the site serve and that were not connected to this router at the last /ready probe (also after it reported ready).",
	}, func() float64 { return float64(agentsMissing()) }))
}

// KeyStoreSample is a point-in-time view of the persistent dynamic key
// registry, read on every scrape (see RegisterKeyStore).
type KeyStoreSample struct {
	PersistErrors       uint64
	LastPersistSuccess  time.Time // zero = never
	Dirty               bool
	RestoredKeys        int64
	RestoredSnapshotAge time.Duration
	Restored            bool
	Confirmed           bool
	SkippedEntries      uint64
	Degraded            bool
}

// RegisterKeyStore exports the persistent key registry's health. Call once,
// when the key store is wired (--key-store=badger); sample is read on every
// scrape. Suggested alerts: hivenet_keystore_degraded == 1,
// increase(hivenet_keystore_persist_errors_total[5m]) > 0,
// hivenet_keystore_dirty == 1 for 5m, and hivenet_keystore_restored == 1 and
// hivenet_keystore_confirmed == 0 for 10m (key-sync has not re-pushed).
func (m *RouterMetrics) RegisterKeyStore(sample func() KeyStoreSample) {
	b := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}
	m.registry.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "hivenet_keystore_persist_errors_total",
			Help: "Failed writes to the dynamic key store (mutations and background retries). Each failed mutation was answered 503.",
		}, func() float64 { return float64(sample().PersistErrors) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_last_persist_success_timestamp_seconds",
			Help: "Unix time of the last successful key store write (0 = never).",
		}, func() float64 {
			t := sample().LastPersistSuccess
			if t.IsZero() {
				return 0
			}
			return float64(t.UnixNano()) / 1e9
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_degraded",
			Help: "1 when the key store could not be opened or read at startup and the registry runs memory-only.",
		}, func() float64 { return b(sample().Degraded) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_dirty",
			Help: "1 while the key store lags the in-memory registry (a write failed; background retry pending).",
		}, func() float64 { return b(sample().Dirty) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_restored",
			Help: "1 when the registry was warm-started from the key store at startup.",
		}, func() float64 { return b(sample().Restored) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_restored_keys",
			Help: "Keys installed from the key store at startup.",
		}, func() float64 { return float64(sample().RestoredKeys) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_restored_snapshot_age_seconds",
			Help: "Age of the restored key store snapshot at startup.",
		}, func() float64 { return sample().RestoredSnapshotAge.Seconds() }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hivenet_keystore_confirmed",
			Help: "1 once the upstream key-sync service has sent a full replace since startup (multi-tenant: a replace, and every owner restored with keys replaced since).",
		}, func() float64 { return b(sample().Confirmed) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "hivenet_keystore_skipped_entries_total",
			Help: "Persisted keys skipped at startup (integrity failure, invalid, expired, admission check, duplicate hash).",
		}, func() float64 { return float64(sample().SkippedEntries) }),
	)
}

// ObserveHTTPRequest records the duration and status of an HTTP request for RED metrics.
func (m *RouterMetrics) ObserveHTTPRequest(method, route string, statusCode int, durationSeconds float64) {
	code := strconv.Itoa(statusCode)
	m.httpRequestDuration.With(prometheus.Labels{
		"method": method, "route": route, "status_code": code,
	}).Observe(durationSeconds)
}

// HTTPActiveRequestsInc increments the in-flight request gauge.
func (m *RouterMetrics) HTTPActiveRequestsInc(method, route string) {
	m.httpActiveRequests.With(prometheus.Labels{"method": method, "route": route}).Inc()
}

// HTTPActiveRequestsDec decrements the in-flight request gauge.
func (m *RouterMetrics) HTTPActiveRequestsDec(method, route string) {
	m.httpActiveRequests.With(prometheus.Labels{"method": method, "route": route}).Dec()
}

// ObserveHTTPClientRequest records the duration and status of an outbound provider HTTP call.
func (m *RouterMetrics) ObserveHTTPClientRequest(provider string, statusCode int, durationSeconds float64) {
	m.httpClientDuration.With(prometheus.Labels{
		"provider": provider, "status_code": strconv.Itoa(statusCode),
	}).Observe(durationSeconds)
}

// ServeMetrics starts the Prometheus metrics HTTP server on the given listen
// address (":2112" for every interface, "127.0.0.1:2112" for one), requiring
// "Authorization: Bearer <token>" when token is non-empty (see
// MetricsHandler). It runs in its own goroutine and logs fatal errors. A
// client must send its request headers within metricsReadHeaderTimeout, so a
// connection that never finishes them (slowloris) cannot be held open.
func (m *RouterMetrics) ServeMetrics(addr, token string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.MetricsHandler(token))
	// /health and /ready as on the HTTP API port (SetHealthHandler), without
	// the token: a probe carries none.
	health := func(w http.ResponseWriter, r *http.Request) {
		if h := m.health.Load(); h != nil {
			(*h).ServeHTTP(w, r)
			return
		}
		http.Error(w, "starting", http.StatusServiceUnavailable)
	}
	mux.HandleFunc("/health", health)
	mux.HandleFunc("/ready", health)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: metricsReadHeaderTimeout,
		IdleTimeout:       2 * time.Minute,
	}
	go func() {
		log.Infof("Prometheus metrics server listening on %s/metrics", addr)
		if err := srv.ListenAndServe(); err != nil {
			log.Errorf("metrics server error: %v", err)
		}
	}()
}

// metricsReadHeaderTimeout bounds how long the metrics server waits for a
// request's headers.
const metricsReadHeaderTimeout = 10 * time.Second

// SetCacheIsolation sets hivenet_cache_isolation_enabled and, when gaps is
// not nil, registers hivenet_cache_isolation_gaps: the registered LLM agents,
// per model and engine, that serve a generation path without per-tenant
// prefix-cache isolation, computed from gaps at every scrape, so it is always
// the current registry and never shows a partial update. Call once, at
// startup.
func (m *RouterMetrics) SetCacheIsolation(enabled bool, gaps func() map[[2]string]int) {
	if enabled {
		m.cacheIsolationEnabled.Set(1)
	} else {
		m.cacheIsolationEnabled.Set(0)
	}
	if gaps != nil {
		m.registry.MustRegister(&cacheIsolationGaps{gaps: gaps, desc: prometheus.NewDesc(
			"hivenet_cache_isolation_gaps",
			"Registered LLM agents serving a generation path without per-tenant prefix-cache isolation, per model and engine.",
			[]string{"model", "engine"}, nil)})
	}
}

// RegisterAdminTLSCertExpiry registers
// hivenet_admin_tls_cert_expiry_timestamp_seconds: the expiry of the
// certificate the admin listener serves, read from notAfter at every scrape,
// so a renewal that is not picked up shows before the certificate expires.
// Call once, at startup, only when the admin listener serves HTTPS.
func (m *RouterMetrics) RegisterAdminTLSCertExpiry(notAfter func() time.Time) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hivenet_admin_tls_cert_expiry_timestamp_seconds",
		Help: "Unix time at which the certificate the admin listener serves expires.",
	}, func() float64 { return float64(notAfter().Unix()) }))
}

// RegisterHTTPTLSCertExpiry registers
// hivenet_http_tls_cert_expiry_timestamp_seconds, the same as
// RegisterAdminTLSCertExpiry for the HTTP API port's certificate.
func (m *RouterMetrics) RegisterHTTPTLSCertExpiry(notAfter func() time.Time) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hivenet_http_tls_cert_expiry_timestamp_seconds",
		Help: "Unix time at which the certificate the HTTP API port serves expires.",
	}, func() float64 { return float64(notAfter().Unix()) }))
}

// RegisterTLSCertReloadFailures registers
// hivenet_tls_cert_reload_failures_total{listener}: the reads of a
// listener's certificate files that gave no usable certificate, plus the
// reads that found the certificate in use expired. A value that grows means
// the listener keeps an old or expired certificate.
func (m *RouterMetrics) RegisterTLSCertReloadFailures(listener string, failures func() uint64) {
	m.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name:        "hivenet_tls_cert_reload_failures_total",
		Help:        "Reads of a listener's TLS certificate files that gave no usable certificate, or found the one in use expired.",
		ConstLabels: prometheus.Labels{"listener": listener},
	}, func() float64 { return float64(failures()) }))
}

// SetHealthHandler makes the metrics server answer /health and /ready with h
// (the HTTP API's own handlers).
func (m *RouterMetrics) SetHealthHandler(h http.Handler) { m.health.Store(&h) }

// RegisterGRPCTLSCertExpiry registers
// hivenet_grpc_tls_cert_expiry_timestamp_seconds: the expiry of the
// certificate the agents' gRPC endpoint serves from files, read at every
// scrape. Call once, at startup, only with --grpc-tls-cert-file.
func (m *RouterMetrics) RegisterGRPCTLSCertExpiry(notAfter func() time.Time) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hivenet_grpc_tls_cert_expiry_timestamp_seconds",
		Help: "Unix time at which the certificate the agents' gRPC endpoint serves expires.",
	}, func() float64 { return float64(notAfter().Unix()) }))
}

// AgentAuthRefused counts an agent refused with a signed agent token
// (hivenet_agent_auth_refused_total).
func (m *RouterMetrics) AgentAuthRefused(reason string) {
	if m == nil || reason == "" {
		return
	}
	m.agentAuthRefused.WithLabelValues(reason).Inc()
}

// SetCacheSaltSecretMismatch sets hivenet_cache_salt_secret_mismatch.
func (m *RouterMetrics) SetCacheSaltSecretMismatch(n int) {
	m.cacheSaltSecretMismatch.Set(float64(n))
}

// cacheIsolationGaps is the scrape-time collector behind
// hivenet_cache_isolation_gaps (SetCacheIsolation).
type cacheIsolationGaps struct {
	desc *prometheus.Desc
	gaps func() map[[2]string]int
}

func (c *cacheIsolationGaps) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *cacheIsolationGaps) Collect(ch chan<- prometheus.Metric) {
	for k, n := range c.gaps() {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(n), k[0], k[1])
	}
}

// Register adds extra collectors to this instance's registry. Used by optional
// subsystems (shared counters) that own their metrics.
func (m *RouterMetrics) Register(cs ...prometheus.Collector) {
	m.registry.MustRegister(cs...)
}

// AdmissionReaped counts reservations released by the leak reaper. The
// counter registers on first use.
func (m *RouterMetrics) AdmissionReaped(n int) {
	m.reapOnce.Do(func() {
		m.admissionReaped = prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hivenet_admission_reaped_total",
			Help: "Occupancy reservations released because they outlived any request: an exit path skipped its release.",
		})
		m.registry.MustRegister(m.admissionReaped)
	})
	m.admissionReaped.Add(float64(n))
}

// MetricsHandler serves the registry in the Prometheus text format. The
// series name every tenant and key with their usage, so on a shared router a
// non-empty token makes the handler answer 401 unless the request carries
// "Authorization: Bearer <token>". The header and the expected value are
// compared as SHA-256 digests in constant time, so neither the content nor
// the length of the token leaks through timing.
//
// token is what the operator configured: one token, or two on separate lines
// while the token is being changed (ParseMetricsTokens). SetMetricsTokens
// changes them later, without a restart; once a token is required it stays
// required.
func (m *RouterMetrics) MetricsHandler(token string) http.Handler {
	h := promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
	if token == "" {
		return h
	}
	if tokens, err := ParseMetricsTokens(token); err == nil {
		_ = m.SetMetricsTokens(tokens)
	} else {
		// Not a usable token list: nothing is accepted, rather than
		// everything.
		m.metricsTokens.Store(&[][sha256.Size]byte{})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		ok := 0
		for _, want := range *m.metricsTokens.Load() {
			ok |= subtle.ConstantTimeCompare(got[:], want[:]) // every token is compared: no early exit
		}
		if ok != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// maxMetricsTokens is how many /metrics tokens are accepted at once: the
// one in use and, while it is being changed, the next.
const maxMetricsTokens = 2

// ParseMetricsTokens reads the /metrics tokens from the content of the token
// file (or of the environment variable): one token per line, one or two
// lines. Two are for a change of token with no gap: add the new one, move the
// scraper, remove the old one.
func ParseMetricsTokens(raw string) ([]string, error) {
	var tokens []string
	for _, line := range strings.Split(raw, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			tokens = append(tokens, t)
		}
	}
	switch {
	case len(tokens) == 0:
		return nil, errors.New("no /metrics token: the token list is empty")
	case len(tokens) > maxMetricsTokens:
		return nil, fmt.Errorf("%d /metrics tokens: at most %d (the one in use and the next)", len(tokens), maxMetricsTokens)
	case len(tokens) == 2 && tokens[0] == tokens[1]:
		return nil, errors.New("the two /metrics tokens are the same")
	}
	return tokens, nil
}

// SetMetricsTokens sets the tokens /metrics accepts (one or two). It refuses
// an empty list: a token file emptied by mistake must not open /metrics.
func (m *RouterMetrics) SetMetricsTokens(tokens []string) error {
	if len(tokens) == 0 || len(tokens) > maxMetricsTokens {
		return fmt.Errorf("%d /metrics tokens, want 1 or %d", len(tokens), maxMetricsTokens)
	}
	digests := make([][sha256.Size]byte, 0, len(tokens))
	for _, t := range tokens {
		if t == "" {
			return errors.New("an empty /metrics token")
		}
		digests = append(digests, sha256.Sum256([]byte("Bearer "+t)))
	}
	m.metricsTokens.Store(&digests)
	return nil
}

// MetricsTokens returns how many tokens /metrics accepts now (0: open).
func (m *RouterMetrics) MetricsTokens() int {
	if d := m.metricsTokens.Load(); d != nil {
		return len(*d)
	}
	return 0
}

// RegisterAgentTokenSessions exports, for the agents registered with a signed
// agent token, how many sessions each public key verified
// (hivenet_agent_sessions{key_id}) and when the first of their agent tokens
// expires (hivenet_agent_token_earliest_expiry_timestamp_seconds, 0 with no
// such agent). sample is read at every scrape.
//
// The first tells when a key can be removed after a rotation: once no session
// is left on it. The second tells hours ahead that the signer stopped
// renewing the tokens: agents renew at half of a token's life, so an expiry
// that comes closer than that means a renewal was missed. Suggested alert:
// hivenet_agent_token_earliest_expiry_timestamp_seconds > 0 and
// hivenet_agent_token_earliest_expiry_timestamp_seconds - time() < 6 * 3600.
func (m *RouterMetrics) RegisterAgentTokenSessions(sample func() (byKey map[string]int, earliest time.Time)) {
	m.registry.MustRegister(&agentTokenSessionsCollector{
		sample:   sample,
		sessions: prometheus.NewDesc("hivenet_agent_sessions", "Sessions of registered agents opened with a signed agent token, by the public key that verified the token. 0 on a key: it can be removed.", []string{"key_id"}, nil),
		earliest: prometheus.NewDesc("hivenet_agent_token_earliest_expiry_timestamp_seconds", "Unix time at which the first agent token among the registered agents expires; 0 when no agent is registered with a signed token. Closer than half a token's life: the signer missed a renewal.", nil, nil),
	})
}

type agentTokenSessionsCollector struct {
	sample             func() (map[string]int, time.Time)
	sessions, earliest *prometheus.Desc
}

func (c *agentTokenSessionsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.sessions
	ch <- c.earliest
}

func (c *agentTokenSessionsCollector) Collect(ch chan<- prometheus.Metric) {
	byKey, earliest := c.sample()
	for key, n := range byKey {
		ch <- prometheus.MustNewConstMetric(c.sessions, prometheus.GaugeValue, float64(n), key)
	}
	at := 0.0
	if !earliest.IsZero() {
		at = float64(earliest.Unix())
	}
	ch <- prometheus.MustNewConstMetric(c.earliest, prometheus.GaugeValue, at)
}

// CredentialFileSample is what a router holds of a credential file it
// re-reads while it runs (RegisterCredentialFile).
type CredentialFileSample struct {
	// Loaded is false when the router uses no such file: nothing is exported.
	Loaded bool
	// Entries is how many credentials of the file are in use.
	Entries int
	// Digest identifies the content in use, for a file that holds no secret
	// (the admin tokens file holds hashes); "" exports no digest.
	Digest string
	// LastRead is when the file was last read and found valid.
	LastRead time.Time
	// Failures counts the reads that failed or found a file that is not
	// valid; the credentials in use then stayed.
	Failures uint64
}

// RegisterCredentialFile exports the state of a credential file the router
// re-reads while it runs, under the given file name ("admin_tokens",
// "metrics_token"): hivenet_credential_file_entries, _last_read_timestamp_seconds,
// _read_failures_total and, with a digest, _info{digest}. Without them a
// router that did not pick up a change (a removed token it still accepts)
// says so only in its own log. Suggested alerts, per file:
// increase(hivenet_credential_file_read_failures_total[10m]) > 0;
// time() - hivenet_credential_file_last_read_timestamp_seconds > 300;
// count(count by (digest) (hivenet_credential_file_info{file="admin_tokens"})) > 1
// for 5m (the routers of a site do not hold the same file).
func (m *RouterMetrics) RegisterCredentialFile(file string, sample func() CredentialFileSample) {
	labels := prometheus.Labels{"file": file}
	m.registry.MustRegister(&credentialFileCollector{
		sample:   sample,
		entries:  prometheus.NewDesc("hivenet_credential_file_entries", "Credentials in use from a credential file the router re-reads while it runs (admin_tokens: the admin tokens by name; metrics_token: the /metrics tokens).", nil, labels),
		lastRead: prometheus.NewDesc("hivenet_credential_file_last_read_timestamp_seconds", "Unix time of the last read of the credential file that found it valid, changed or not. It stops moving while the file cannot be read or is refused.", nil, labels),
		failures: prometheus.NewDesc("hivenet_credential_file_read_failures_total", "Reads of the credential file that failed or found it not valid: the credentials in use stayed.", nil, labels),
		info:     prometheus.NewDesc("hivenet_credential_file_info", "1, with the first 12 hex digits of the SHA-256 of the credential file in use (only for a file that holds no secret). Routers that hold the same file show the same digest.", []string{"digest"}, labels),
	})
}

type credentialFileCollector struct {
	sample                            func() CredentialFileSample
	entries, lastRead, failures, info *prometheus.Desc
}

func (c *credentialFileCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.entries
	ch <- c.lastRead
	ch <- c.failures
	ch <- c.info
}

func (c *credentialFileCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.sample()
	if !s.Loaded {
		return
	}
	last := 0.0
	if !s.LastRead.IsZero() {
		last = float64(s.LastRead.UnixNano()) / 1e9
	}
	ch <- prometheus.MustNewConstMetric(c.entries, prometheus.GaugeValue, float64(s.Entries))
	ch <- prometheus.MustNewConstMetric(c.lastRead, prometheus.GaugeValue, last)
	ch <- prometheus.MustNewConstMetric(c.failures, prometheus.CounterValue, float64(s.Failures))
	if s.Digest != "" {
		ch <- prometheus.MustNewConstMetric(c.info, prometheus.GaugeValue, 1, s.Digest)
	}
}

// IsPrivateBindAddr reports whether a listen address is reachable only from
// this host or a private network: a loopback IP (127.0.0.0/8, ::1),
// "localhost", or a private IP (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16,
// fc00::/7). Every other address is public as far as it can tell: every
// interface (":2112", "0.0.0.0", "::"), a public IP, and any other hostname,
// whose address DNS could change. An address that does not parse is public
// too, so a check built on it errs on the safe side.
func IsPrivateBindAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || ip.IsPrivate())
}
