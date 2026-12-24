// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Agent capability values — what type of inference this agent serves.
const (
	CapabilityLLM       = "llm"
	CapabilityEmbedding = "embedding"
	CapabilityReranker  = "reranker"
)

// AgentMetadata contains agent capabilities and identification
type AgentMetadata struct {
	Model    string `json:"model"`
	Capacity int    `json:"capacity"`
	Version  string `json:"version"`
	Region   string `json:"region,omitempty"`
	// Country is the ISO 3166-1 alpha-2 country the agent declared it runs
	// in; empty when it declared none (served only to scope "all").
	Country string `json:"country,omitempty"`
	// ReservedFor is the reservation this agent serves exclusively (a
	// dedicated replica): only keys with that reservation use it. Empty for
	// a shared replica.
	ReservedFor string   `json:"reserved_for,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	Engine      string   `json:"engine,omitempty"`
	// EngineVersion is the version (or build) of the engine as the agent
	// read it from the backend at startup: vLLM's version, SGLang's version,
	// llama.cpp's build_info (b<build>-<commit>). Empty when unknown.
	EngineVersion string `json:"engine_version,omitempty"`
	Organization  string `json:"organization,omitempty"`
	Machine       string `json:"machine,omitempty"`
	HideLLM       bool   `json:"hide_llm,omitempty"`
	LLMPrettyName string `json:"llm_pretty_name,omitempty"`
	LLMInfo       string `json:"llm_info,omitempty"`
	Capability    string `json:"capability,omitempty"`    // "llm" | "embedding" | "reranker"
	GPUModel      string `json:"gpu_model,omitempty"`     // operator-set hardware identifier (e.g. "RTX4090")
	DeploymentID  string `json:"deployment_id,omitempty"` // logical deployment id supplied via HIVENET_ROUTER_DEPLOYMENT_ID env
	// ReplicaID identifies this replica, supplied via HIVENET_ROUTER_REPLICA_ID. It
	// pairs with DeploymentID to form a stable join key an external scheduler
	// can use to map a router-side row back to the workload it started. Empty
	// when the agent was not given one (local dev, bare-metal).
	ReplicaID string `json:"replica_id,omitempty"`
}

// Agent represents a connected agent with its connection state.
// The router never dials agents: inference streams are opened over the
// libp2p connection the agent itself established, so no dial addresses
// are stored — a live connection is the only reachability that matters.
type Agent struct {
	ID             peer.ID
	Metadata       AgentMetadata
	LastSeen       time.Time
	Healthy        bool
	BackendHealthy bool // last reported backend health from heartbeat; false = model server down
	ActiveRequests int

	// With several routers each one forwards to the same agent. The agent
	// reports how many requests it is serving in total (reportedInFlight,
	// valid once hasReport); sentSinceReport counts what this router forwarded
	// since that report, which the report could not include yet.
	reportedInFlight int
	// reportedPrefill is the prompt tokens the agent last reported waiting
	// for prefill, from all routers.
	reportedPrefill int
	sentSinceReport int
	hasReport       bool

	// routers is the agent's last list of the routers it is connected to
	// (libp2p peer ID → requests in flight for it), reported at routersAt.
	routers   map[string]int64
	routersAt time.Time
	// routersTrimmed is set once a report of this agent was trimmed (see
	// MarkRouterReportTrimmed), so the router warns once per agent.
	routersTrimmed bool
	reportedAt     time.Time
	reportEvery    time.Duration // how often the agent reports; 0 = unknown
	SessionToken   string
	mu             sync.RWMutex
}

// NewAgent creates a new agent instance
func NewAgent(id peer.ID, metadata AgentMetadata, sessionToken string) *Agent {
	return &Agent{
		ID:             id,
		Metadata:       metadata,
		LastSeen:       time.Now(),
		Healthy:        true,
		BackendHealthy: true,
		ActiveRequests: 0,
		SessionToken:   sessionToken,
	}
}

// Lock acquires write lock
func (a *Agent) Lock() {
	a.mu.Lock()
}

// Unlock releases write lock
func (a *Agent) Unlock() {
	a.mu.Unlock()
}

// RLock acquires read lock
func (a *Agent) RLock() {
	a.mu.RLock()
}

// RUnlock releases read lock
func (a *Agent) RUnlock() {
	a.mu.RUnlock()
}

// SetReportedLoad records the agent's own count of requests in flight, from
// all routers together.
func (a *Agent) SetReportedLoad(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reportedInFlight, a.sentSinceReport, a.hasReport, a.reportedAt = max(n, 0), 0, true, time.Now()
}

// SetReportEvery records how often the agent sends its reports.
func (a *Agent) SetReportEvery(d time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reportEvery = d
}

// ReportMaxAge is how old the agent's report may be and still be used: three
// report intervals, never less than reportMaxAge nor more than
// reportMaxAgeCap. An agent that reports slowly would otherwise always look
// stale.
func (a *Agent) ReportMaxAge() time.Duration {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.reportMaxAgeLocked()
}

func (a *Agent) reportMaxAgeLocked() time.Duration {
	return min(max(reportMaxAge, 3*a.reportEvery), reportMaxAgeCap)
}

// SetRouterReport records which routers the agent is connected to right now.
func (a *Agent) SetRouterReport(routers map[string]int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.routers, a.routersAt = routers, time.Now()
}

// MarkRouterReportTrimmed records that a router report of this agent was
// trimmed, and reports whether it is the first time for this agent.
func (a *Agent) MarkRouterReportTrimmed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	first := !a.routersTrimmed
	a.routersTrimmed = true
	return first
}

// ConnectedTo reports whether the agent's report, if it is still fresh (see
// ReportMaxAge), lists the router; fresh is false when there is no such
// report.
func (a *Agent) ConnectedTo(routerPeer string) (fresh, connected bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.routers == nil || time.Since(a.routersAt) > a.reportMaxAgeLocked() {
		return false, false
	}
	_, connected = a.routers[routerPeer]
	return true, connected
}

// ReportedRouters returns the routers (libp2p peer IDs) the agent reported a
// connection to in a report that is still fresh (see ReportMaxAge).
func (a *Agent) ReportedRouters() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.routers == nil || time.Since(a.routersAt) > a.reportMaxAgeLocked() {
		return nil
	}
	out := make([]string, 0, len(a.routers))
	for p := range a.routers {
		out = append(out, p)
	}
	return out
}

// DecrementLoad safely decrements active requests
func (a *Agent) DecrementLoad() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ActiveRequests--
}

// TryAcquireSlot increments the load and reports true; the caller must call
// DecrementLoad when done. A positive Metadata.Capacity still caps the load
// (embedded uses and tests); agents registered over the network carry none,
// because the router admits by the engine's capacity, not a request count.
func (a *Agent) TryAcquireSlot() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Metadata.Capacity > 0 && a.loadLocked() >= a.Metadata.Capacity {
		return false
	}
	a.ActiveRequests++
	a.sentSinceReport++
	return true
}

// reportMaxAge is the least time an agent's report is used. Reports come
// every 500 ms by default; an older one (pushes failing) would let
// sentSinceReport grow without bound, so the router falls back to what it
// has in flight there. An agent that reports less often gets three of its
// intervals (see ReportMaxAge).
const reportMaxAge = 3 * time.Second

// reportMaxAgeCap bounds how long a report is used, whatever interval the
// agent asks for. A report that says "not connected to router X" can make the
// other routers reclaim X's credits; an agent misconfigured with a very long
// interval would keep such a report alive long after it reconnected to X.
const reportMaxAgeCap = 30 * time.Second

// loadLocked is the agent's load as this router best knows it: the larger of
// what this router has in flight there and what the agent last reported plus
// what this router sent since. Caller holds a.mu.
func (a *Agent) loadLocked() int {
	if !a.hasReport || time.Since(a.reportedAt) > a.reportMaxAgeLocked() {
		return a.ActiveRequests
	}
	return max(a.ActiveRequests, a.reportedInFlight+a.sentSinceReport)
}

// InFlight is the agent's load without the requests this router sent since
// the agent's last report: the larger of what this router has in flight
// there and what the agent last reported. Unlike GetLoad it does not count a
// request that already finished as busy until the next report, so a burst of
// short requests does not make an idle agent look busy.
func (a *Agent) InFlight() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.hasReport || time.Since(a.reportedAt) > a.reportMaxAgeLocked() {
		return a.ActiveRequests
	}
	return max(a.ActiveRequests, a.reportedInFlight)
}

// SetReportedPrefill records the prompt tokens waiting for prefill on the
// agent, from all routers, as its last report says.
func (a *Agent) SetReportedPrefill(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reportedPrefill = max(n, 0)
}

// ReportedPrefill is the agent's last reported prefill backlog in tokens, 0
// when its report is too old.
func (a *Agent) ReportedPrefill() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.hasReport || time.Since(a.reportedAt) > a.reportMaxAgeLocked() {
		return 0
	}
	return a.reportedPrefill
}

// UpdateLastSeen updates the last seen timestamp
func (a *Agent) UpdateLastSeen() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.LastSeen = time.Now()
}

// IsHealthy returns the health status
func (a *Agent) IsHealthy() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.Healthy
}

// SetHealthy sets the health status
func (a *Agent) SetHealthy(healthy bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Healthy = healthy
}

// MarkUnhealthyIfStale atomically re-checks LastSeen and, when the agent is
// still older than maxAge, reports stale=true (with the previous health and
// the current LastSeen) and marks the agent unhealthy. It reports stale=false
// and leaves health untouched when a heartbeat refreshed LastSeen past maxAge
// between the caller's snapshot and this call — so a heartbeat that lands
// during a health scan is never clobbered back to unhealthy.
func (a *Agent) MarkUnhealthyIfStale(maxAge time.Duration) (stale, wasHealthy bool, lastSeen time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if time.Since(a.LastSeen) <= maxAge {
		return false, a.Healthy, a.LastSeen
	}
	wasHealthy = a.Healthy
	a.Healthy = false
	return true, wasHealthy, a.LastSeen
}

// IsBackendHealthy returns the last reported backend health status.
func (a *Agent) IsBackendHealthy() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.BackendHealthy
}

// SetBackendHealthy updates the backend health status and returns the previous value.
// The returned previous value lets the caller detect a healthy→unhealthy transition.
func (a *Agent) SetBackendHealthy(healthy bool) (prev bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	prev = a.BackendHealthy
	a.BackendHealthy = healthy
	return prev
}

// GetLoad returns the agent's current load (see loadLocked)
func (a *Agent) GetLoad() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.loadLocked()
}

// AgentRegistration represents persistent agent registration in storage
type AgentRegistration struct {
	PeerID    string        `json:"peer_id"`
	Model     string        `json:"model"`
	Capacity  int           `json:"capacity"`
	Region    string        `json:"region"`
	IsHealthy bool          `json:"is_healthy"`
	LastSeen  time.Time     `json:"last_seen"`
	Metadata  AgentMetadata `json:"metadata"`
}

// AgentUniversalPunctual holds session-scoped, engine-agnostic counters for one agent.
// Stored under universalPunctual:{peerID} in memDB.
// Resets on router restart; survives agent disconnect/reconnect within the same router run.
type AgentUniversalPunctual struct {
	LastFailureAt       time.Time `json:"last_failure_at"`
	OnlineSince         time.Time `json:"online_since"`         // start of current agent session
	DisconnectionCount  int64     `json:"disconnection_count"`  // disconnections this router session
	RejectedRequests    int64     `json:"rejected_requests"`    // times TryAcquireSlot returned false
	CapacityUtilization float64   `json:"capacity_utilization"` // ActiveRequests/Capacity, recomputed at write
}

// AgentUniversalHistory holds lifetime, engine-agnostic counters for one agent.
// Stored under universalHistory:{peerID} in diskDB.
// Survives router restarts. SRTT/RTTVAR persisted for warm-start on reconnect.
type AgentUniversalHistory struct {
	SuccessfulRequests  int64   `json:"successful_requests"`
	FailedRequests      int64   `json:"failed_requests"`
	SuccessRate         float64 `json:"success_rate"` // SuccessfulRequests/(Successful+Failed), recomputed at write
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	TotalDisconnections int64   `json:"total_disconnections"` // cumulative across all sessions
	SRTT                float64 `json:"srtt_ms"`              // smoothed RTT (ms), RFC 6298 α=1/8 — persisted for warm-start
	RTTVAR              float64 `json:"rttvar_ms"`            // RTT variance (ms), RFC 6298 β=1/4 — persisted for warm-start
	AgentFailures       int64   `json:"agent_failures"`       // times health monitor marked this agent unhealthy
	BackendFailures     int64   `json:"backend_failures"`     // times agent reported its backend unhealthy
}

// HardwareSnapshot holds the latest hardware reading pushed by an agent via heartbeat.
// Stored under hardwareSnapshot:{peerID} in memDB.
// GPU slice is empty for CPU-only agents.
type HardwareSnapshot struct {
	GPUs      []GPUMetric  `json:"gpu"`
	CPU       CPUMetric    `json:"cpu"`
	Memory    MemoryMetric `json:"memory"`
	Timestamp int64        `json:"timestamp"`
}

// GPUMetric holds metrics for a single GPU device.
type GPUMetric struct {
	Index          int     `json:"index"`
	UtilPercent    float64 `json:"util_percent"`
	VRAMUsedBytes  int64   `json:"vram_used_bytes"`
	VRAMFreeBytes  int64   `json:"vram_free_bytes"`
	VRAMTotalBytes int64   `json:"vram_total_bytes"`
	TemperatureC   float64 `json:"temperature_c"`
	PowerWatts     float64 `json:"power_watts"`
}

// CPUMetric holds node-level CPU utilization.
type CPUMetric struct {
	UsagePercent float64 `json:"usage_percent"`
}

// MemoryMetric holds node-level system memory metrics.
type MemoryMetric struct {
	UsedPercent    float64 `json:"used_percent"`
	AvailableBytes int64   `json:"available_bytes"`
	TotalBytes     int64   `json:"total_bytes"`
}

// BackendMetrics holds the latest engine-specific metrics scraped from the backend
// by the agent's fast poller and pushed to the router inside every heartbeat.
// Stored under enginePunctual:{peerID} in memDB.
//
// All metric fields use pointer types: nil means "this engine does not expose this
// metric", which prevents false-zero Prometheus series on the router side.
type BackendMetrics struct {
	// KVCacheUtilization is the fraction of the pre-allocated GPU KV-cache in use (0.0–1.0).
	// Source: vllm:kv_cache_usage_perc. Near 1.0 → preemptions imminent → route away.
	KVCacheUtilization *float64 `json:"kv_cache_utilization,omitempty"`

	// KVCapacityTokens is the engine's KV-cache size in tokens: how many tokens
	// of context the replica can hold at once. The router derives the
	// occupancy budget (B2) from it when a policy sets no admit_budget_tokens.
	// Source: vllm:cache_config_info (num_gpu_blocks × block_size) or
	// sglang:max_total_num_tokens. Nil when the engine does not report it.
	KVCapacityTokens *float64 `json:"kv_capacity_tokens,omitempty"`

	// RunningRequests is the number of requests currently being processed by the engine.
	// Source: vllm:num_requests_running.
	RunningRequests *float64 `json:"running_requests,omitempty"`

	// WaitingRequests is the number of requests queued in the engine scheduler.
	// Source: vllm:num_requests_waiting. Non-zero → scheduler saturated → route away.
	WaitingRequests *float64 `json:"waiting_requests,omitempty"`

	// PreemptionsTotal is the cumulative count of requests preempted by the engine.
	// Source: vllm:num_preemptions_total. Use rate() in Prometheus to detect cache thrashing.
	PreemptionsTotal *float64 `json:"preemptions_total,omitempty"`

	// AvgTTFTSeconds is the average time-to-first-token in seconds over the
	// agent's last EngineWindow (from the engine's TTFT histogram sum/count,
	// differenced between the window's first and last scrape). Nil when no
	// request reached its first token in the window: a replica that was slow
	// once is not judged on it after it recovered.
	AvgTTFTSeconds *float64 `json:"avg_ttft_seconds,omitempty"`

	// P90TTFTSeconds is the 90th-percentile time-to-first-token in seconds
	// over the same window, interpolated from the window's bucket counts. Nil
	// when no request reached its first token in the window.
	//
	// Kept as a scalar field (rather than deriving from TTFTHistogram at query time)
	// because the routing policy evaluator reads this value synchronously from the
	// in-process snapshot at route-decision time.
	P90TTFTSeconds *float64 `json:"p90_ttft_seconds,omitempty"`

	// AvgITLSeconds is the average inter-token latency in seconds over the
	// agent's last EngineWindow, like AvgTTFTSeconds. Nil when no token was
	// generated in the window.
	AvgITLSeconds *float64 `json:"avg_itl_seconds,omitempty"`

	// P90ITLSeconds is the 90th-percentile inter-token latency in seconds
	// over the same window.
	P90ITLSeconds *float64 `json:"p90_itl_seconds,omitempty"`

	// DecodeStepSeconds is the time one decode step took over the agent's
	// last EngineWindow: decode seconds over decode tokens (every request,
	// streamed or not), else the windowed average inter-token latency. Nil
	// when nothing was decoded in the window.
	DecodeStepSeconds *float64 `json:"decode_step_seconds,omitempty"`

	// DecodeSamples is the number of decode tokens DecodeStepSeconds covers
	// (its weight when the router pools replicas).
	DecodeSamples float64 `json:"decode_samples,omitempty"`

	// PrefillTokensPerSecond is the engine's prefill speed over the agent's
	// last EngineWindow: prompt tokens it computed (cache hits excluded)
	// divided by the time requests spent in prefill. Nil when the engine does
	// not expose both counters, or no request was prefilled in the window.
	PrefillTokensPerSecond *float64 `json:"prefill_tokens_per_second,omitempty"`

	// PrefillSeconds is the prefill time PrefillTokensPerSecond covers: its
	// weight when the router pools replicas, so a burst of short prompts
	// (where a fixed per-request cost dominates) does not outweigh the time
	// spent on long ones.
	PrefillSeconds float64 `json:"prefill_seconds,omitempty"`

	// PrefillComputedTokensTotal and PrefillSecondsTotal are the engine's
	// cumulative counters behind PrefillTokensPerSecond (prompt tokens
	// computed, seconds spent in prefill), read by the agent's window. Not
	// sent to the router.
	PrefillComputedTokensTotal *float64 `json:"-"`
	PrefillSecondsTotal        *float64 `json:"-"`
	PrefillRequestsTotal       *float64 `json:"-"`

	// PredictedTokensPerSecond is the token generation throughput in tokens/sec,
	// measured over the last second. Source: llamacpp:predicted_tokens_seconds (llama.cpp only).
	// Nil for engines that do not expose this gauge.
	PredictedTokensPerSecond *float64 `json:"predicted_tokens_per_second,omitempty"`

	// PromptTokensPerSecond is the prompt ingestion throughput in tokens/sec,
	// measured over the last second. Source: llamacpp:prompt_tokens_seconds (llama.cpp only).
	// Nil for engines that do not expose this gauge.
	PromptTokensPerSecond *float64 `json:"prompt_tokens_per_second,omitempty"`

	// TTFTHistogram is the raw time-to-first-token histogram snapshot from the
	// engine. Re-exported by the router via a custom Prometheus collector as
	// hivenet_agent_engine_ttft_seconds_{bucket,sum,count}. Enables correct
	// fleet-wide percentile aggregation (histogram_quantile on the sum of rates)
	// and heatmap visualisation — neither of which is possible with scalar gauges.
	TTFTHistogram *HistogramSnapshot `json:"ttft_histogram,omitempty"`

	// ITLHistogram is the raw inter-token latency histogram snapshot.
	// Re-exported as hivenet_agent_engine_itl_seconds_{bucket,sum,count}.
	ITLHistogram *HistogramSnapshot `json:"itl_histogram,omitempty"`

	// PromptTokensHistogram is the per-request prompt-length histogram (in tokens).
	// Re-exported as hivenet_agent_engine_request_prompt_tokens_{bucket,sum,count}.
	// Drives the workload-shape heatmap on the Inference Engine dashboard.
	PromptTokensHistogram *HistogramSnapshot `json:"prompt_tokens_histogram,omitempty"`

	// GenerationTokensHistogram is the per-request generation-length histogram (in tokens).
	// Re-exported as hivenet_agent_engine_request_generation_tokens_{bucket,sum,count}.
	GenerationTokensHistogram *HistogramSnapshot `json:"generation_tokens_histogram,omitempty"`

	// DecodeTimeHistogram is the per-request decode-phase duration histogram
	// (seconds): first token to last token, excluding prefill. Source:
	// vllm:request_decode_time_seconds (vLLM only). Re-exported as
	// hivenet_agent_engine_request_decode_time_seconds_{bucket,sum,count}; its
	// _sum, paired with the generation-tokens histogram's _sum, gives a
	// deployment's measured output speed (decode tokens / decode seconds).
	DecodeTimeHistogram *HistogramSnapshot `json:"decode_time_histogram,omitempty"`

	// DecodeTokensTotal is the engine's cumulative count of tokens produced in
	// the decode phase — every generated token except the first one, which
	// prefill produces — since the engine last restarted. Each engine computes
	// it from its own metrics: vLLM from generation tokens minus one per
	// request, SGLang from generation_tokens_total minus num_requests_total,
	// llama.cpp from tokens_predicted_total. Re-exported as
	// hivenet_agent_engine_decode_tokens_total; with DecodeSecondsTotal it
	// yields rate(tokens) / rate(seconds), the deployment's measured output
	// speed on every engine.
	DecodeTokensTotal *float64 `json:"decode_tokens_total,omitempty"`

	// DecodeSecondsTotal is the engine's cumulative seconds spent in the
	// decode phase (first token to last token, excluding prefill) since it
	// last restarted. Sources: vLLM request_decode_time_seconds sum, SGLang
	// e2e sum minus TTFT sum, llama.cpp tokens_predicted_seconds_total.
	// Re-exported as hivenet_agent_engine_decode_seconds_total — the
	// denominator of the measured output speed.
	DecodeSecondsTotal *float64 `json:"decode_seconds_total,omitempty"`

	// FinishReasonCounts maps vLLM finished_reason label values (stop, length,
	// abort, etc.) to cumulative request counts observed on the engine since it
	// last restarted. The router computes deltas across snapshots and increments
	// hivenet_agent_engine_request_success_total{finished_reason=...}. Pod
	// restarts are detected as a decrease (new < prev) and the new value is
	// treated as the post-restart delta.
	FinishReasonCounts map[string]uint64 `json:"finish_reason_counts,omitempty"`
}

// HistogramBucket is a single cumulative bucket point from a Prometheus-style
// histogram. Le is the upper bound (math.Inf(1) is allowed and represents the
// +Inf catch-all bucket). Count is the cumulative observation count up to and
// including that bound.
type HistogramBucket struct {
	Le    float64 `json:"le"`
	Count uint64  `json:"count"`
}

// HistogramSnapshot captures the full state of a Prometheus-style histogram
// at a single point in time. It is designed to be shipped from the agent to
// the router in heartbeat / routing-signal payloads and re-exported as a
// Prometheus histogram via prometheus.NewConstHistogram.
//
// Buckets must be sorted by Le ascending and should include the +Inf bucket
// (whose Count equals the total observation count). Sum and Count redundantly
// mirror what _sum and _count scalars would emit, kept for ConstHistogram
// construction and for engines that expose sum/count but no buckets.
type HistogramSnapshot struct {
	Buckets []HistogramBucket `json:"buckets,omitempty"`
	Sum     float64           `json:"sum"`
	Count   uint64            `json:"count"`
}
