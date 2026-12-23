// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"hivenet_router/internal/admission"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/billing"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/policy"
	"hivenet_router/internal/redirect"
	"hivenet_router/internal/semantic"
	"hivenet_router/internal/storage"
	"hivenet_router/internal/tokenizer"
	"hivenet_router/internal/wake"

	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// headerRateLimitRemainingTokens is the response header carrying the tenant's
// remaining daily token budget (TPD quota).
const headerRateLimitRemainingTokens = "X-RateLimit-Remaining-Tokens"

// headerRateLimitRemainingRequests is the response header carrying the
// tenant's remaining per-minute request budget (RPM quota).
const headerRateLimitRemainingRequests = "X-RateLimit-Remaining-Requests"

// AgentMetadataView holds immutable identity fields for an agent.
type AgentMetadataView struct {
	Model         string   `json:"model"`
	Engine        string   `json:"engine"`
	EngineVersion string   `json:"engine_version,omitempty"`
	Region        string   `json:"region,omitempty"`
	Organization  string   `json:"organization,omitempty"`
	Machine       string   `json:"machine,omitempty"`
	Capacity      int      `json:"capacity"`
	Tags          []string `json:"tags,omitempty"`
	HideLLM       bool     `json:"hide_llm,omitempty"`
	LLMPrettyName string   `json:"llm_pretty_name,omitempty"`
	LLMInfo       string   `json:"llm_info,omitempty"`
	Capability    string   `json:"capability,omitempty"`
	GPUModel      string   `json:"gpu_model,omitempty"`
	// Opaque correlation IDs an agent may report about itself, echoed back so
	// an external orchestrator can join a routing-table row to whatever it
	// scheduled. Both are empty unless the agent was given them.
	DeploymentID string `json:"deployment_id,omitempty"`
	ReplicaID    string `json:"replica_id,omitempty"`
}

// AgentStatusView holds live connection and health state for an agent.
type AgentStatusView struct {
	Healthy             bool      `json:"healthy"`
	BackendHealthy      bool      `json:"backend_healthy"`
	ActiveRequests      int       `json:"active_requests"`
	CapacityUtilization float64   `json:"capacity_utilization"`
	LastSeen            time.Time `json:"last_seen"`
}

// AgentUniversalView holds engine-agnostic lifetime counters and latency
// (matching hivenet_agent_* Prometheus metrics).
type AgentUniversalView struct {
	SuccessfulRequestsTotal int64    `json:"successful_requests_total"`
	FailedRequestsTotal     int64    `json:"failed_requests_total"`
	SuccessRate             float64  `json:"success_rate"`
	InputTokensTotal        int64    `json:"input_tokens_total"`
	OutputTokensTotal       int64    `json:"output_tokens_total"`
	RejectedRequestsTotal   int64    `json:"rejected_requests_total"`
	DisconnectionsTotal     int64    `json:"disconnections_total"`
	AgentFailuresTotal      int64    `json:"agent_failures_total"`
	BackendFailuresTotal    int64    `json:"backend_failures_total"`
	SRTTMs                  *float64 `json:"srtt_ms,omitempty"`
	RTTVARMs                *float64 `json:"rttvar_ms,omitempty"`
	LatencyState            string   `json:"latency_state"` // "KNOWN" | "UNKNOWN"
}

// AgentEngineView holds real-time engine backend metrics
// (matching hivenet_agent_engine_* Prometheus metrics).
// Nil when no engine snapshot has been received yet (e.g. Ollama/custom engines).
type AgentEngineView struct {
	KVCacheUtilization *float64 `json:"kv_cache_utilization,omitempty"`
	RunningRequests    *float64 `json:"running_requests,omitempty"`
	WaitingRequests    *float64 `json:"waiting_requests,omitempty"`
	PreemptionsTotal   *float64 `json:"preemptions_total,omitempty"`
	AvgTTFTSeconds     *float64 `json:"avg_ttft_seconds,omitempty"`
	P90TTFTSeconds     *float64 `json:"p90_ttft_seconds,omitempty"`
	AvgITLSeconds      *float64 `json:"avg_itl_seconds,omitempty"`
	P90ITLSeconds      *float64 `json:"p90_itl_seconds,omitempty"`
}

// AgentHardwareView mirrors domain.HardwareSnapshot but uses time.Time for the
// timestamp so the API response is human-readable (RFC3339) instead of a raw
// Unix epoch integer.
type AgentHardwareView struct {
	GPUs      []domain.GPUMetric  `json:"gpu,omitempty"`
	CPU       domain.CPUMetric    `json:"cpu"`
	Memory    domain.MemoryMetric `json:"memory"`
	Timestamp time.Time           `json:"timestamp"`
}

// AgentView is the per-agent snapshot returned by GET /v1/agents.
// Fields are grouped into sections that mirror the Prometheus metric namespaces.
type AgentView struct {
	PeerID    string             `json:"peer_id"`
	Metadata  AgentMetadataView  `json:"metadata"`
	Status    AgentStatusView    `json:"status"`
	Universal AgentUniversalView `json:"universal"`
	// Engine is omitted entirely for agents that don't expose engine metrics.
	Engine *AgentEngineView `json:"engine,omitempty"`
	// Hardware is omitted until the first snapshot arrives (agent startup window).
	Hardware *AgentHardwareView `json:"hardware,omitempty"`
}

// MetricContext carries the per-request tenant identity labels passed to metric
// callbacks. Using a struct instead of positional strings prevents mis-ordering
// at call sites and lets future label additions extend the struct without
// changing every callback signature.
type MetricContext struct {
	TenantID     string
	KeyID        string
	DeploymentID string
	Model        string
	Phase        string // non-empty only for token-limited callbacks ("input", "output")
}

// RoutingTableProvider is implemented by the router and supplies a live
// snapshot of all registered agents for the GET /v1/agents endpoint.
type RoutingTableProvider interface {
	GetRoutingTable() []AgentView
}

// RegistrationFeed is implemented by the router and exposes a live SSE-friendly
// stream of agent-registration deltas. Each call to SubscribeRegistration
// returns a fresh channel + a cancel function the caller MUST invoke
// (typically as a deferred call once the HTTP request ends).
//
// The channel is buffered; events that overflow on a slow consumer are dropped
// rather than blocking the registry path. A dropped event is a temporary view
// gap, not a lost state: consumers are expected to reconcile against the
// routing table periodically, which repairs it.
type RegistrationFeed interface {
	SubscribeRegistration() (<-chan domain.RegistrationEvent, func())
}

// Handlers contains all dependencies required by HTTP handlers.
// This struct is injected into the API server and reused across requests.
type Handlers struct {

	// forceClosedAt is the time (unix nanoseconds) this server's Shutdown
	// force-closed the remaining connections, 0 until then. A request whose
	// context ended at or after it was cut by the shutdown; one that ended
	// earlier, during the grace, was a client leaving. It belongs to the
	// server, not to the process: several routers in one process (tests)
	// must not read each other's shutdown.
	forceClosedAt atomic.Int64

	// storage provides access to routing and agent state.
	// It is an interface, allowing different implementations (in-memory, DB, etc.).
	storage storage.RoutingStorage

	// executor holds the active routing policy and exposes GetPolicy/SetPolicy.
	// Used by the /admin/policy endpoints.
	executor *policy.Executor

	// routingTable provides a live snapshot of the routing table for GET /v1/agents.
	routingTable RoutingTableProvider

	// requestQueue is a buffered channel used to enqueue incoming requests.
	// Worker goroutines consume from this channel and process requests.
	requestQueue chan *domain.PendingRequest

	// timeout defines how long a request may run before failing.
	timeout time.Duration

	// policyReloadObserver is called after each policy reload attempt.
	// trigger is "api" or "sighup"; result is "success" or "error".
	// May be nil when metrics are not configured.
	policyReloadObserver func(trigger, result string)

	// limiter enforces per-key token budgets. The input check (AllowInputTokens)
	// runs here after the request body is parsed; the output check runs in the processor.
	// May be nil when auth is disabled.
	limiter auth.RateLimiter

	// onTokenLimited is called when AllowInputTokens denies a request.
	// Used to increment the Prometheus counters (token_limited_total and requests_failed_total)
	// without importing the metrics package directly.
	// May be nil.
	onTokenLimited func(MetricContext)

	// keyPushRejected is called when an admin key push (endpoint "upsert" or
	// "replace") is refused for an invalid entry. May be nil.
	keyPushRejected func(endpoint string)

	// onRequestReceived is called at handler entry (after auth) with the tenant, key, and deployment IDs.
	// Used to update the last-request timestamp metric. May be nil.
	onRequestReceived func(MetricContext)

	// onRequestComplete is called when a successful agent response is returned.
	// Receives tenant context and end-to-end duration in seconds. May be nil.
	onRequestComplete func(MetricContext, float64)

	// onRequestDuration is called when a request completes (success path) with
	// tenant, agent, model, status code, and duration. May be nil.
	onRequestDuration func(tenantID, peerID, model, statusCode string, durationSeconds float64)

	// keyRegistry is the mutable in-memory API key registry (DynamicKeyProvider).
	// Nil when running in static-key or no-auth mode.
	keyRegistry *auth.DynamicKeyProvider

	// resetMetrics clears all persisted lifetime per-agent counters (disk, memory,
	// and Prometheus series) for POST /admin/metrics/reset. Wired to
	// UniversalCounterStore.ResetAll via a callback to avoid importing the metrics
	// package here. May be nil when no counter store is configured.
	resetMetrics func() error

	// healthyAgentCount reports the number of currently healthy agents serving
	// the given model. Used by per-model quota admission to compute the
	// effective per-minute ceiling as requests_per_minute_per_replica × replicas
	// and to detect the "no live backends" case (skip quota, let routing surface
	// the real error). Set by the router; nil-safe for tests that exercise the
	// legacy flat path.
	healthyAgentCount func(model string) int

	// healthyInScope counts the healthy agents serving a model whose declared
	// country is inside a scope (SetHealthyInScope); nil = healthyAgentCount.
	healthyInScope func(model string, scope domain.Scope) int

	// pools sizes the admission gates per pool (SetPoolSignals); zero
	// value = per model, as before pools existed.
	pools PoolSignals

	// registrationFeed is the live agent-registration change feed the SSE
	// handler on /admin/registration-stream consumes. Nil-safe: the handler
	// returns 501 when no feed is wired (e.g. tests).
	registrationFeed RegistrationFeed
	// demandFeed serves GET /admin/demand-stream; nil when hold at zero is
	// disabled (the handler answers 501).
	demandFeed DemandFeed
	// drain is the server's shutdown state (StartDrain).
	drain drainState
	// recheck re-checks the caller of a long-lived admin stream
	// (SetAdminStreamRecheck).
	recheck adminRecheck

	// admission enforces the per-model KV-occupancy admit budget before a request
	// is queued. Nil disables the gate (e.g. tests, or when no policy declares a
	// budget). Reservations it hands out are released on every request exit path.
	admission *admission.Controller

	// enginePressure returns the aggregate live engine KV-cache utilization and
	// waiting-request count for a model (each nil when no healthy agent reports
	// it), driving the front-door shed gate. Nil disables the gate (e.g. tests).
	enginePressure func(model string) (kvUtil, waiting *float64)

	// engineKVCapacity returns the summed KV-cache size, in tokens, that the
	// healthy agents serving a model report. A policy without
	// admit_budget_tokens takes its occupancy budget (B2) from it. Nil or 0
	// leaves the budget to the policy (SetEngineKVCapacity).
	engineKVCapacity func(model string) int

	// defaultMaxInflight bounds requests in flight per healthy replica of a
	// model with no occupancy budget (SetDefaultMaxInflight). 0 disables it.
	defaultMaxInflight int

	// keyAdmission enforces the serverless per-key occupancy share — a per-key
	// token-weighted in-flight budget parallel to the global one. Nil disables it.
	keyAdmission *admission.Controller

	// minuteLimiter enforces the serverless per-key tokens-per-minute caps
	// (ITPM/OTPM). Nil disables them.
	minuteLimiter *auth.MinuteRateLimiter

	// onAdmissionReject is called when an admission gate rejects a request, with
	// the gate/reason (b1, b2, b3, b4_occupancy, b4_itpm, b4_otpm, b4_rpm)
	// and model.
	// Wired to the admission-rejections counter. Nil-safe.
	onAdmissionReject func(reason, model string)

	// estimator produces the per-model learned prompt-token estimate used by the
	// admission gates, and learns from each backend usage report. Nil falls back
	// to the legacy len/4 estimate (tests).
	estimator *tokenizer.Estimator
	// imageEstimator estimates the prompt tokens of a request's images, learned
	// per model; nil counts images as nothing. onImageEstimate is told the
	// ratio of the backend's image tokens to the estimate (SetImageEstimator).
	imageEstimator  *tokenizer.ImageEstimator
	onImageEstimate func(model string, ratio float64)

	// resolver turns a semantic alias (e.g. "auto") into a concrete model; see
	// AliasMiddleware. Always non-nil; inert unless a policy document declares
	// an alias. decisionLog (optional, nil = off) records every decision.
	resolver         *semantic.Resolver
	decisionLog      *semantic.DecisionLog
	semanticObserver SemanticObserver // metrics hook, nil = off

	// redirect answers 307 to a sibling site for a model with no healthy
	// agent here; nil (the default) disables cross-site redirects. See
	// RedirectTarget, RedirectDecision and SetRedirect.
	redirect *redirect.Redirector

	// wake holds requests for a model that is scaled to zero here until it
	// wakes; nil (the default) disables holding. See WakeHold and SetWake.
	wake    *wake.Holder
	wakeCfg WakeConfig
	// isolation holds the tenant-isolation switches (see SetIsolation).
	isolation Isolation

	// waitingFor says what the router still waits for before /ready answers
	// 200, "" for nothing (SetReadiness; nil = no such condition).
	waitingFor func() string

	// billing is the billing service client; nil = billing off.
	billing *billing.Gate

	// policyKeyCheck runs the cross-config admission invariants of a policy
	// pushed through the admin API against the API keys in force
	// (SetPolicyKeyCheck); nil = no check.
	policyKeyCheck func([]*policy.Policy) error
}

// NewHandlers initializes a Handlers instance with all required dependencies.
// policyReloadObserver, limiter, onTokenLimited, keyRegistry,
// and healthyAgentCount may be nil (the per-model quota path falls back to the
// legacy flat shape when healthyAgentCount is nil).
func NewHandlers(
	storage storage.RoutingStorage,
	routingTable RoutingTableProvider,
	requestQueue chan *domain.PendingRequest,
	timeout time.Duration,
	executor *policy.Executor,
	policyReloadObserver func(trigger, result string),
	limiter auth.RateLimiter,
	onTokenLimited func(MetricContext),
	onRequestReceived func(MetricContext),
	onRequestComplete func(MetricContext, float64),
	onRequestDuration func(tenantID, peerID, model, statusCode string, durationSeconds float64),
	keyRegistry *auth.DynamicKeyProvider,
	resetMetrics func() error,
	healthyAgentCount func(model string) int,
	registrationFeed RegistrationFeed,
	admissionController *admission.Controller,
	enginePressure func(model string) (kvUtil, waiting *float64),
	keyAdmission *admission.Controller,
	minuteLimiter *auth.MinuteRateLimiter,
	onAdmissionReject func(reason, model string),
	estimator *tokenizer.Estimator,
) *Handlers {
	return &Handlers{
		storage:              storage,
		routingTable:         routingTable,
		requestQueue:         requestQueue,
		timeout:              timeout,
		executor:             executor,
		policyReloadObserver: policyReloadObserver,
		limiter:              limiter,
		onTokenLimited:       onTokenLimited,
		onRequestReceived:    onRequestReceived,
		onRequestComplete:    onRequestComplete,
		onRequestDuration:    onRequestDuration,
		keyRegistry:          keyRegistry,
		resetMetrics:         resetMetrics,
		healthyAgentCount:    healthyAgentCount,
		registrationFeed:     registrationFeed,
		admission:            admissionController,
		enginePressure:       enginePressure,
		keyAdmission:         keyAdmission,
		minuteLimiter:        minuteLimiter,
		onAdmissionReject:    onAdmissionReject,
		estimator:            estimator,
		resolver:             semantic.NewResolver(nil),
	}
}

// fireAdmissionReject reports an admission-gate rejection by reason and model.
func (h *Handlers) fireAdmissionReject(reason, model string) {
	if h.onAdmissionReject != nil {
		h.onAdmissionReject(reason, model)
	}
}

// Liveness is the public health probe — always returns 200 as long as the
// router process is running. Intended for load balancer health checks,
// Kubernetes liveness/readiness probes, and uptime monitors.
// It intentionally exposes no operational data.
func (h *Handlers) Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// AdminHealth returns the full operational status of the router:
// agent count, healthy count, queue depth, and per-agent metadata.
// Protected by adminAuth middleware — registered under /admin/health.
func (h *Handlers) AdminHealth(c *gin.Context) {

	// Retrieve all registered agents from storage.
	agents, err := h.storage.ListAgents()
	if err != nil {
		log.Errorf("AdminHealth: failed to list agents: %v", err)
		writeRouterError(c, http.StatusInternalServerError, domain.ErrCodeBackendError, "internal server error", domain.SourceRouter)
		return
	}

	// Count healthy agents and build per-agent metadata list.
	healthyCount := 0
	agentList := make([]map[string]any, 0, len(agents))
	for _, agent := range agents {
		if agent.IsHealthy {
			healthyCount++
		}
		agentList = append(agentList, map[string]any{
			"peer_id":    agent.PeerID,
			"model":      agent.Model,
			"engine":     agent.Metadata.Engine,
			"version":    agent.Metadata.Version,
			"capacity":   agent.Capacity,
			"region":     agent.Region,
			"is_healthy": agent.IsHealthy,
			"last_seen":  agent.LastSeen.Unix(),
		})
	}

	queueLen := len(h.requestQueue)
	status := "healthy"
	if healthyCount == 0 {
		status = "degraded"
	}

	c.JSON(http.StatusOK, gin.H{
		"status":         status,
		"total_agents":   len(agents),
		"healthy_agents": healthyCount,
		"queue_length":   queueLen,
		"timestamp":      time.Now().Unix(),
		"agents":         agentList,
	})
}

// Passthrough is the generic, allowlisted inference handler for the OpenAI
// (/v1/chat/completions) and Anthropic (/v1/messages) dialects. It routes by the
// top-level "model" field and forwards the ORIGINAL request bytes to a healthy
// "llm" agent at the SAME path, so the backend's native endpoint answers without
// schema translation. The input estimate covers OpenAI message text and the
// Anthropic top-level "system" prompt, learns each model's tokens-per-byte ratio
// from backend usage, and is trued up against the exact prompt_tokens on
// completion; image token cost is not byte-estimable and is bounded by the image
// cap instead.
func (h *Handlers) Passthrough(c *gin.Context) {
	m := reqMeta{start: time.Now()}

	// Allowlist gate — the public security boundary. Any path not explicitly
	// listed is rejected here and never reaches an agent. See passthroughAllowlist.
	path := c.Request.URL.Path
	if !passthroughAllowlist[path] {
		writeRouterError(c, http.StatusNotFound, domain.ErrCodeRequestInvalid, "unsupported endpoint", domain.SourceRouter)
		return
	}

	var req domain.ChatRequest
	if !h.parsePassthroughRequest(c, &req) {
		return
	}
	if !h.authorizeModel(c, req.Model) {
		return
	}
	// Compute the input estimates once, so B1, the occupancy reservation, the
	// per-key ITPM charge, and the later true-up all see the same values — the
	// shared estimators can shift between calls as other requests complete.
	// Three of them: the text alone for B1, which rejects and so must not
	// count the images' estimate (the engine decides on those); text plus the
	// images' point estimate for the token quotas; text plus the images' upper
	// bound for the occupancy budget, which must not oversubscribe the KV.
	textEstimate := h.estimatePromptTokens(&req)
	_, keyID, _ := callerIDs(c)
	imagePoint, imageUpper := h.estimateImageTokens(&req, keyID)
	inputEstimate := textEstimate + imagePoint
	reserveEstimate := textEstimate + imageUpper
	// /v1/messages/count_tokens is a stateless tokenizer lookup: it holds no KV
	// cache and generates nothing, so charging it against the occupancy budget,
	// the per-key token buckets, or the daily token budget would double-bill
	// every client that counts before it sends (Claude Code does exactly that).
	// It skips the admission gates and the token quotas and is guarded by the
	// per-key RPM flood limit alone.
	countOnly := path == "/v1/messages/count_tokens"
	if !countOnly {
		c.Set(auditKeyKind, kindChat)
	}
	var reservation admission.Reservations
	// The request timeout counts from here, so a wait for room in the
	// occupancy budget is part of it. A request released by a wake already
	// waited for room within its hold budget: its timeout starts once it is
	// admitted.
	deadlineFrom := m.start
	if !countOnly {
		if !h.enforceRequestCaps(c, &req, textEstimate) {
			return
		}
		if !h.enforceShedPressure(c, req.Model) {
			return
		}
		// Occupancy admit budget. The reservation is released on every exit path
		// below via this single defer — success, error, timeout, disconnect, and
		// the daily-budget reject that may follow — so a slot is never leaked.
		var admitted bool
		reservation, admitted = h.enforceOccupancyBudget(c, &req, reserveEstimate)
		if !admitted {
			return
		}
		if _, released := c.Get(ctxKeyHoldDeadline); released {
			deadlineFrom = time.Now()
		}
	}
	defer reservation.Release()

	m.requestID = requestIDFrom(c)
	m.tenantID, m.keyID, m.deploymentID = callerIDs(c)
	m.tpd, m.quotaModel = quotaBudgetFromContext(c)
	m.tenantTPD = quotaLimitsFromContext(c).TenantTokensPerDay

	// Record last-seen timestamp for the tenant (every authenticated request).
	if h.onRequestReceived != nil {
		h.onRequestReceived(MetricContext{TenantID: m.tenantID, KeyID: m.keyID, DeploymentID: m.deploymentID})
	}

	// Billing admitted the request in BillingAdmit (before any wake or
	// reservation) and ends its ticket after the response; the prompt
	// estimate is known only now.
	billed := billingTicket(c)
	billed.AddInput(inputEstimate)

	// Per-key rate caps before the daily-budget charge: reserveInputBudget
	// deducts daily tokens, so charging it only after the cheaper per-minute
	// caps means a rate rejection never spends a tenant's daily budget.
	if !countOnly && !h.enforcePerKeyRates(c, &req, m, inputEstimate) {
		return
	}
	// count_tokens is also exempt from the daily token budget: it generates
	// nothing, and a count-then-send client would otherwise pay for every
	// prompt twice (once counted, once sent).
	var hold domain.TokenHold
	heldInput := 0
	if !countOnly {
		ok, held, n := h.reserveInputBudget(c, &req, m, inputEstimate)
		if !ok {
			return
		}
		hold, heldInput = held, n
	}
	// The processor settles the hold with the tokens used; every other way
	// out (an error, a timeout, a client that left) frees it. After a settle
	// the release does nothing.
	defer func() {
		if hold != nil {
			hold.Release()
		}
	}()
	if !captureRawBody(c, &req, m.requestID) {
		return
	}

	pending := domain.NewPendingRequest(m.requestID, &req, h.timeout)
	pending.Deadline = deadlineFrom.Add(h.timeout)
	pending.Ctx = c.Request.Context()
	pending.TenantID = m.tenantID
	pending.KeyID = m.keyID
	pending.DeploymentID = m.deploymentID
	pending.TokensPerDay = m.tpd
	pending.TenantTokensPerDay = m.tenantTPD
	pending.QuotaModel = m.quotaModel
	pending.Capability = domain.CapabilityLLM
	setRoutingStrategy(c, pending)
	pending.Scope = requestScope(c)
	pending.Pool = requestPool(c)
	pending.ExternalFallback = requestExternalFallback(c)
	pending.Path = path                           // forward to the backend's native endpoint at this path
	pending.EstimatedInputTokens = inputEstimate  // same value ITPM was charged, for its true-up
	pending.ReservedInputTokens = reserveEstimate // what the occupancy reservation was charged, for its true-up
	pending.EstimatedImageTokens = imagePoint
	pending.DailyHold = hold // the daily budgets' hold, settled after the response
	pending.HeldInputTokens = heldInput
	if len(reservation) > 0 {
		pending.Reservation = reservation // processor grows it as undeclared output streams
	}
	if billed != nil {
		pending.Usage = billed // processor reports streamed output; billing may cut it
	}

	if !h.enqueueRequest(c, pending, m.requestID, req.Model) {
		return
	}
	h.awaitResponse(c, pending, &req, m)
}

// reqMeta bundles the request-scoped identifiers and budget shared across the
// Passthrough pipeline so the helpers below avoid long parameter lists.
//
// quotaModel selects the limiter bucket: empty for flat keys (one bucket per
// key), non-empty for per-model keys (one bucket per (key, model)). Stashed by
// QuotaMiddleware so the handler does not redo the resolution. tenantTPD is
// the daily budget of the key's tenant.
type reqMeta struct {
	requestID    string
	tenantID     string
	keyID        string
	deploymentID string
	tpd          int
	tenantTPD    int
	quotaModel   string
	start        time.Time
}

// budget names the daily token budgets this request is charged to.
func (m reqMeta) budget() auth.DailyBudget {
	return auth.DailyBudget{TenantID: m.tenantID, KeyID: m.keyID, Model: m.quotaModel,
		KeyTokensPerDay: m.tpd, TenantTokensPerDay: m.tenantTPD}
}

// parsePassthroughRequest binds the JSON body, validates the model field, and
// records it for the audit log. Returns false (after writing the error) on any
// validation failure.
func (h *Handlers) parsePassthroughRequest(c *gin.Context, req *domain.ChatRequest) bool {
	// ShouldBindBodyWith allows body re-reading if middleware already cached it.
	if err := c.ShouldBindBodyWith(req, binding.JSON); err != nil {
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, "Invalid request: "+domain.DescribeDecodeError(err), domain.SourceRouter)
		return false
	}
	// Model must be non-empty and bounded to keep Prometheus label cardinality finite.
	if req.Model == "" {
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, "model field is required", domain.SourceRouter)
		return false
	}
	if why := modelNameProblem(req.Model); why != "" {
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, why, domain.SourceRouter)
		return false
	}
	// Set now so all later early returns carry the model in the audit log.
	c.Set(auditKeyModel, req.Model)
	return true
}

// Isolation holds the tenant-isolation switches for the client API. The zero
// value changes nothing.
type Isolation struct {
	// RequireModelAllowlist makes a key with no allowlist unable to call or
	// list any model (instead of every model). For shared multi-tenant
	// routers, where an unrestricted key would reach other customers' models.
	RequireModelAllowlist bool

	// HideAgentIdentity leaves out of GET /v1/models/:model what identifies
	// an agent (peer ID, organization, machine, version, last seen), so a
	// customer cannot map the fleet, including other customers' reserved
	// replicas. GET /admin/models/:model keeps the full list.
	HideAgentIdentity bool
}

// SetIsolation sets the tenant-isolation switches. Call before serving.
func (h *Handlers) SetIsolation(iso Isolation) { h.isolation = iso }

// SetReadiness makes /ready answer 503 with the reason fn returns, while it
// returns one. fn runs on every probe and must not block.
func (h *Handlers) SetReadiness(fn func() string) { h.waitingFor = fn }

// ModelACL refuses, with 403, a request for a model its key may not use,
// before it is charged any quota, wakes a model scaled to zero, is redirected
// or is queued. It runs after RedirectTarget and AliasMiddleware, so it sees
// the model the request will be served as (a redirect token's model, or the
// model an alias resolved to). A body without a model is left to the
// handler's 400. The handlers check again, so a route outside this chain is
// still refused.
func (h *Handlers) ModelACL() gin.HandlerFunc {
	return func(c *gin.Context) {
		model := peekModel(c)
		if why := modelNameProblem(model); why != "" {
			writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, why, domain.SourceRouter)
			c.Abort()
			return
		}
		if model != "" && !h.authorizeModel(c, model) {
			c.Abort()
			return
		}
		c.Next()
	}
}

// maxModelNameBytes bounds a model name: it labels metrics and audit lines.
const maxModelNameBytes = 256

// modelNameProblem says why a model name is refused, "" when it is fine: it
// is at most maxModelNameBytes and has no control character. The name is
// written in metrics, the audit log and log lines, where a newline would
// start a line of the client's making.
func modelNameProblem(model string) string {
	if len(model) > maxModelNameBytes {
		return "model name exceeds maximum length of 256 characters"
	}
	if strings.ContainsFunc(model, unicode.IsControl) {
		return "model name contains a control character"
	}
	return ""
}

// authorizeModel enforces the per-key model allowlist (allowedModels).
// Returns false (after writing 403) when the model is not permitted.
func (h *Handlers) authorizeModel(c *gin.Context, model string) bool {
	if h.modelAllowed(c, model) {
		return true
	}
	// The model name is the client's text and may be megabytes long: the
	// message is shown in logs and span status, so it does not repeat it.
	writeRouterError(c, http.StatusForbidden, domain.ErrCodeModelForbidden, "your API key does not have access to this model", domain.SourceRouter)
	return false
}

// modelAllowed reports whether the authenticated key may use model.
func (h *Handlers) modelAllowed(c *gin.Context, model string) bool {
	allowSet, unrestricted := h.allowedModels(c)
	if unrestricted {
		return true
	}
	_, ok := allowSet[model]
	return ok
}

// inputCapTolerance is how far the input estimate may exceed max_input_tokens
// before B1 rejects. It covers the estimator's worst realistic over-count (cold
// start assumes code density, ~1.6x English prose on gpt-oss's tokenizer), so
// B1 only fires on prompts that are over the limit whatever the tokenizer.
const inputCapTolerance = 1.5

// enforceRequestCaps applies the per-request hard caps declared by the model's
// policy: the estimated prompt must fit max_input_tokens and the image count
// must fit images_max. inputTokens is the same admission estimate B2 reserves
// (learned per-model ratio over message text, system prompt, and tool
// definitions), so B1's accuracy tracks B2's and an Anthropic system prompt or
// a tool-schema payload cannot slip under the cap. The two caps are
// complementary — the token cap bounds text, the image cap bounds image
// payloads (an image's token cost is invisible to a byte estimator, so counting
// images is how they are bounded; a textless image request therefore passes the
// token cap by design and is held only by images_max). Each caps the worst
// single request and returns a clean 400 input_too_long; aggregate load safety
// is a separate concern handled at admission, not here.
//
// The token cap rejects only when the estimate exceeds max_input_tokens by
// inputCapTolerance. The estimate is biased high on purpose (B2 must not
// under-reserve), but for B1 a high estimate is the harmful direction: it
// rejects prompts the model would accept. Between the cap and the tolerance the
// request is forwarded and the backend, which counts exactly, enforces its own
// context limit with context_length_exceeded.
//
// The governing policy is resolved per model (named override, else the global
// policy). A cap of zero is "unset" and disables that check, so the gate is a
// no-op when both caps are zero, or when no policy/executor is configured
// (tests). This gate never inspects or clamps max_tokens: the router applies no
// output limit anywhere.
func (h *Handlers) enforceRequestCaps(c *gin.Context, req *domain.ChatRequest, inputTokens int) bool {
	if h.executor == nil {
		return true
	}
	pol := h.executor.EffectivePolicy(req.Model)
	if pol == nil {
		return true
	}
	if pol.MaxInputTokens > 0 {
		if float64(inputTokens) > float64(pol.MaxInputTokens)*inputCapTolerance {
			h.fireAdmissionReject("b1", req.Model)
			writeRouterError(c, http.StatusBadRequest, domain.ErrCodeInputTooLong,
				fmt.Sprintf("input is an estimated %d tokens, well over the model limit of %d", inputTokens, pol.MaxInputTokens),
				domain.SourceRouter)
			return false
		}
	}
	if pol.ImagesMax > 0 {
		images := domain.CountImages(req.Messages)
		if images > pol.ImagesMax {
			h.fireAdmissionReject("b1", req.Model)
			writeRouterError(c, http.StatusBadRequest, domain.ErrCodeInputTooLong,
				fmt.Sprintf("request carries %d images, over the model limit of %d", images, pol.ImagesMax),
				domain.SourceRouter)
			return false
		}
	}
	return true
}

// healthyReplicas returns the pool-size multiplier for a model's per-replica
// admission limits: the number of healthy replicas serving it, floored at 1.
// The floor matters twice — with no healthy-count source wired (tests) the
// limits apply as-is, and with zero healthy replicas a bare multiply would zero
// the budget, which the controller reads as "no budget limit" (gate off) at the
// exact moment the pool is most fragile.
func (h *Handlers) healthyReplicas(c *gin.Context, model string) int {
	if n := h.poolHealthy(c, model); n > 1 {
		return n
	}
	return 1
}

// poolHealthy is the number of healthy agents serving model in the request's
// pool (the shared agents, or the ones reserved for its key), or of every
// agent of the model when no per-pool count is wired; 0 when no count is.
func (h *Handlers) poolHealthy(c *gin.Context, model string) int {
	if h.pools.Healthy != nil {
		return h.pools.Healthy(model, requestPool(c))
	}
	if h.healthyAgentCount == nil {
		return 0
	}
	return h.healthyAgentCount(model)
}

// agentReplicas is the number of healthy agents serving model, 0 when none
// (a model served only by a provider, or scaled to zero).
func (h *Handlers) agentReplicas(c *gin.Context, model string) int {
	return h.poolHealthy(c, model)
}

// enforceOccupancyBudget applies the KV-occupancy admit budget: the request is
// admitted only while the model's weighted in-flight token sum plus this
// request's footprint stays within admit_fraction × admit_budget_tokens, and the
// in-flight request count stays within max_inflight. admit_budget_tokens and
// max_inflight are PER-REPLICA numbers (what the benchmark certifies for one
// box), so both are scaled by the number of healthy replicas serving the model —
// the pool's capacity is the sum of its replicas', and holding N replicas to one
// replica's budget would waste (N−1)/N of it. Routing spreads the admitted load;
// a single hot replica is handled by the per-agent exclude_if gates and the B3
// shed, not by this counter. The footprint is the input estimate plus the
// declared max_tokens (reserved up front); an undeclared request reserves only
// its input and grows as output streams. Over budget, it parks briefly for
// capacity to free, then returns 429 concurrency_limit_exceeded with
// Retry-After.
//
// It returns the reservations (which the caller MUST release exactly once on
// every exit path) and whether the request was admitted. An empty slice with
// ok=true means the gate is inert for this model — nothing to release, nothing
// rejected. On a serverless replica it holds a second, per-key reservation for
// the key's occupancy share alongside the global budget.
func (h *Handlers) enforceOccupancyBudget(c *gin.Context, req *domain.ChatRequest, inputEstimate int) (admission.Reservations, bool) {
	var rs admission.Reservations
	if h.executor == nil {
		return rs, true
	}
	pol := h.executor.EffectivePolicy(req.Model)
	if pol == nil {
		return rs, true
	}
	declared := req.MaxCompletionTokens
	if declared == 0 {
		declared = req.MaxTokens
	}
	// A negative max_tokens is not a declaration (the backend will reject or
	// ignore it) — treat it as undeclared rather than letting it shrink the
	// charged footprint below the input estimate.
	if declared < 0 {
		declared = 0
	}
	// Declared output is reserved up front; an undeclared request reserves only
	// its input and grows live (grows=true), matching how the processor meters it.
	footprint := inputEstimate + declared
	grows := declared == 0

	// Scale the per-replica limits to the live pool size. Recomputed per request,
	// so the budget tracks replicas joining/leaving; a shrink only affects new
	// admissions (existing reservations release their recorded weight unchanged).
	pool := func() (int, int) {
		replicas := h.healthyReplicas(c, req.Model)
		budget := pol.AdmitBudgetTokens * replicas
		// Without admit_budget_tokens the budget is the KV capacity the
		// engines report for the healthy replicas.
		if budget == 0 && h.pools.KVCapacity != nil {
			budget = h.pools.KVCapacity(req.Model, requestPool(c))
		} else if budget == 0 && h.engineKVCapacity != nil {
			budget = h.engineKVCapacity(req.Model)
		}
		inflight := pol.MaxInflight * replicas
		// Nothing bounds this model (no policy budget, no KV size reported,
		// e.g. Ollama or llama.cpp): fall back to a per-replica request cap.
		// Only agents count: a model served by a provider alone is not held.
		if budget == 0 && inflight == 0 && h.defaultMaxInflight > 0 && h.agentReplicas(c, req.Model) > 0 {
			inflight = h.defaultMaxInflight * replicas
		}
		return budget, inflight
	}
	poolBudget, poolInflight := pool()

	// Global occupancy budget (all replicas).
	if h.admission != nil && (poolBudget > 0 || poolInflight > 0) {
		// Each pool has its own budget: a reserved pool's load never fills the
		// shared one, and the reverse.
		key := domain.PoolKey(req.Model, requestPool(c))
		var res *admission.Reservation
		// A request the overload spill may redirect waits only briefly for
		// room: with none, it goes to a sibling that has room instead of
		// waiting here. With no such sibling it waits as before.
		if h.mayOverloadSpill(c) {
			budget, inflight := pool()
			if res = h.admission.AdmitWithin(c.Request.Context(), key, footprint, grows, budget, inflight, spillProbe); res == nil && h.spillAtAdmission(c, req.Model) {
				return nil, false
			}
		}
		if res == nil {
			res = admitOccupancy(c, h.admission, key, footprint, grows, pool)
		}
		if res == nil {
			h.fireAdmissionReject("b2", req.Model)
			if !rejectReleased(c, req.Model) {
				c.Header("Retry-After", "1")
				writeRouterError(c, http.StatusTooManyRequests, domain.ErrCodeConcurrencyLimit,
					"server at capacity for this model, please retry", domain.SourceRouter)
			}
			return nil, false
		}
		rs = append(rs, res)
		// A request released by a wake may have waited while replicas joined.
		poolBudget, _ = pool()
	}

	// Per-key occupancy share (serverless replicas only): the key's in-flight
	// footprint must stay within max_occupancy_share × the pool budget — the same
	// replica-scaled pool the global gate admits against, so a share keeps meaning
	// "this fraction of what the pool can hold" as replicas come and go. This is
	// anti-abuse fairness, not box safety (the global budget above is), so the
	// shares are intentionally oversubscribed and no admit fraction is applied.
	// The key's own share, else the one its model's certified limits derive.
	if limits, ok := h.keyLimits(c, req.Model); ok && poolBudget > 0 && h.keyAdmission != nil {
		if share := limits.OccupancyShare; share > 0 {
			_, keyID, _ := callerIDs(c)
			budget := int(share * float64(poolBudget))
			// Never waits, even for a request released by a wake: it would
			// hold the global reservation taken above while it waits. Over
			// its share is the key's own limit, so the answer stays 429.
			res := h.keyAdmission.Admit(c.Request.Context(), keyID+"\x00"+req.Model, footprint, grows, budget, 0)
			if res == nil {
				rs.Release() // hand back the global reservation already taken
				h.fireAdmissionReject("b4_occupancy", req.Model)
				c.Header("Retry-After", "1")
				writeRouterError(c, http.StatusTooManyRequests, domain.ErrCodeRateLimitExceeded,
					"per-key occupancy share exceeded, please retry", domain.SourceRouter)
				return nil, false
			}
			rs = append(rs, res)
		}
	}
	return rs, true
}

// quotaLimitsFromContext returns the calling key's resolved quota limits, or a
// zero value when none were stashed (no auth). The serverless per-key caps live
// on the flat fields; a per-model key leaves them zero, so only its model's
// derived limits apply to it (see keyLimits).
func quotaLimitsFromContext(c *gin.Context) auth.QuotaLimits {
	if raw, ok := c.Get("quota_limits"); ok {
		if limits, ok := raw.(auth.QuotaLimits); ok {
			return limits
		}
	}
	return auth.QuotaLimits{}
}

// keyLimits returns the serverless per-key limits of the calling key on
// model (policy.Policy.KeyLimits: the key's own values, else the ones the
// model's certified limits derive), and false when none apply: the model's
// policy is not serverless, or the request goes to a reserved pool, where
// the reservation is the entitlement.
//
// A request with no API key (no authentication) gets no derived limit:
// every such request would share one bucket, so one model's per-key limits
// would bound all the anonymous traffic together. It keeps the behaviour
// from before derived limits: only the (empty) key values apply.
func (h *Handlers) keyLimits(c *gin.Context, model string) (auth.KeyDefaults, bool) {
	if h.executor == nil {
		return auth.KeyDefaults{}, false
	}
	pol := h.executor.EffectivePolicy(model)
	if pol == nil || !pol.IsServerless() || requestPool(c) != domain.SharedPool {
		return auth.KeyDefaults{}, false
	}
	q := quotaLimitsFromContext(c)
	if c.GetString("key_id") == "" {
		return auth.KeyDefaults{
			OccupancyShare:        q.MaxOccupancyShare,
			InputTokensPerMinute:  q.InputTokensPerMinute,
			OutputTokensPerMinute: q.OutputTokensPerMinute,
		}, true
	}
	return pol.KeyLimits(q), true
}

// enforcePerKeyRates applies the serverless per-key rate caps: it charges
// the request's estimated input tokens (inputEstimate — the same value the
// occupancy budget reserved, so the two gates never disagree about a
// request's size) against the key's ITPM bucket, rejects when the key's OTPM
// bucket is already drained by recent output, and charges one request to
// the key's per-model request bucket when the model's certified limits set
// one. All deny with 429 rate_limit_exceeded + Retry-After. Inert unless the
// request lands on a serverless policy and a cap applies to the key (its
// own, or its model's derived one). Returns false after writing the 429.
func (h *Handlers) enforcePerKeyRates(c *gin.Context, req *domain.ChatRequest, m reqMeta, inputEstimate int) bool {
	limits, ok := h.keyLimits(c, req.Model)
	if !ok {
		return true
	}
	// The per-model request bucket: apart from the flat per-key RPM bucket,
	// which QuotaMiddleware charged already and which also applies.
	rpm := limits.RequestsPerMinute
	if h.limiter == nil {
		rpm = 0
	}
	rpmModel := auth.ServerlessRPMModel(req.Model)
	// Check the non-deducting gates before charging a bucket, so a
	// rejection by one never spends another: OTPM and the request bucket
	// first, then the ITPM charge, then the request charge. The request
	// peek applies the same shared-counter rules as the charge, so the
	// charge refuses after the ITPM charge only when a concurrent request
	// of the same key took the last request in between: that costs at most
	// this request's input tokens.
	if h.minuteLimiter != nil && limits.OutputTokensPerMinute > 0 && h.minuteLimiter.OutputExhausted(m.tenantID, m.keyID, req.Model, limits.OutputTokensPerMinute) {
		h.fireAdmissionReject("b4_otpm", req.Model)
		return h.writeRateLimited(c, m, req.Model, "output token rate exceeded, please retry")
	}
	if rpm > 0 {
		if p, ok := h.limiter.(auth.RequestPeeker); ok && !p.RequestAvailable(m.tenantID, m.keyID, rpmModel, rpm) {
			h.fireAdmissionReject("b4_rpm", req.Model)
			return writeRequestRateLimited(c, rpm)
		}
	}
	if h.minuteLimiter != nil && limits.InputTokensPerMinute > 0 {
		if !h.minuteLimiter.AllowInputTokens(m.tenantID, m.keyID, req.Model, limits.InputTokensPerMinute, inputEstimate) {
			h.fireAdmissionReject("b4_itpm", req.Model)
			return h.writeRateLimited(c, m, req.Model, "input token rate exceeded, please retry")
		}
	}
	if rpm > 0 {
		if allowed, _, _ := h.limiter.AllowRequest(m.tenantID, m.keyID, rpmModel, rpm); !allowed {
			h.fireAdmissionReject("b4_rpm", req.Model)
			return writeRequestRateLimited(c, rpm)
		}
	}
	return true
}

// chargeOutputRate meters completion tokens against the key's OTPM bucket after
// a serverless response, so a burst of output throttles the key's next requests.
// Best-effort and post-hoc: the response is already delivered. No-op unless the
// request is serverless and an OTPM cap applies to the key.
func (h *Handlers) chargeOutputRate(c *gin.Context, req *domain.ChatRequest, m reqMeta, completionTokens int) {
	if h.minuteLimiter == nil || completionTokens <= 0 {
		return
	}
	limits, ok := h.keyLimits(c, req.Model)
	if !ok {
		return
	}
	if otpm := limits.OutputTokensPerMinute; otpm > 0 {
		h.minuteLimiter.ChargeOutputTokens(m.tenantID, m.keyID, req.Model, otpm, completionTokens)
	}
}

// chargeInputShortfall charges the key's ITPM bucket, after a serverless
// response, for the prompt tokens the backend reported beyond the estimate
// admission charged it (pending.EstimatedInputTokens), so the per-minute
// input rate counts the prompt the backend processed. Post-hoc like
// chargeOutputRate; an overestimate is not refunded. Needs the backend's
// exact count (exact). Like admission, it charges only the shared pool: a
// reserved pool's requests were never charged the estimate either.
func (h *Handlers) chargeInputShortfall(c *gin.Context, req *domain.ChatRequest, m reqMeta, pending *domain.PendingRequest, promptTokens int, exact bool) {
	if h.minuteLimiter == nil || !exact || pending.EstimatedInputTokens <= 0 || promptTokens <= pending.EstimatedInputTokens {
		return
	}
	limits, ok := h.keyLimits(c, req.Model)
	if !ok {
		return
	}
	if itpm := limits.InputTokensPerMinute; itpm > 0 {
		h.minuteLimiter.ChargeInputTokens(m.tenantID, m.keyID, req.Model, itpm, promptTokens-pending.EstimatedInputTokens)
	}
}

// writeRateLimited emits a 429 rate_limit_exceeded with Retry-After for a per-key
// cap breach, firing the token-limited metric callback. Always returns false.
func (h *Handlers) writeRateLimited(c *gin.Context, m reqMeta, model, msg string) bool {
	h.fireTokenLimited(m, model)
	c.Header("Retry-After", "1")
	writeRouterError(c, http.StatusTooManyRequests, domain.ErrCodeRateLimitExceeded, msg, domain.SourceRouter)
	return false
}

// writeRequestRateLimited emits the 429 rate_limit_exceeded of the
// serverless per-model request bucket, with a Retry-After of the time one
// request takes to refill at rpm per minute (at least 1 s). Unlike
// writeRateLimited it fires no token-limited callback: no token budget
// refused the request (hivenet_admission_rejections_total{reason="b4_rpm"}
// counts it). Always returns false.
func writeRequestRateLimited(c *gin.Context, rpm int) bool {
	c.Header("Retry-After", strconv.Itoa(max(1, (60+rpm-1)/max(rpm, 1))))
	writeRouterError(c, http.StatusTooManyRequests, domain.ErrCodeRateLimitExceeded,
		"request rate for this model exceeded, please retry", domain.SourceRouter)
	return false
}

// enforceShedPressure is the front-door KV-pressure shed: when the live engine
// pressure for the model breaches the policy's shed_if thresholds, new requests
// are rejected with 429 + Retry-After at the door rather than queued into an
// already-saturated pool. It reads the aggregate engine signal (mean KV-cache
// utilization and waiting requests across healthy replicas) and evaluates it
// with the same threshold logic and nil-passes contract routing uses for its
// per-agent exclude_if gates — a missing signal (non-vLLM engine, no snapshot
// yet) passes, so the gate fails open. This is additive: the per-agent exclude_if
// routing gates are unchanged; this adds the clean front-door reject on top.
//
// Returns false (after writing 429) when the pool is shedding.
func (h *Handlers) enforceShedPressure(c *gin.Context, model string) bool {
	if h.enginePressure == nil || h.executor == nil {
		return true
	}
	pol := h.executor.EffectivePolicy(model)
	if pol == nil || len(pol.ShedIf) == 0 {
		return true // no shed thresholds declared — gate inert
	}
	kvUtil, waiting := h.enginePressure(model)
	if h.pools.Pressure != nil {
		kvUtil, waiting = h.pools.Pressure(model, requestPool(c))
	}
	if kvUtil == nil && waiting == nil {
		return true // no live engine signal — fail open
	}
	snap := policy.AgentSnapshot{KVCacheUtilization: kvUtil, WaitingRequests: waiting}
	if policy.PassesGates(snap, pol.ShedIf) {
		return true
	}
	h.fireAdmissionReject("b3", model)
	c.Header("Retry-After", "1")
	writeRouterError(c, http.StatusTooManyRequests, domain.ErrCodeConcurrencyLimit,
		"model is under high load, please retry", domain.SourceRouter)
	return false
}

// estimatePromptTokens returns the input-token estimate the admission gates
// charge. With a learned estimator it uses the model's tokens-per-byte ratio
// over the prompt text (message content plus any system prompt), which
// self-calibrates from backend usage; without one it falls back to the legacy
// len/4 estimate. Both floor at a per-message overhead so a textless (image or
// tool-only) request is still counted rather than measured as zero.
func (h *Handlers) estimatePromptTokens(req *domain.ChatRequest) int {
	if h.estimator != nil {
		textBytes, messageCount := domain.PromptTextBytes(req)
		return h.estimator.Estimate(req.Model, textBytes, messageCount)
	}
	promptTokens := domain.EstimateTokens(domain.GetMessageSlice(req.Messages))
	if floor := len(req.Messages) * perMessageTokenOverhead; promptTokens < floor {
		promptTokens = floor
	}
	return promptTokens
}

// estimateImageTokens returns the estimated prompt tokens of the request's
// images, sent with API key keyID: point for the token quotas, upper for the
// occupancy budget. Images are sized from inline data only; an image URL is
// never fetched. Without an
// image estimator, images count nothing (the text estimate's per-message floor
// still applies).
func (h *Handlers) estimateImageTokens(req *domain.ChatRequest, keyID string) (point, upper int) {
	if h.imageEstimator == nil {
		return 0, 0
	}
	return h.imageEstimator.Estimate(req.Model, keyID, req.ImageInfos())
}

// SetImageEstimator enables the image token estimate: e learns each model's
// cost per image from answered requests; observe, if set, is told the ratio
// of the backend's image tokens to the estimate after each answered request
// with images, per model. Call once during wiring, before the server starts.
func (h *Handlers) SetImageEstimator(e *tokenizer.ImageEstimator, observe func(model string, ratio float64)) {
	h.imageEstimator, h.onImageEstimate = e, observe
}

// allowedModels returns the set of models the calling API key may use:
//
//  1. quota.per_model (strict per-model quotas): the map's keys. A caller with
//     no quota entry for a model cannot call it (admission would 429 anyway),
//     so the discovery view hides it too.
//
//  2. allowed_models (the explicit allowlist, models in auth.yaml): that list,
//     when non-empty.
//
//  3. Both: only the models in both lists. Neither list ever widens the other.
//
//  4. Neither → unrestricted=true: the key sees and may call every model,
//     unless an allowlist is required (Isolation.RequireModelAllowlist), in
//     which case the set is empty and the key may use no model.
//
// Every model check on the client API goes through it: inference (ModelACL
// and the handlers), discovery (/v1/models and /v1/models/:model), semantic
// aliases, cross-site redirects and holds at zero. The require-allowlist rule
// is read from h.isolation, not from the request, so no route can skip it.
func (h *Handlers) allowedModels(c *gin.Context) (allowSet map[string]struct{}, unrestricted bool) {
	allowSet, unrestricted = resolveAllowedModels(c)
	if unrestricted && h.isolation.RequireModelAllowlist {
		// Fail closed: a key without an allowlist may use no model.
		return map[string]struct{}{}, false
	}
	return allowSet, unrestricted
}

// resolveAllowedModels is allowedModels without the require-allowlist rule.
func resolveAllowedModels(c *gin.Context) (allowSet map[string]struct{}, unrestricted bool) {
	var perModel map[string]struct{}
	if raw, ok := c.Get("quota_limits"); ok {
		if limits, ok := raw.(auth.QuotaLimits); ok && limits.PerModel != nil {
			perModel = make(map[string]struct{}, len(limits.PerModel))
			for model := range limits.PerModel {
				perModel[model] = struct{}{}
			}
		}
	}
	var listed map[string]struct{}
	if raw, ok := c.Get("allowed_models"); ok {
		if list, ok := raw.([]string); ok && len(list) > 0 {
			listed = make(map[string]struct{}, len(list))
			for _, m := range list {
				listed[m] = struct{}{}
			}
		}
	}
	switch {
	case perModel != nil && listed != nil:
		both := make(map[string]struct{}, min(len(perModel), len(listed)))
		for m := range perModel {
			if _, ok := listed[m]; ok {
				both[m] = struct{}{}
			}
		}
		return both, false
	case perModel != nil:
		return perModel, false
	case listed != nil:
		return listed, false
	}
	return nil, true
}

// quotaBudgetFromContext returns the daily token budget and the limiter-bucket
// model for this request, both stashed by QuotaMiddleware.
//
//   - Per-model keys: QuotaMiddleware sets effectiveTPDContextKey and
//     quotaModelContextKey to the resolved entry — used here verbatim so the
//     handler charges the same (key, model) bucket admission used.
//   - Legacy flat keys: neither context key is set; fall back to
//     QuotaLimits.TokensPerDay and an empty model (legacy tenant-only bucket).
//
// Returns (0, "") when no quota is configured.
func quotaBudgetFromContext(c *gin.Context) (tpd int, model string) {
	if raw, ok := c.Get(effectiveTPDContextKey); ok {
		if v, ok := raw.(int); ok {
			tpd = v
		}
	}
	if raw, ok := c.Get(quotaModelContextKey); ok {
		if v, ok := raw.(string); ok {
			model = v
		}
	}
	if model == "" {
		// Flat shape — read the key's TPD from the umbrella limits.
		if raw, ok := c.Get("quota_limits"); ok {
			if limits, ok := raw.(auth.QuotaLimits); ok && limits.PerModel == nil {
				tpd = limits.TokensPerDay
			}
		}
	}
	return tpd, model
}

// perMessageTokenOverhead is a conservative per-message floor (role + formatting
// tokens) applied to the prompt estimate when a message has no estimable text
// (e.g. image/tool-only multimodal content), so such requests still pass through
// the token-budget admission gate rather than bypassing it with a 0 estimate.
const perMessageTokenOverhead = 4

// reserveInputBudget enforces the daily token budgets (the key's and its
// tenant's) BEFORE queueing. It is a pure admission check: it peeks the
// remaining budget WITHOUT charging and rejects the request up front (clean
// 429) if its worst case — estimated prompt tokens plus the requested max
// output — cannot fit, so a rejected request consumes no budget. Only when the
// request is admitted is that worst case held; the processor settles the
// hold with the prompt and completion tokens actually used after the response
// (max_tokens is never charged, only used to size the admission check). A
// request with no daily budget is still counted at the settle, so it counts
// in its tenant's usage today. Returns false (after writing 429) when the
// request cannot be admitted, and the hold with what it holds otherwise.
func (h *Handlers) reserveInputBudget(c *gin.Context, req *domain.ChatRequest, m reqMeta, promptTokens int) (ok bool, hold domain.TokenHold, held int) {
	if h.limiter == nil {
		return true, nil, 0
	}
	// Worst-case output. max_completion_tokens is the 2026 field; fall back to
	// max_tokens (also the Anthropic field name).
	reservedOutput := req.MaxCompletionTokens
	if reservedOutput == 0 {
		reservedOutput = req.MaxTokens
	}
	// promptTokens is the request's input estimate: the text (floored at a
	// per-message overhead, so a textless request is still charged) plus its
	// images' point estimate.
	if promptTokens == 0 {
		return true, nil, 0 // genuinely empty body — nothing to budget
	}
	if !h.admitDailyTokens(c, m, req.Model, promptTokens, reservedOutput) {
		return false, nil, 0
	}

	// Admitted — hold the worst case, the prompt estimate and the requested
	// maximum output, so the requests in flight together never promise more
	// than the budget has (the processor settles it with the tokens actually
	// used after the response).
	dh, ok := h.holdDailyTokens(c, m, req.Model, promptTokens, reservedOutput)
	if !ok {
		return false, nil, 0
	}
	if dh == nil {
		return true, nil, 0
	}
	return true, dh, promptTokens
}

// holdDailyTokens holds promptTokens+reservedOutput on the daily budgets of
// a request admitted by admitDailyTokens. A concurrent request may have taken
// the budget between that peek and here, so a late refusal writes 429 and
// returns false. The hold is nil when there is no limiter to hold on.
func (h *Handlers) holdDailyTokens(c *gin.Context, m reqMeta, model string, promptTokens, reservedOutput int) (domain.TokenHold, bool) {
	budget := m.budget()
	dh, allowed, remainingAfter, err := h.limiter.HoldTokens(budget, promptTokens+reservedOutput)
	if err != nil {
		log.Warnf("Input token check error for request %s: %v (fail-open)", m.requestID, err)
	}
	if !allowed {
		h.fireTokenLimited(m, model)
		c.Header(headerRateLimitRemainingTokens, "0")
		h.refuseBudget(c, budget, promptTokens, "daily token budget exceeded")
		return nil, false
	}
	if remainingAfter >= 0 {
		c.Header(headerRateLimitRemainingTokens, strconv.Itoa(remainingAfter))
	}
	if dh == nil {
		return nil, true
	}
	return dh, true
}

// admitDailyTokens is the daily budgets' admission check, a peek that charges
// nothing: a request of promptTokens estimated input tokens that may generate
// up to reservedOutput tokens is refused with 429 when both cannot fit what is
// left of the key's or the tenant's budget. It fails open when the budget
// cannot be read. Returns false after writing the 429.
func (h *Handlers) admitDailyTokens(c *gin.Context, m reqMeta, model string, promptTokens, reservedOutput int) bool {
	budget := m.budget()
	if h.limiter == nil || (budget.KeyTokensPerDay <= 0 && budget.TenantTokensPerDay <= 0) {
		return true
	}
	remaining, err := h.limiter.RemainingTokens(budget)
	if err != nil {
		log.Warnf("Remaining-budget check error for request %s: %v (fail-open)", m.requestID, err)
		return true
	}
	if need := promptTokens + reservedOutput; remaining >= 0 && need > remaining {
		h.fireTokenLimited(m, model)
		c.Header(headerRateLimitRemainingTokens, strconv.Itoa(remaining))
		msg := "daily token budget exceeded"
		if reservedOutput > 0 {
			msg = "insufficient daily token budget for requested max_tokens"
		}
		h.refuseBudget(c, budget, need, msg)
		return false
	}
	return true
}

// refuseBudget answers 429 token_limit_exceeded for a request whose need
// tokens the daily budgets refused, saying why (auth.Refusal): the key's
// budget (def), the tenant's, or a refusal a retry shortly overcomes (this
// router's share is spent for the moment, or today's usage cannot be read
// yet), which also gets Retry-After.
func (h *Handlers) refuseBudget(c *gin.Context, b auth.DailyBudget, need int, def string) {
	r := auth.ExplainRefusal(h.limiter, b, need)
	re := domain.NewRouterError(domain.ErrCodeTokenLimitExceeded, r.Message(def), domain.SourceRouter)
	if s := r.RetryAfter(); s > 0 {
		re.RetryAfter = s
		c.Header("Retry-After", strconv.Itoa(s))
	}
	c.Set(auditKeyErrorCode, string(re.Code))
	setRootSpanError(c, re)
	c.JSON(http.StatusTooManyRequests, domain.RouterErrorResponse{Error: re})
}

// fireTokenLimited reports an input-phase token-limit rejection, if a callback is set.
func (h *Handlers) fireTokenLimited(m reqMeta, model string) {
	if h.onTokenLimited != nil {
		h.onTokenLimited(MetricContext{TenantID: m.tenantID, KeyID: m.keyID, DeploymentID: m.deploymentID, Model: model, Phase: "input"})
	}
}

// forwardHeaders returns the headers the processor forwards to the agent and
// backend, the one place both paths build them. clientHeaders keeps the
// client's own headers (the LLM path: custom headers added by the client
// library), never its router credentials, which agents and backends must not
// see; otherwise (embeddings and rerank) only the router's headers are sent.
// Either way X-Request-ID is the router's request ID.
func forwardHeaders(c *gin.Context, clientHeaders bool) http.Header {
	h := http.Header{}
	if clientHeaders {
		h = c.Request.Header.Clone()
		domain.StripClientCredentials(h)
	}
	h.Set(headerRequestID, requestIDFrom(c))
	return h
}

// captureRawBody stores the original headers and cached body bytes on req so the
// processor can forward them verbatim. Returns false (after writing the error)
// when the cached body is missing or malformed.
func captureRawBody(c *gin.Context, req *domain.ChatRequest, requestID string) bool {
	req.HttpHeaders = forwardHeaders(c, true)

	cb, ok := c.Get(gin.BodyBytesKey)
	if !ok {
		log.Errorf("Failed to get cached request body for request %s", requestID)
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeInvalidParameter, "request body is nil", domain.SourceBackend)
		return false
	}
	rawBytes, ok := cb.([]byte)
	if !ok {
		log.Errorf("Unexpected type for cached body in request %s", requestID)
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeInvalidParameter, "request body is nil", domain.SourceBackend)
		return false
	}
	req.RawBytes = domain.NewContent(rawBytes)
	if req.HttpHeaders != nil {
		req.HttpHeaders.Del("Content-Length") // forward path sets the correct length
	}
	return true
}

// enqueueRequest submits pending to the worker queue. Returns false (after
// writing 503) if the queue stays full past the enqueue deadline.
func (h *Handlers) enqueueRequest(c *gin.Context, pending *domain.PendingRequest, requestID, model string) bool {
	select {
	case h.requestQueue <- pending:
		log.Infof("Request queued (ID: %s, Model: %s)", requestID, model)
		return true
	case <-time.After(5 * time.Second):
		writeRouterError(c, http.StatusServiceUnavailable, domain.ErrCodeQueueFull, "Request queue is full, please retry", domain.SourceRouter)
		return false
	}
}

// markUnservedResponse records a non-streaming request that ended without a
// response reaching the client (it left, or the router shut down). No tokens
// were served, so finishBilling bills exact zero instead of the input estimate.
func markUnservedResponse(c *gin.Context, pending *domain.PendingRequest) {
	c.Set(auditKeyInputTokens, int64(0))
	c.Set(auditKeyOutputTokens, int64(0))
	setDispatchedAgentAudit(c, pending)
	c.Set(ctxKeyUnservedResponse, true)
}

// awaitResponse blocks on the worker result and dispatches to the success,
// error, or timeout writer.
func (h *Handlers) awaitResponse(c *gin.Context, pending *domain.PendingRequest, req *domain.ChatRequest, m reqMeta) {
	ctx := c.Request.Context()
	select {
	case resp := <-pending.Response:
		if resp.Body == nil && ctx.Err() != nil {
			markUnservedResponse(c, pending)
			return
		}
		h.writeSuccessResponse(c, pending, req, m, resp)
	case err := <-pending.Error:
		if ctx.Err() != nil {
			markUnservedResponse(c, pending)
			return
		}
		writeErrorResponse(c, pending, err)
	case <-ctx.Done():
		// The client left before a non-streaming response was ready: the
		// processor cancels the agent call; nothing was delivered.
		markUnservedResponse(c, pending)
	case <-time.After(time.Until(pending.Deadline)):
		// No response — nothing billed. Agent ID is logged when already dispatched.
		c.Set(auditKeyInputTokens, int64(0))
		c.Set(auditKeyOutputTokens, int64(0))
		setDispatchedAgentAudit(c, pending)
		writeRouterError(c, http.StatusGatewayTimeout, domain.ErrCodeRequestTimeout, "Request timeout", domain.SourceRouter)
	}
}

// writeSuccessResponse streams or writes the agent response and records success
// metrics and audit usage.
func (h *Handlers) writeSuccessResponse(c *gin.Context, pending *domain.PendingRequest, req *domain.ChatRequest, m reqMeta, resp *domain.ChatResponse) {
	if resp.Body == nil && c.Request.Context().Err() != nil {
		markUnservedResponse(c, pending)
		return
	}
	// Whether the backend reported real usage, captured before the estimate
	// fallback below overwrites it — only an exact count feeds the estimator.
	usageExact := resp.Usage.TotalTokens > 0
	c.Set(ctxKeyUsageExact, usageExact)
	// Fall back to local estimation only if the engine omitted usage.
	if resp.Usage.TotalTokens == 0 && len(resp.Choices) > 0 && resp.Choices[0].Message != nil {
		promptTokens := domain.EstimateTokens(domain.GetMessageSlice(req.Messages))
		completionTokens := domain.EstimateTokens([]string{resp.Choices[0].Message.Content})
		resp.Usage = domain.Usage{
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
			TotalTokens:      promptTokens + completionTokens,
		}
	}
	// RemainingTokens == -1 means the processor enforced no limit — leave the
	// header alone; 0 is valid (budget exactly exhausted).
	if pending.RemainingTokens >= 0 {
		c.Header(headerRateLimitRemainingTokens, strconv.Itoa(pending.RemainingTokens))
	}
	if h.onRequestComplete != nil {
		h.onRequestComplete(MetricContext{TenantID: m.tenantID, KeyID: m.keyID, DeploymentID: pending.DeploymentID, Model: req.Model}, time.Since(m.start).Seconds())
	}
	if h.onRequestDuration != nil {
		h.onRequestDuration(m.tenantID, resp.ProcessedBy, req.Model, strconv.Itoa(http.StatusOK), time.Since(m.start).Seconds())
	}
	c.Set(auditKeyInputTokens, int64(resp.Usage.PromptTokens))
	c.Set(auditKeyOutputTokens, int64(resp.Usage.CompletionTokens))
	c.Set(auditKeyAgentID, resp.ProcessedBy)
	if resp.Body == nil {
		c.Set(auditKeyUsageSource, usageSource(usageExact))
		// After the estimate fallback above, which drops any cached count:
		// a usage the engine did not report has no cache hit to bill.
		setCachedAudit(c, int64(resp.Usage.CachedTokens), resp.Usage.CachedKnown, int64(resp.Usage.PromptTokens))
	}
	h.copyBackendHeaders(c, resp.HttpHeaders, m.requestID)
	c.Status(http.StatusOK)

	if resp.Body == nil {
		c.Writer.Write(resp.RawBytes.Bytes()) //nolint:errcheck
		// A provider-fallback response is served off-box on the operator's cloud
		// account: it consumes no local decode throughput (so no OTPM charge) and
		// its prompt_tokens come from the PROVIDER's tokenizer, which must not
		// teach the local model's learned ratio. The occupancy reservation was
		// already released when the processor handed the request to the provider.
		if !resp.ServedByProvider() {
			h.chargeOutputRate(c, req, m, resp.Usage.CompletionTokens)
			h.chargeInputShortfall(c, req, m, pending, resp.Usage.PromptTokens, usageExact)
			h.learnInputTokens(req, pending, resp.Usage.PromptTokens, usageExact)
		}
		return
	}
	// Streaming: flush SSE chunks as they arrive so tokens appear progressively.
	defer resp.Body.Close()
	dst := io.Writer(c.Writer)
	if flusher, ok := c.Writer.(http.Flusher); ok {
		dst = &sseFlushingWriter{ResponseWriter: c.Writer, flusher: flusher}
	}
	if _, err := io.Copy(dst, resp.Body); err != nil && pending.StreamDone != nil {
		// The client went away: the copy returned before the processor stored
		// the final totals. Close the pipe so its goroutine stops, then wait
		// for the totals: the tokens the client received are billed.
		resp.Body.Close()
		select {
		case <-pending.StreamDone:
		case <-time.After(streamDoneWait):
		}
	}

	// Streaming-only: overwrite the audit token counts with the real totals the
	// processor's meter goroutine populated. They were 0 above because resp.Usage
	// is zero for streaming (the body had not been read yet at the time of the
	// earlier c.Set). io.Copy has now returned (pw.Close fired), which is also
	// when the goroutine finished writing these — so the values are visible.
	if pt := pending.StreamedPromptTokens.Load(); pt > 0 {
		c.Set(auditKeyInputTokens, pt)
	}
	// Exact only when the closing usage arrived: a cut stream's completion is an estimate.
	c.Set(ctxKeyUsageExact, pending.StreamedPromptExact.Load() && pending.StreamedCompletionExact.Load())
	if r, _ := pending.StreamTruncated.Load().(string); r != "" {
		c.Set(ctxKeyStreamTruncated, r)
	}
	if ct := pending.StreamedCompletionTokens.Load(); ct > 0 {
		c.Set(auditKeyOutputTokens, ct)
	}
	c.Set(auditKeyUsageSource, usageSource(pending.StreamedPromptExact.Load()))
	setCachedAudit(c, pending.StreamedCachedTokens.Load(), pending.StreamedCachedKnown.Load(), pending.StreamedPromptTokens.Load())
	h.chargeOutputRate(c, req, m, int(pending.StreamedCompletionTokens.Load()))
	h.chargeInputShortfall(c, req, m, pending, int(pending.StreamedPromptTokens.Load()), pending.StreamedPromptExact.Load())
	h.learnInputTokens(req, pending, int(pending.StreamedPromptTokens.Load()), pending.StreamedPromptExact.Load())
}

// learnInputTokens reconciles a completed request against the backend's exact
// prompt_tokens: it trues up the reservation by the estimate error and folds the
// count into the per-model estimators so future estimates self-calibrate: the
// text ratio from a text-only request, the image estimator from a request with
// images (what the backend counted beyond the text's estimate).
//
// exact reports whether promptTokens came from a real backend usage object; a
// fallback estimate is never fed back, or the estimator would just relearn its
// own heuristic. The text estimator is a tokens-per-byte model, so a request
// carrying images never teaches it — its prompt_tokens include image tokens
// that would inflate the text ratio — but the true-up still applies, since it
// corrects the reservation to the real footprint (images included).
func (h *Handlers) learnInputTokens(req *domain.ChatRequest, pending *domain.PendingRequest, promptTokens int, exact bool) {
	if !exact || promptTokens <= 0 {
		return
	}
	reserved := pending.ReservedInputTokens
	if reserved == 0 {
		reserved = pending.EstimatedInputTokens
	}
	if pending.Reservation != nil && reserved > 0 {
		pending.Reservation.Adjust(promptTokens - reserved)
	}
	images := req.ImageInfos()
	if len(images) == 0 {
		if h.estimator != nil {
			textBytes, _ := domain.PromptTextBytes(req)
			h.estimator.Observe(req.Model, textBytes, promptTokens)
		}
		return
	}
	// The images cost what the backend counted beyond the text's estimate.
	if h.imageEstimator == nil {
		return
	}
	// The text's estimate made at admission, not a new one: the shared
	// estimator may have moved since, and the images were charged against
	// that one.
	imageTokens := promptTokens - (pending.EstimatedInputTokens - pending.EstimatedImageTokens)
	if imageTokens <= 0 {
		return
	}
	if h.onImageEstimate != nil && pending.EstimatedImageTokens > 0 {
		h.onImageEstimate(req.Model, float64(imageTokens)/float64(pending.EstimatedImageTokens))
	}
	h.imageEstimator.Observe(req.Model, pending.KeyID, images, imageTokens)
}

// writeErrorResponse writes a worker error, carrying real usage/agent into the
// audit log when the error reports them (e.g. a post-inference token limit).
func writeErrorResponse(c *gin.Context, pending *domain.PendingRequest, err error) {
	// Defaults: no inference, no agent — overridden below if the error carries usage.
	c.Set(auditKeyInputTokens, int64(0))
	c.Set(auditKeyOutputTokens, int64(0))
	setDispatchedAgentAudit(c, pending)

	var re *domain.RouterError
	if !errors.As(err, &re) {
		c.Set(auditKeyErrorCode, string(domain.ErrCodeBackendError))
		writeRouterError(c, http.StatusInternalServerError, domain.ErrCodeBackendError, err.Error(), domain.SourceBackend)
		return
	}
	if re.Usage != nil {
		c.Set(auditKeyInputTokens, int64(re.Usage.PromptTokens))
		c.Set(auditKeyOutputTokens, int64(re.Usage.CompletionTokens))
		setCachedAudit(c, int64(re.Usage.CachedTokens), re.Usage.CachedKnown, int64(re.Usage.PromptTokens))
	}
	if re.AgentID != "" {
		c.Set(auditKeyAgentID, re.AgentID)
	}
	if re.Code == domain.ErrCodeTokenLimitExceeded {
		c.Header(headerRateLimitRemainingTokens, "0")
	}
	if re.RetryAfter > 0 {
		c.Header("Retry-After", strconv.Itoa(re.RetryAfter))
	}
	c.Set(auditKeyErrorCode, string(re.Code))
	setRootSpanError(c, re)
	c.JSON(domain.HTTPStatusFor(re.Code), domain.RouterErrorResponse{Error: re})
}

// setDispatchedAgentAudit records the in-flight agent ID (if any) for the audit log.
func setDispatchedAgentAudit(c *gin.Context, pending *domain.PendingRequest) {
	if v := pending.DispatchedAgentID.Load(); v != nil {
		c.Set(auditKeyAgentID, v.(string))
	} else {
		c.Set(auditKeyAgentID, "")
	}
}

// ListModels returns all models currently served by registered agents,
// aggregated into an OpenAI-compatible GET /v1/models response.
func (h *Handlers) ListModels(c *gin.Context) {
	h.writeModelList(c, true)
}

// AdminListModels handles GET /admin/models — operator view of every model
// currently served by registered agents, identical shape to /v1/models but
// **unfiltered**. The admin auth chain gates this; the per-key allow-set is
// intentionally bypassed so operators always see ground truth (debugging,
// capacity planning, support tooling). See /v1/models for the tenant view.
func (h *Handlers) AdminListModels(c *gin.Context) {
	h.writeModelList(c, false)
}

// writeModelList is the shared body for ListModels and AdminListModels.
// applyAllowSet=true filters the response by the caller's effective allow-set
// (per-model quota keys → keys of per_model; legacy keys → allowed_models;
// otherwise unrestricted). applyAllowSet=false skips the filter entirely and
// is reserved for the admin path.
func (h *Handlers) writeModelList(c *gin.Context, applyAllowSet bool) {
	agents, err := h.storage.ListAgents()
	if err != nil {
		log.Errorf("writeModelList: failed to list agents: %v", err)
		writeRouterError(c, http.StatusInternalServerError, domain.ErrCodeBackendError, "internal server error", domain.SourceRouter)
		return
	}

	if applyAllowSet {
		agents = agentsOfPool(agents, requestPool(c))
	}
	models := buildModelMap(agents)
	allowSet, unrestricted := h.allowedModels(c)

	data := make([]domain.ModelObject, 0, len(models))
	for id, m := range models {
		if applyAllowSet && !unrestricted {
			if _, ok := allowSet[id]; !ok {
				continue
			}
		}
		data = append(data, m)
	}
	data = append(data, h.aliasModelObjects(c, models, applyAllowSet)...)

	c.JSON(http.StatusOK, gin.H{
		"object": "list",
		"data":   data,
	})
}

// GetModel returns the detail for a single model identified by :model.
// Returns 404 if the model is not visible to the caller — either because no
// agent is registered for it, or because the caller's API key has no quota
// declared / explicit allowlist entry for it. The 404-vs-403 choice is
// deliberate: returning 403 would confirm the model exists to a caller who
// can't use it, leaking the cluster's model catalog across tenants.
func (h *Handlers) GetModel(c *gin.Context) {
	h.writeModelDetail(c, true)
}

// AdminGetModel handles GET /admin/models/:model — same shape as /v1/models/:model
// but skips the per-key allow-set check. Admin-only.
func (h *Handlers) AdminGetModel(c *gin.Context) {
	h.writeModelDetail(c, false)
}

// writeModelDetail is the shared body for GetModel and AdminGetModel.
// applyAllowSet=true returns 404 (not 403) for models the caller cannot use,
// preserving the "don't leak the catalog" guarantee.
func (h *Handlers) writeModelDetail(c *gin.Context, applyAllowSet bool) {
	// Gin's catch-all (*model) always prefixes with "/"; strip it.
	modelID := strings.TrimPrefix(c.Param("model"), "/")

	if applyAllowSet {
		allowSet, unrestricted := h.allowedModels(c)
		if !unrestricted {
			if _, ok := allowSet[modelID]; !ok {
				writeRouterError(c, http.StatusNotFound, domain.ErrCodeModelNotFound, "No agents registered for model: "+modelID, domain.SourceRouter)
				return
			}
		}
	}

	agents, err := h.storage.ListAgents()
	if err != nil {
		log.Errorf("writeModelDetail: failed to list agents: %v", err)
		writeRouterError(c, http.StatusInternalServerError, domain.ErrCodeBackendError, "internal server error", domain.SourceRouter)
		return
	}

	if applyAllowSet {
		agents = agentsOfPool(agents, requestPool(c))
	}
	models := buildModelMap(agents)
	m, ok := models[modelID]
	if !ok {
		writeRouterError(c, http.StatusNotFound, domain.ErrCodeModelNotFound, "No agents registered for model: "+modelID, domain.SourceRouter)
		return
	}

	// Populate the per-agent list for the detail view (all agents included).
	// The client view can leave out what identifies an agent; applyAllowSet
	// is false only for the admin view.
	hideIdentity := applyAllowSet && h.isolation.HideAgentIdentity
	for _, a := range agents {
		if a.Model != modelID {
			continue
		}
		entry := domain.ModelAgentEntry{
			PeerID:       a.PeerID,
			Engine:       a.Metadata.Engine,
			Version:      a.Metadata.Version,
			Region:       a.Metadata.Region,
			Organization: a.Metadata.Organization,
			Machine:      a.Metadata.Machine,
			Capacity:     a.Capacity,
			IsHealthy:    a.IsHealthy,
			LastSeen:     a.LastSeen.Unix(),
		}
		if hideIdentity {
			entry.PeerID, entry.Organization, entry.Machine, entry.Version, entry.LastSeen = "", "", "", "", 0
		}
		m.Agents.List = append(m.Agents.List, entry)
	}

	c.JSON(http.StatusOK, m)
}

// agentsOfPool keeps the agents a key with this reservation can be routed
// to: the agents reserved for it, or the shared agents for a key without
// one, the same rule as routing. A client's model list then shows only its
// own pool: another pool's replicas (their count, health and regions) stay
// out of it, and the name, description and visibility the client sees come
// from its own pool's agents. An agent is in the pool it declares.
func agentsOfPool(agents []*domain.AgentRegistration, reservation string) []*domain.AgentRegistration {
	out := make([]*domain.AgentRegistration, 0, len(agents))
	for _, a := range agents {
		if a.Metadata.ReservedFor == reservation {
			out = append(out, a)
		}
	}
	return out
}

// buildModelMap aggregates a flat agent list into a map keyed by model name.
// All agents are included; the hide_llm flag is set based on agent metadata.
// The returned ModelObject has Agents.List unset (populated only by GetModel).
func buildModelMap(agents []*domain.AgentRegistration) map[string]domain.ModelObject {
	type seen struct {
		engines map[string]struct{}
		regions map[string]struct{}
	}
	meta := make(map[string]*seen)
	objs := make(map[string]domain.ModelObject)

	for _, a := range agents {
		m, exists := objs[a.Model]
		if !exists {
			m = domain.ModelObject{
				ID:     a.Model,
				Object: "model",
				Agents: domain.ModelAgents{},
			}
			meta[a.Model] = &seen{
				engines: make(map[string]struct{}),
				regions: make(map[string]struct{}),
			}
		}
		// Mark the model as hidden if any agent serving it has HideLLM=true.
		if a.Metadata.HideLLM {
			m.HideLLM = true
		}
		// Take the first non-empty pretty name / info / capability across agents for this model.
		// Assumption: all agents sharing a model name serve the same capability. If two agents
		// register the same model name with different capabilities (e.g. one "llm" and one
		// "embedding"), only the first capability seen will appear in the /v1/models listing.
		// Use distinct model names to serve the same weights with different capabilities.
		if m.PrettyName == "" && a.Metadata.LLMPrettyName != "" {
			m.PrettyName = a.Metadata.LLMPrettyName
		}
		if m.Info == "" && a.Metadata.LLMInfo != "" {
			m.Info = a.Metadata.LLMInfo
		}
		if m.Capability == "" && a.Metadata.Capability != "" {
			m.Capability = a.Metadata.Capability
		}
		m.Agents.Total++
		if a.IsHealthy {
			m.Agents.Healthy++
		}
		m.Agents.TotalCapacity += a.Capacity
		if a.Metadata.Engine != "" {
			meta[a.Model].engines[a.Metadata.Engine] = struct{}{}
		}
		if a.Metadata.Region != "" {
			meta[a.Model].regions[a.Metadata.Region] = struct{}{}
		}
		objs[a.Model] = m
	}

	// Convert sets to sorted slices.
	for modelID, obj := range objs {
		for e := range meta[modelID].engines {
			obj.Agents.Engines = append(obj.Agents.Engines, e)
		}
		for r := range meta[modelID].regions {
			obj.Agents.Regions = append(obj.Agents.Regions, r)
		}
		if obj.Agents.Engines == nil {
			obj.Agents.Engines = []string{}
		}
		if obj.Agents.Regions == nil {
			obj.Agents.Regions = []string{}
		}
		objs[modelID] = obj
	}

	return objs
}

// Embeddings handles POST /v1/embeddings — routes the request through the policy
// queue to a healthy embedding agent, applying the same policy pipeline as LLM requests.
func (h *Handlers) Embeddings(c *gin.Context) {
	h.enqueueInferenceRequest(c, domain.CapabilityEmbedding)
}

// Rerank handles POST /v1/rerank — routes the request through the policy queue
// to a healthy reranking agent, applying the same policy pipeline as LLM requests.
func (h *Handlers) Rerank(c *gin.Context) {
	h.enqueueInferenceRequest(c, domain.CapabilityReranker)
}

// enqueueInferenceRequest is the shared handler for embedding and reranking requests.
// It parses the model field, charges the estimated input tokens to the key's
// per-minute and daily token limits, enqueues a PendingRequest with the given
// capability, and waits for the processor to return the raw response bytes
// from the agent.
func (h *Handlers) enqueueInferenceRequest(c *gin.Context, capability string) {
	// Parse the model field — QuotaMiddleware already cached the body via ShouldBindBodyWith.
	var req struct {
		Model string `json:"model"`
	}
	if err := c.ShouldBindBodyWith(&req, binding.JSON); err != nil || req.Model == "" {
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, "model field is required", domain.SourceRouter)
		return
	}
	if why := modelNameProblem(req.Model); why != "" {
		writeRouterError(c, http.StatusBadRequest, domain.ErrCodeRequestInvalid, why, domain.SourceRouter)
		return
	}

	// Set audit model key now so all subsequent early returns carry the model in the audit log.
	c.Set(auditKeyModel, req.Model)
	c.Set(auditKeyKind, poolingKind(capability))

	// Check model access with the same rule as chat: the key's allowlist, or
	// its per_model quota entries, or none at all (unless an allowlist is
	// required).
	if !h.authorizeModel(c, req.Model) {
		return
	}

	// Get the raw body cached by QuotaMiddleware.
	rawBody, _ := c.Get(gin.BodyBytesKey)
	rawBytes, _ := rawBody.([]byte)

	m := reqMeta{start: time.Now(), requestID: requestIDFrom(c)}
	m.tenantID, m.keyID, m.deploymentID = callerIDs(c)
	m.tpd, m.quotaModel = quotaBudgetFromContext(c)
	m.tenantTPD = quotaLimitsFromContext(c).TenantTokensPerDay

	if h.onRequestReceived != nil {
		h.onRequestReceived(MetricContext{TenantID: m.tenantID, KeyID: m.keyID, DeploymentID: m.deploymentID})
	}

	chatReq := &domain.ChatRequest{
		Model:       req.Model,
		RawBytes:    domain.NewContent(rawBytes),
		HttpHeaders: forwardHeaders(c, false),
	}

	// The input tokens, estimated from the body. The per-minute input cap is
	// charged the estimate; the daily budgets hold it (429 when it does not
	// fit) and are settled after the response with the exact tokens the
	// backend reports, or the estimate when it reports none. An answer is
	// never discarded for its tokens: the request after the one that spends
	// the budget is refused. A pooling model generates nothing, so nothing is
	// reserved for output.
	input := domain.ParsePoolingInput(capability, rawBytes)
	estimate := h.estimatePoolingTokens(req.Model, capability, input)
	if !h.enforcePerKeyRates(c, chatReq, m, estimate) {
		return
	}
	var hold domain.TokenHold
	if h.limiter != nil && estimate > 0 {
		if !h.admitDailyTokens(c, m, req.Model, estimate, 0) {
			return
		}
		var ok bool
		if hold, ok = h.holdDailyTokens(c, m, req.Model, estimate, 0); !ok {
			return
		}
		if hold != nil {
			defer hold.Release() // nothing served: free it (a no-op once settled)
		}
	}

	pending := domain.NewPendingRequest(m.requestID, chatReq, h.timeout)
	pending.Ctx = c.Request.Context()
	pending.TenantID = m.tenantID
	pending.KeyID = m.keyID
	pending.DeploymentID = m.deploymentID
	pending.TokensPerDay = m.tpd
	pending.TenantTokensPerDay = m.tenantTPD
	pending.QuotaModel = m.quotaModel
	pending.Capability = capability
	setRoutingStrategy(c, pending)
	pending.Scope = requestScope(c)
	pending.Pool = requestPool(c)
	pending.ExternalFallback = requestExternalFallback(c)
	pending.EstimatedInputTokens = estimate
	pending.DailyHold = hold
	pending.HeldInputTokens = estimate
	if billed := billingTicket(c); billed != nil {
		billed.AddInput(estimate)
		pending.Usage = billed
	}

	select {
	case h.requestQueue <- pending:
	case <-time.After(5 * time.Second):
		writeRouterError(c, http.StatusServiceUnavailable, domain.ErrCodeQueueFull, "Request queue is full, please retry", domain.SourceRouter)
		return
	}

	ctx := c.Request.Context()
	select {
	case resp := <-pending.Response:
		if ctx.Err() != nil {
			markUnservedResponse(c, pending)
			return
		}
		c.Set(auditKeyAgentID, resp.ProcessedBy)
		c.Set(auditKeyInputTokens, int64(resp.Usage.PromptTokens))
		c.Set(auditKeyOutputTokens, int64(0))
		c.Set(auditKeyUsageSource, usageSource(!resp.UsageEstimated))
		c.Set(ctxKeyUsageExact, !resp.UsageEstimated)
		// Embeddings and rerank: "unknown" unless the engine reported a cache hit.
		setCachedAudit(c, int64(resp.Usage.CachedTokens), resp.Usage.CachedKnown, int64(resp.Usage.PromptTokens))
		if pending.RemainingTokens >= 0 {
			c.Header(headerRateLimitRemainingTokens, strconv.Itoa(pending.RemainingTokens))
		}
		if !resp.UsageEstimated && input.TokenIDs == 0 && h.estimator != nil {
			h.estimator.Observe(req.Model, input.TextBytes, resp.Usage.PromptTokens)
		}
		h.copyBackendHeaders(c, resp.HttpHeaders, m.requestID)
		c.Data(http.StatusOK, "application/json", resp.RawBytes.Bytes())

	case err := <-pending.Error:
		if ctx.Err() != nil {
			markUnservedResponse(c, pending)
			return
		}
		var re *domain.RouterError
		if errors.As(err, &re) {
			c.Set(auditKeyErrorCode, string(re.Code))
			setRootSpanError(c, re)
			c.JSON(domain.HTTPStatusFor(re.Code), domain.RouterErrorResponse{Error: re})
		} else {
			writeRouterError(c, http.StatusInternalServerError, domain.ErrCodeBackendError, err.Error(), domain.SourceBackend)
		}

	case <-ctx.Done():
		markUnservedResponse(c, pending)

	case <-time.After(h.timeout):
		writeRouterError(c, http.StatusGatewayTimeout, domain.ErrCodeRequestTimeout, "Request timeout", domain.SourceRouter)
	}
}

// poolingKind is the audit kind of an embedding or rerank capability.
func poolingKind(capability string) string {
	if capability == domain.CapabilityReranker {
		return kindRerank
	}
	return kindEmbedding
}

// poolingBytesPerToken is the bytes per token of a pooling model's input
// before the estimator has learned the model: embedding and rerank models
// (BERT and XLM-RoBERTa tokenizers) read natural-language text at 4 to 5 bytes
// per token in English, where the chat cold start assumes code-dense 3.2. The
// lower end keeps the estimate on the side of more tokens.
const poolingBytesPerToken = 4

// The special tokens a pooling model adds to every sequence it reads: [CLS]
// and [SEP] around an embedding input; up to four around a rerank's
// query-document pair (XLM-RoBERTa: <s> query </s></s> document </s>).
const (
	embeddingSpecialTokens = 2
	rerankSpecialTokens    = 4
)

// estimatePoolingTokens estimates the input tokens of an embedding or rerank
// request: token IDs as given; the text at the model's learned
// tokens-per-byte ratio, else at poolingBytesPerToken; and the special tokens
// of every sequence. It is what Infinity, whose usage counts characters, is
// charged.
func (h *Handlers) estimatePoolingTokens(model, capability string, in domain.PoolingInput) int {
	text := (in.TextBytes + poolingBytesPerToken - 1) / poolingBytesPerToken
	if h.estimator != nil {
		if ratio, ok := h.estimator.Learned(model); ok {
			text = int(math.Ceil(float64(in.TextBytes) * ratio))
		}
	}
	special := embeddingSpecialTokens
	if capability == domain.CapabilityReranker {
		special = rerankSpecialTokens
	}
	return in.TokenIDs + text + in.Segments*special
}

// passthroughAllowlist is the set of HTTP paths the router forwards to a backend
// agent (handled by Passthrough). This is the PUBLIC SECURITY BOUNDARY for the
// generic passthrough: any path not listed here is rejected at the router edge
// and never reaches an agent. Keep it NARROW and inference-only — never add a
// vLLM control-plane path such as /v1/load_lora_adapter, /sleep, /collective_rpc,
// or /metrics, which a caller could otherwise use to load arbitrary weights or
// stall the GPU.
var passthroughAllowlist = map[string]bool{
	"/v1/chat/completions":      true, // OpenAI Chat Completions
	"/v1/messages":              true, // Anthropic Messages API (e.g. Claude Code)
	"/v1/messages/count_tokens": true, // Anthropic token counting (stateless, read-only)
}

// callerIDs extracts the three billing/attribution identifiers from the Gin
// context. All three are set by middleware before handlers run; the defaults
// fire only when the router is called without the full middleware chain (e.g.
// in tests or direct local calls).
func callerIDs(c *gin.Context) (tenantID, keyID, deploymentID string) {
	tenantID = auth.AnonymousID
	if raw, ok := c.Get("tenant_id"); ok {
		if s, ok := raw.(string); ok && s != "" {
			tenantID = s
		}
	}
	keyID = auth.AnonymousID
	if raw, ok := c.Get("key_id"); ok {
		if s, ok := raw.(string); ok && s != "" {
			keyID = s
		}
	}
	// deployment_id is not available at request-entry time — the router derives it
	// from the selected agent's metadata after routing. Pre-routing metrics (auth
	// failures, rate limits, token limits) correctly carry "unset".
	deploymentID = "unset"
	return
}

// setRootSpanError sets the error status on the root HTTP span so Tempo's
// statusMessage is visible in Grafana dashboards. The status is re.Error():
// the router's own message, or only the code for an error from the backend,
// whose message can echo the prompt and goes to the client alone.
func setRootSpanError(c *gin.Context, re *domain.RouterError) {
	if span := trace.SpanFromContext(c.Request.Context()); span.IsRecording() {
		span.SetStatus(codes.Error, re.Error())
	}
}

// writeRouterError responds with a structured RouterErrorResponse, stamps the
// audit log with the error code, and marks the root HTTP span as ERROR with
// the message. Use this for every error return path so the Live Traces
// dashboard's Status and Error columns stay in sync with the HTTP status —
// a 400/401/404 without this call shows up as "OK" in Grafana because the
// span's OTEL status defaults to OK.
func writeRouterError(c *gin.Context, httpStatus int, code domain.ErrorCode, message string, source domain.ErrorSource) {
	re := domain.NewRouterError(code, message, source)
	c.Set(auditKeyErrorCode, string(code))
	setRootSpanError(c, re)
	c.JSON(httpStatus, domain.RouterErrorResponse{Error: re})
}

// abortWithRouterError is the middleware-side counterpart to writeRouterError
// that calls c.AbortWithStatusJSON so remaining handlers in the chain don't
// run. Matches the span / audit side effects so early-reject middleware
// failures (auth, rate limit) surface correctly in Grafana.
func abortWithRouterError(c *gin.Context, httpStatus int, code domain.ErrorCode, message string, source domain.ErrorSource) {
	re := domain.NewRouterError(code, message, source)
	c.Set(auditKeyErrorCode, string(code))
	setRootSpanError(c, re)
	c.AbortWithStatusJSON(httpStatus, domain.RouterErrorResponse{Error: re})
}

// copyBackendHeaders copies the backend's response headers to the client and
// keeps the router's request ID headers as the only values. Backends that
// echo X-Request-ID (for example vLLM with --enable-request-id-headers)
// would otherwise add a second copy, and an upstream's own
// X-Client-Request-ID would sit next to the client's. An upstream that
// returns its own ID (a cloud provider, or a backend that ignores ours, or a
// retry's ID: see domain.PendingRequest.ForwardID) keeps it visible in
// X-Upstream-Request-ID.
//
// With agent identity hidden (Isolation.HideAgentIdentity), only the headers
// that describe the body itself pass (identityFreeHeaders): a Server header,
// an engine's own headers or a proxy's would otherwise name the engine, its
// version or its host to every tenant.
func (hs *Handlers) copyBackendHeaders(c *gin.Context, src http.Header, requestID string) {
	if hs.isolation.HideAgentIdentity {
		src = keepHeaders(src, identityFreeHeaders)
	}
	h := c.Writer.Header()
	clientID := h.Get(headerClientRequestID)
	domain.CopyHttpHeaders(h, src)
	h.Del(headerUpstreamRequestID)
	h.Del(headerClientRequestID)
	if clientID != "" {
		h.Set(headerClientRequestID, clientID)
	}
	if up := src.Get(headerRequestID); up != "" && up != requestID {
		h.Set(headerUpstreamRequestID, up)
	}
	h.Set(headerRequestID, requestID)
}

// identityFreeHeaders are the backend response headers a client still gets
// when agent identity is hidden: what describes the body, and the request ID
// (X-Upstream-Request-ID is derived from it). Canonical names.
var identityFreeHeaders = map[string]bool{
	"Content-Type":                           true,
	"Content-Encoding":                       true,
	"Cache-Control":                          true,
	http.CanonicalHeaderKey(headerRequestID): true,
}

// keepHeaders returns the headers of src whose canonical name is in keep.
func keepHeaders(src http.Header, keep map[string]bool) http.Header {
	out := make(http.Header, len(keep))
	for k, vv := range src {
		if keep[http.CanonicalHeaderKey(k)] {
			out[k] = vv
		}
	}
	return out
}

// headerUpstreamRequestID carries the request ID an upstream returned when it
// differs from the router's.
const headerUpstreamRequestID = "X-Upstream-Request-ID"

// sseFlushingWriter wraps a gin.ResponseWriter and flushes after every Write so
// SSE chunks reach the client as soon as they arrive from the backend.
type sseFlushingWriter struct {
	http.ResponseWriter
	flusher http.Flusher
}

func (fw *sseFlushingWriter) Write(p []byte) (n int, err error) {
	n, err = fw.ResponseWriter.Write(p)
	if n > 0 {
		fw.flusher.Flush()
	}
	return
}

// SetEngineKVCapacity sets where a policy without admit_budget_tokens takes its
// occupancy budget from: the summed KV capacity of a model's healthy replicas.
func (h *Handlers) SetEngineKVCapacity(fn func(model string) int) { h.engineKVCapacity = fn }

// SetDefaultMaxInflight sets the requests in flight allowed per healthy
// replica of a model nothing else bounds; 0 leaves such models unbounded.
func (h *Handlers) SetDefaultMaxInflight(n int) { h.defaultMaxInflight = n }

// SetHealthyInScope wires the count of healthy agents serving a model inside
// a scope, used by the redirect decision for requests that carry a scope.
// Must be called before the server starts.
func (h *Handlers) SetHealthyInScope(f func(model string, scope domain.Scope) int) {
	h.healthyInScope = f
}

// PoolSignals are the per-pool counts the admission gates size themselves on:
// a pool is the shared replicas of a model, or the replicas reserved for one
// reservation (see domain.PoolKey). Each function takes the model and the
// pool (domain.SharedPool for the shared replicas).
type PoolSignals struct {
	// Healthy counts the healthy agents of the pool.
	Healthy func(model, pool string) int
	// KVCapacity sums the KV-cache size, in tokens, the pool's healthy
	// agents report.
	KVCapacity func(model, pool string) int
	// Pressure is the pool's mean KV-cache use and waiting requests.
	Pressure func(model, pool string) (kvUtil, waiting *float64)
}

// SetPoolSignals wires the per-pool counts. Must be called before the server
// starts.
func (h *Handlers) SetPoolSignals(p PoolSignals) { h.pools = p }

// requestPool is the request's pool: its key's reservation, or
// domain.SharedPool.
func requestPool(c *gin.Context) string { return c.GetString(ctxKeyReservation) }

// requestExternalFallback is the key's own provider account (BYOK), or nil.
func requestExternalFallback(c *gin.Context) *domain.ExternalFallback {
	v, _ := c.Get(ctxKeyExternalFallback)
	fb, _ := v.(*domain.ExternalFallback)
	return fb
}
