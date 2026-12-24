// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hivenet_router/internal/auth"
	bounded "hivenet_router/internal/logging"
	"hivenet_router/internal/metrics"

	"github.com/gin-gonic/gin"
	logging "github.com/ipfs/go-log/v2"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

var log = logging.Logger("api")

// lastAccessWriter is the bounded writer the most recent NewServer built
// its access logger with, so SyncAccessLog can drain it before a test
// reads the access log. Each Server also owns its writer and closes it.
var lastAccessWriter atomic.Pointer[bounded.BoundedWriter]

// accessLogSink returns the io.Writer the gin access logger writes to.
// It is a bounded, non-blocking writer around gin.DefaultWriter:
// when the container's stdout stops draining (a storage hang can stall the
// drain), access-log lines are dropped (counted via DroppedLines) instead
// of blocking the request goroutine. The v0.1.8 fix protected the /health
// probe (registered before the middleware); this protects every other
// endpoint that goes through the logging middleware. It wraps
// gin.DefaultWriter rather than os.Stdout so tests that redirect it
// (the e2e log-isolation suite writes access.log through it) keep working.
// Tests may also swap the sink itself to install a stalled underlying.
var accessLogSink = func() *bounded.BoundedWriter {
	w := bounded.NewBounded(gin.DefaultWriter, bounded.DefaultQueueSize)
	bounded.Register("access", w)
	lastAccessWriter.Store(w)
	return w
}

// SyncAccessLog waits (bounded) until the access log queue is fully
// drained to the underlying writer, so the access log holds every line
// written so far when it returns. Returns promptly for a healthy writer;
// call it after a batch of requests and before reading the access log
// (the e2e log-isolation tests do).
func SyncAccessLog() {
	if w := lastAccessWriter.Load(); w != nil {
		_ = w.Sync()
	}
}

// Server represents the HTTP API server
type Server struct {

	// Handles incoming HTTP requests and routes them to handlers.
	engine *gin.Engine

	// refused answers 404, through the audit, access-log and metrics
	// middleware, to a request a listener does not serve (SetAdminListener).
	refused *gin.Engine

	// Handlers holds all the HTTP handler functions.
	handlers *Handlers

	// TCP the server will listen on.
	port string

	// apiAuth authenticates requests to /v1/* endpoints.
	apiAuth auth.Provider

	// adminAuth authenticates requests to /admin/* endpoints.
	adminAuth auth.Provider

	// rateLimiter enforces per-key RPM and daily token limits on /v1/* endpoints.
	rateLimiter auth.RateLimiter

	// routerMetrics provides tenant quota gauge recording.
	routerMetrics *metrics.RouterMetrics

	// healthyAgentCount reports the live count of healthy agents serving a
	// model. QuotaMiddleware uses it to compute the effective per-minute
	// ceiling for per-model quotas as requests_per_minute_per_replica × replicas.
	//
	// May be nil. A nil counter does NOT disable per-model quota enforcement —
	// per-model keys remain enforced, but the per-replica multiplication is
	// skipped and requests_per_minute_per_replica is treated as a flat ceiling
	// for the (key, model) bucket. The "no live backends → skip quota and
	// let routing surface its own error" behaviour also stops applying when
	// the counter is nil (with no way to read replica count, we can't detect
	// the zero-replicas case). Production wiring always passes a non-nil
	// counter; tests sometimes omit it.
	healthyAgentCount func(model string) int

	// maxRequestBytes caps request body size on /v1/* inference endpoints.
	// <= 0 disables the limit. See BodyLimitMiddleware.
	maxRequestBytes int64

	// accessLogWriter is this server's bounded access-log writer. It owns the
	// drain goroutine, so Close stops it (instead of leaking one per Server).
	accessLogWriter *bounded.BoundedWriter

	// httpServer is the net/http server behind the gin engine. It is built in
	// NewServer (before Start runs in a goroutine) so Shutdown can reach it.
	httpServer *http.Server

	// adminServer, when set (SetAdminListener), serves /admin/* on its own
	// address, optionally over TLS (adminCerts), and httpServer no longer
	// does. Nil = /admin/* on httpServer, as before.
	adminServer *http.Server
	adminCerts  *CertReloader
	// httpCerts, when set (SetHTTPTLS), serves the HTTP API port over HTTPS.
	httpCerts *CertReloader
	// fatal is why a listener stopped while the router runs: Start returns
	// it, and the router exits so that its supervisor restarts it.
	fatal      atomic.Pointer[error]
	stopReload chan struct{}
	stopOnce   sync.Once
	// adminDown is set when the admin listener stops while the router runs:
	// /ready then answers 503, since key pushes and revocations no longer
	// reach this router.
	adminDown *atomic.Bool

	// httpLn and adminLn are the bound listeners (Listen), nil before.
	lnMu            sync.Mutex
	httpLn, adminLn net.Listener

	// inflight counts requests inside the middleware chain. Its defer runs
	// after AuditMiddleware's (registered later), so when it reaches zero every
	// served request has written its audit line. Shutdown waits on it after a
	// forced close, so those deferred writes are not cut off.
	inflight *atomic.Int64
	// inferenceInflight counts the inference requests (/v1 with a body: chat,
	// messages, embeddings, rerank, count_tokens) being served, held or
	// streamed: what a drain waits for, without the admin streams and probes.
	inferenceInflight atomic.Int64
	// admittedInflight counts, of those, the requests that passed the
	// checks up to the quota (authentication, body, model, quota): the
	// router's load for an autoscaler. A request still sending its body, or
	// one the quota refuses, is not load a new router would take.
	admittedInflight atomic.Int64
	// clientBodyTimeout and clientWriteTimeout (nanoseconds; 0 = none) bound
	// a client that sends its request body, or reads its answer, too slowly
	// (SetClientTimeouts).
	clientBodyTimeout  atomic.Int64
	clientWriteTimeout atomic.Int64
	// readyReason says why /ready answers 503 now, "" when it answers 200.
	readyReason func() string
}

// InferenceInFlight returns how many inference requests are being served,
// held or streamed now, from their first byte: what a drain waits for.
func (s *Server) InferenceInFlight() int64 { return s.inferenceInflight.Load() }

// AdmittedInFlight returns how many inference requests that passed the quota
// are being served, held or streamed now: the router's load.
func (s *Server) AdmittedInFlight() int64 { return s.admittedInflight.Load() }

// Ready reports whether /ready answers 200 now.
func (s *Server) Ready() bool { return s.readyReason == nil || s.readyReason() == "" }

// SetClientTimeouts bounds the two things a client can keep a request open
// with for as long as it likes: sending the request body (body: the whole
// body must arrive within it) and reading the answer (write: each write to
// the client must go through within it, so a stream may last as long as it
// produces output the client takes). 0 removes a bound. Only the client that
// is slow pays: its request ends, with 408 for a body that did not arrive.
// Without them such a request is counted in flight for ever, which holds
// every drain to its full grace and inflates the load an autoscaler reads.
func (s *Server) SetClientTimeouts(body, write time.Duration) {
	s.clientBodyTimeout.Store(int64(max(body, 0)))
	s.clientWriteTimeout.Store(int64(max(write, 0)))
}

// clientWriteDeadline ends, on the HTTP API port, the answer of a client that
// keeps it waiting for clientWriteTimeout (see deadlineWriter). The deadline
// is set when the request starts, before each write and flush with what is
// left of the wait, and once more when the handler returns, for the server's
// final flush.
func (s *Server) clientWriteDeadline(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d := time.Duration(s.clientWriteTimeout.Load())
		if d <= 0 {
			next.ServeHTTP(w, r)
			return
		}
		dw := &deadlineWriter{ResponseWriter: w, rc: http.NewResponseController(w), d: d}
		_ = dw.rc.SetWriteDeadline(time.Now().Add(d))
		defer dw.finish()
		next.ServeHTTP(dw, r)
	})
}

// errClientNotReading is what a write gets once the client has kept the
// answer waiting for the whole write timeout.
var errClientNotReading = errors.New("the client is not reading its answer")

// deadlineWriter ends the answer of a client that does not read it.
//
// It adds up the time writes spend waiting for the client's connection to
// take them. A write the connection takes at once shows the client has
// caught up and starts the count again. Once writes have waited d in a row,
// the answer is over: that write and every later one fail at once, so the
// handler returns and the connection is closed.
//
// One write blocked for d is the simple case. Counting the wait of several
// writes also ends a client that takes a few bytes now and then: its buffers
// go on absorbing a little, each write gets through within d, and with a
// deadline per write the request would stay open, and keep a router from
// stopping, for as long as that client liked.
type deadlineWriter struct {
	http.ResponseWriter
	rc *http.ResponseController
	d  time.Duration

	mu     sync.Mutex
	waited time.Duration // time writes spent waiting since the client last kept up
	dead   bool
}

// slowWrite is the least a write takes to count as waiting for the client.
func (w *deadlineWriter) slowWrite() time.Duration { return min(time.Second, w.d/4) }

// begin gives the next write what is left of the wait, or reports that the
// answer is over.
func (w *deadlineWriter) begin() (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dead {
		return time.Time{}, false
	}
	now := time.Now()
	_ = w.rc.SetWriteDeadline(now.Add(w.d - w.waited))
	return now, true
}

// end counts what a write took.
func (w *deadlineWriter) end(start time.Time, err error) {
	took := time.Since(start)
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case err != nil:
		w.dead = true
	case took >= w.slowWrite():
		if w.waited += took; w.waited >= w.d {
			w.dead = true
		}
	default:
		w.waited = 0
	}
	if w.dead {
		// Whatever is still written to this connection fails at once.
		_ = w.rc.SetWriteDeadline(time.Now())
	}
}

func (w *deadlineWriter) Write(p []byte) (int, error) {
	start, ok := w.begin()
	if !ok {
		return 0, errClientNotReading
	}
	n, err := w.ResponseWriter.Write(p)
	w.end(start, err)
	return n, err
}

// Flush implements http.Flusher, which streamed responses need.
func (w *deadlineWriter) Flush() {
	start, ok := w.begin()
	if !ok {
		return
	}
	w.end(start, w.rc.Flush())
}

// finish leaves the server the write timeout to send the end of an answer
// that was read; for one that was not, nothing more is waited for.
func (w *deadlineWriter) finish() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.dead {
		_ = w.rc.SetWriteDeadline(time.Now().Add(w.d))
	}
}

// Unwrap lets http.ResponseController reach the connection.
func (w *deadlineWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// adminStreamRecheck is how often a long-lived admin stream re-checks its
// caller's credential, unless SetAdminStreamRecheckInterval changes it.
const adminStreamRecheck = 25 * time.Second

// SetAdminStreamRecheckInterval sets how often a long-lived admin stream
// re-checks its caller's credential (0 or less keeps the default). Call
// before the server starts.
func (s *Server) SetAdminStreamRecheckInterval(every time.Duration) {
	if s.handlers != nil && every > 0 {
		s.handlers.recheck.every = every
	}
}

// SetTrustedProxies sets the proxies (addresses or CIDRs) whose
// X-Forwarded-For and X-Real-IP give the client's address, for the audit and
// access logs. nil or empty: no proxy is trusted, and the client's address is
// the connection's, so a client cannot put another address in those logs.
// Call before the server starts.
func (s *Server) SetTrustedProxies(proxies []string) error {
	if len(proxies) == 0 {
		proxies = nil
	}
	// Both engines: the refused one answers the requests a listener does not
	// serve (SetAdminListener), and logs and audits them too.
	for _, e := range []*gin.Engine{s.engine, s.refused} {
		if err := e.SetTrustedProxies(proxies); err != nil {
			return err
		}
	}
	return nil
}

// StartDrain marks the server as shutting down (see Handlers.StartDrain).
func (s *Server) StartDrain() {
	if s.handlers != nil {
		s.handlers.StartDrain()
	}
}

// EndDemandFeed ends the demand feeds (see Handlers.EndDemandFeed).
func (s *Server) EndDemandFeed() {
	if s.handlers != nil {
		s.handlers.EndDemandFeed()
	}
}

// Draining reports whether the server is shutting down.
func (s *Server) Draining() bool { return s.handlers != nil && s.handlers.Draining() }

// NewServer creates a new HTTP server (Follows a "constructor" pattern).
// healthyAgentCount may be nil — per-model RPM quotas remain enforced but the
// per-replica scaling is disabled (per_replica acts as a flat ceiling). The
// legacy flat path does not consult healthyAgentCount at all and is unaffected.
func NewServer(handlers *Handlers, port string, apiAuth, adminAuth auth.Provider, rateLimiter auth.RateLimiter, m *metrics.RouterMetrics, healthyAgentCount func(model string) int, maxRequestBytes int64) *Server {

	// Set Gin to "release" mode (production).
	gin.SetMode(gin.ReleaseMode)

	// Create a new Gin engine *without* any default middleware.
	engine := gin.New()

	// Register /health BEFORE the global middleware so the liveness probe is
	// independent of the request pipeline, and in particular of the logging
	// pipeline. The access logger writes a line for every request that goes
	// through the middleware; when the container's stdout stops draining (the
	// audit log is the main volume on it — a storage hang can stall the
	// drain), that write blocks the request's goroutine, and a probe that
	// shares the pipeline times out while liveness kills a router that is
	// otherwise serving fine. The handler itself is a pure
	// 200 {"status":"ok"}; registering it first means it does no log writes
	// at all, so a stalled drain can never hold the probe's response.
	engine.GET("/health", handlers.Liveness)

	// GET /ready is the readiness probe: it reports 503 while the audit sink
	// cannot keep up and the router is rejecting audited requests, so a load
	// balancer can stop sending traffic to this replica. It is registered
	// before the middleware, like /health, so it is neither gated nor audited.
	adminDown := &atomic.Bool{}
	readyReason := func() string {
		switch {
		case handlers != nil && handlers.Draining():
			return "shutting down"
		case !AuditReady():
			return "audit log unavailable"
		case adminDown.Load():
			return "admin API unavailable"
		case handlers != nil && handlers.waitingFor != nil:
			return handlers.waitingFor()
		}
		return ""
	}
	engine.GET("/ready", func(c *gin.Context) {
		if reason := readyReason(); reason != "" {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unready", "reason": reason})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})

	// Attach global middleware. Order matters:
	//   1. RequestIDMiddleware  — assigns X-Request-ID before anything else reads it
	//   2. AuditMiddleware      — must run after RequestIDMiddleware (reads request_id)
	//                             and before RecoveryMiddleware (defer fires after panic recovery)
	//   3. LoggerWithFormatter  — logs method/path/status; Authorization header excluded
	//   4. RecoveryMiddleware   — converts panics to 500 responses
	//   5. CORSMiddleware       — sets CORS headers
	accessLog := accessLogSink()
	inflight := &atomic.Int64{}
	recorded := []gin.HandlerFunc{
		// Count in-flight requests (outermost, so its defer runs last). See
		// Server.Shutdown.
		func(c *gin.Context) {
			inflight.Add(1)
			defer inflight.Add(-1)
			c.Next()
		},
		otelgin.Middleware("hivenet-router"),
		REDMiddleware(m),
		TraceResponseMiddleware(),
		RequestIDMiddleware(),
		AuditMiddleware(),
		// The access logger writes to a bounded non-blocking writer
		// (accessLogSink) over stdout, never directly to the pipe: a stalled
		// drain drops lines instead of blocking the request that produced them.
		gin.LoggerWithConfig(gin.LoggerConfig{
			Formatter: AccessLogFormatter,
			Output:    accessLog,
		}),
		RecoveryMiddleware(),
	}
	engine.Use(recorded...)
	engine.Use(CORSMiddleware())

	// refused answers 404 to what a listener does not serve (SetAdminListener)
	// through the same middleware as every other request, CORS aside, so a
	// probe for /admin on the HTTP API port is audited, logged and counted.
	// It has no routes, so it never redirects.
	refused := gin.New()
	refused.Use(recorded...)
	// No proxy is trusted until SetTrustedProxies says otherwise, on both
	// engines: gin.New trusts every proxy, so a client's own X-Forwarded-For
	// would reach the audit log.
	_ = engine.SetTrustedProxies(nil)
	_ = refused.SetTrustedProxies(nil)

	// Create the Server struct and populate its fields.
	s := &Server{
		engine:            engine,
		handlers:          handlers,
		port:              port,
		apiAuth:           apiAuth,
		adminAuth:         adminAuth,
		rateLimiter:       rateLimiter,
		routerMetrics:     m,
		healthyAgentCount: healthyAgentCount,
		maxRequestBytes:   maxRequestBytes,
		accessLogWriter:   accessLog,
		refused:           refused,
		// ReadHeaderTimeout only bounds reading a request's headers, so it
		// does not cut a long request body or a streamed response.
		httpServer: &http.Server{
			Addr: port, Handler: unreadBodyCloser(engine), ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout: httpIdleTimeout, MaxHeaderBytes: maxHeaderBytes,
			ErrorLog: serverErrorLog, DisableGeneralOptionsHandler: true,
		},
		inflight:    inflight,
		adminDown:   adminDown,
		readyReason: readyReason,
	}
	// Every answer of the HTTP API port goes through the write deadline
	// (SetClientTimeouts; none until it is set).
	s.httpServer.Handler = unreadBodyCloser(s.clientWriteDeadline(engine))

	// A long-lived admin stream re-checks its caller's credential and scope,
	// so a token removed from the admin tokens file, or no longer allowed on
	// the stream's route, does not keep a stream it opened before.
	if handlers != nil && adminAuth != nil {
		handlers.SetAdminStreamRecheck(adminStreamRecheck, AdminStreamAllowed(adminAuth))
	}

	// Register all HTTP routes/endpoints (Keep routing logic separate from startup).
	s.registerRoutes()

	// Return the fully initialized server.
	return s
}

// AccessLogFormatter is the standard gin access-log line. The Authorization
// header is deliberately excluded, and a cross-site redirect token in the
// query string is redacted: gin logs path?query, and a token in a log line is
// a usable credential until it expires.
func AccessLogFormatter(param gin.LogFormatterParams) string {
	return fmt.Sprintf("[GIN] %v | %3d | %13v | %15s | %-7s %#v\n%s",
		param.TimeStamp.Format("2006/01/02 - 15:04:05"),
		param.StatusCode,
		param.Latency,
		param.ClientIP,
		param.Method,
		redactPath(param.Path),
		param.ErrorMessage,
	)
}

// registerRoutes defines all HTTP routes for the API.
//
// Note: GET /health (the public liveness probe) is registered in NewServer
// BEFORE the global middleware so it never depends on the logging pipeline.
// Everything else registered here goes through it.
func (s *Server) registerRoutes() {

	// /v1/* — OpenAI-compatible API, protected by apiAuth.
	//
	// Quota enforcement applies to inference verbs only. Metadata reads
	// (/models, /models/*model) have no request body, no agent dispatch, and
	// no model name to gate against — wrapping them in QuotaMiddleware would
	// make peekModel resolve to "" and trip the strict per-model enumeration
	// check, 429-ing every discovery call for any key that uses per_model
	// quotas (HAI-231). Clients need /models reachable before they can pick a
	// model to call, which is also how OpenAI / Anthropic expose it.
	v1 := s.engine.Group("/v1")
	v1.Use(AuthMiddleware(s.apiAuth))
	{
		// GET /v1/models — list all models currently served by registered agents
		v1.GET("/models", s.handlers.ListModels)

		// GET /v1/models/:model — per-model detail with full agent breakdown
		v1.GET("/models/*model", s.handlers.GetModel)
	}

	inference := v1.Group("")
	inference.Use(func(c *gin.Context) {
		s.inferenceInflight.Add(1)
		defer s.inferenceInflight.Add(-1)
		// When this request's context ends, and when this server force-closed
		// its connections: a request cut by the shutdown is told apart from
		// a client that left (cutByShutdown), with or without billing.
		ended := &atomic.Int64{}
		c.Set(ctxKeyCtxEnded, ended)
		if s.handlers != nil {
			c.Set(ctxKeyForceClosedAt, &s.handlers.forceClosedAt)
		}
		stopWatch := context.AfterFunc(c.Request.Context(), func() { ended.Store(time.Now().UnixNano()) })
		defer stopWatch()
		c.Next()
		// A request the shutdown cut is not a success: say so in the audit
		// log and the HTTP metrics. A stream keeps the 200 it already sent,
		// with the error code; a request that answered nothing is recorded
		// as 503 (nothing reaches the client: its connection is closed).
		if c.Request.Context().Err() != nil && cutByShutdown(c) {
			c.Set(auditKeyErrorCode, auditShutdownCut)
			if !c.Writer.Written() {
				c.Status(http.StatusServiceUnavailable)
			}
		}
	})
	// Cap body size before quota/handler work buffers the payload into memory.
	inference.Use(BodyLimitMiddleware(s.maxRequestBytes, func() time.Duration { return time.Duration(s.clientBodyTimeout.Load()) }))
	// Exactly one JSON object, checked once here: every later step reads and
	// edits the body as one object.
	inference.Use(JSONObjectBody())
	// The router and the backend must read the same fields: a repeated or
	// differently cased top-level name is refused before anything reads it.
	inference.Use(UnambiguousFields())
	// A request that arrived with a cross-site redirect token must carry the
	// exact body the token was issued for (refused before quota is spent), and
	// is routed on the token's model. No-op for other requests.
	inference.Use(s.handlers.RedirectTarget())
	// Resolve the routing strategy from the key and X-Hivenet-Routing-Strategy:
	// a strategy the key does not allow is refused before quota is spent, and
	// a redirect below carries the client's choice in its token.
	inference.Use(s.handlers.RoutingStrategy())
	// Resolve the scope from X-Hivenet-Scope and the key's scope_max /
	// home_country: a scope wider than the key allows is refused before
	// quota; the redirect decision and the agent choice stay inside it.
	inference.Use(s.handlers.Scope())
	// Resolve semantic aliases (model: "auto") to a concrete model before quota,
	// so quota, authorization, admission and routing all see the resolved model.
	// A no-op map lookup for concrete model names.
	inference.Use(s.handlers.AliasMiddleware())
	// A model outside the key's allowlist is refused here, on the model the
	// request will be served as, before any quota is charged, a model is
	// woken or a redirect is issued: always a 403 that costs nothing.
	inference.Use(s.handlers.ModelACL())
	// Cross-site redirect: a model with no healthy agent here, served by a
	// sibling site, gets a 307 now — on the concrete model, before quota,
	// so the redirecting router charges nothing. No-op when disabled.
	inference.Use(s.handlers.RedirectDecision())
	inference.Use(QuotaMiddlewareWithReplicas(s.rateLimiter, s.routerMetrics, s.handlers.QuotaReplicas(s.healthyAgentCount)))
	// From here on the request is load (AdmittedInFlight): it has a body,
	// a model its key may use, and room in its quota.
	inference.Use(func(c *gin.Context) {
		s.admittedInflight.Add(1)
		defer s.admittedInflight.Add(-1)
		c.Next()
	})
	// Billing admission (off unless configured): a tenant the billing
	// service refuses is answered here, before a scaled-to-zero model is
	// woken for it or any capacity is reserved.
	inference.Use(s.handlers.BillingAdmit())
	// Hold a request for a model that is scaled to zero here until it wakes:
	// after the redirect (a warm sibling is better than a wait) and the quota
	// check (an over-quota key is refused at once), before the handler's
	// capacity gates, which need the agents that woke. No-op when disabled.
	inference.Use(s.handlers.WakeHold())
	{
		// Generic allowlisted passthrough: routed by top-level "model" and
		// forwarded verbatim to the backend's native endpoint at the same path.
		// The set of accepted paths is passthroughAllowlist in handlers.go (the
		// public security boundary). OpenAI Chat Completions and the Anthropic
		// Messages API (e.g. Claude Code) share this single mechanism.
		inference.POST("/chat/completions", s.handlers.Passthrough)
		inference.POST("/messages", s.handlers.Passthrough)
		inference.POST("/messages/count_tokens", s.handlers.Passthrough)

		// POST /v1/embeddings — forward to a healthy embedding agent
		inference.POST("/embeddings", s.handlers.Embeddings)

		// POST /v1/rerank — forward to a healthy reranking agent
		inference.POST("/rerank", s.handlers.Rerank)
	}

	// /admin/* — operational visibility, protected by adminAuth middleware.
	admin := s.engine.Group("/admin")
	admin.Use(AuthMiddleware(s.adminAuth), AdminScope())
	{
		// GET /admin/health — full router status: agent count, health, queue depth, per-agent list
		admin.GET("/health", s.handlers.AdminHealth)

		// GET /admin/routing-table — full routing table snapshot (all metrics, SRTT, hardware, engine)
		admin.GET("/routing-table", s.handlers.ListRoutingTable)

		// GET /admin/registration-stream — long-lived SSE feed of agent
		// registration deltas, for consumers that need to react to an agent
		// arriving or leaving faster than polling the routing table allows.
		admin.GET("/registration-stream", s.handlers.RegistrationStream)

		// GET /admin/demand-stream — long-lived SSE feed of the pending
		// demand per model, for an autoscaler that wakes a model scaled to
		// zero as soon as a request is held for it.
		admin.GET("/demand-stream", s.handlers.DemandStream)

		// GET /admin/storage — BadgerDB key counts, disk size, GC status
		admin.GET("/storage", s.handlers.StorageInfo)

		// GET /admin/models           — operator view of every model served by registered agents (no per-key filter)
		// GET /admin/models/*model    — operator detail view for a single model
		// Mirrors /v1/models{,/:model} but unfiltered; admin auth gates these.
		admin.GET("/models", s.handlers.AdminListModels)
		admin.GET("/models/*model", s.handlers.AdminGetModel)

		// POST /admin/metrics/reset — clear persisted lifetime per-agent counters
		// (disk + memory + Prometheus series) so dashboards start from a clean baseline
		admin.POST("/metrics/reset", s.handlers.ResetMetrics)

		// GET /admin/policy  — returns the currently active routing policy as JSON
		admin.GET("/policy", s.handlers.GetPolicy)

		// PUT /admin/policy  — replaces the active routing policy with a YAML body (ephemeral)
		admin.PUT("/policy", s.handlers.PutPolicy)

		// GET    /admin/policy/models        — list all named policy documents
		// GET    /admin/policy/models/*name  — get a policy document by name
		// PUT    /admin/policy/models/*name  — create or replace a named policy document (YAML body, ephemeral)
		// DELETE /admin/policy/models/*name  — remove a named policy document
		admin.GET("/policy/models", s.handlers.GetModelPolicies)
		admin.GET("/policy/models/*name", s.handlers.GetModelPolicy)
		admin.PUT("/policy/models/*name", s.handlers.PutModelPolicy)
		admin.DELETE("/policy/models/*name", s.handlers.DeleteModelPolicy)

		// GET    /admin/api-keys              — list all active API keys (dynamic mode)
		// GET    /admin/api-keys/:id          — get a single API key by ID (dynamic mode)
		// PUT    /admin/api-keys/:id          — add or update a single API key (dynamic mode)
		// DELETE /admin/api-keys/:id          — revoke an API key (dynamic mode)
		// POST /admin/api-keys/replace        — atomically replace the entire key registry (dynamic mode)
		// GET  /admin/api-keys/version        — current registry version and key count (dynamic mode)
		// POST /admin/api-keys/replace-owners — replace the keys of many owners in one call (dynamic, multi-tenant)
		// GET  /admin/api-keys/owners         — every owner's version and key count (dynamic, multi-tenant)
		// POST /admin/api-keys/owners         — remove the keys of owners not in the live list (dynamic, multi-tenant)
		admin.GET("/api-keys", s.handlers.ListAPIKeys)
		admin.GET("/api-keys/:id", s.handlers.GetAPIKey)
		admin.PUT("/api-keys/:id", s.handlers.UpsertAPIKey)
		admin.DELETE("/api-keys/:id", s.handlers.DeleteAPIKey)
		admin.POST("/api-keys/replace", s.handlers.ReplaceAPIKeys)
		admin.POST("/api-keys/replace-owners", s.handlers.ReplaceAPIKeyOwners)
		admin.GET("/api-keys/version", s.handlers.GetAPIKeyVersion)
		admin.GET("/api-keys/owners", s.handlers.ListAPIKeyOwners)
		admin.POST("/api-keys/owners", s.handlers.ReconcileAPIKeyOwners)

		// GET  /admin/sibling-map — this site's ID and the current sibling map
		// POST /admin/sibling-map — replace the sibling map (versioned; 409 if older)
		// Both answer 501 unless cross-site redirect is enabled (HIVENET_ROUTER_SITE_ID).
		admin.GET("/sibling-map", s.handlers.GetSiblingMap)
		admin.POST("/sibling-map", s.handlers.ReplaceSiblingMap)
	}
}

// Timeouts of the HTTP servers. readHeaderTimeout bounds reading a
// request's headers (and, on the admin listener, the TLS handshake) so a
// client that opens a connection and sends nothing cannot hold it.
// adminIdleTimeout closes an idle keep-alive connection to the admin
// listener. Neither server has a read or write timeout: they would cut a
// long-lived SSE stream (/admin/registration-stream, streamed completions).
const (
	readHeaderTimeout = 10 * time.Second
	adminIdleTimeout  = 120 * time.Second
	// httpIdleTimeout closes an idle keep-alive connection to the HTTP API
	// port. It is longer than the idle timeout of the usual proxies in front
	// (60 to 90 s), so the proxy closes first and never reuses a connection
	// the router is closing.
	httpIdleTimeout = 180 * time.Second
	// maxHeaderBytes bounds a request's line and headers (net/http's default
	// is 1 MiB): the method and the path label logs and metrics.
	maxHeaderBytes = 64 << 10
	// unreadBodyGrace is how long the server waits for the rest of a body
	// the handler did not read (a request refused before its body, such as a
	// 401), before it answers and closes the connection.
	unreadBodyGrace = time.Second
	// maxAdminConns bounds the connections the admin listener serves at
	// once. Its callers are a handful of services; the bound keeps a flood
	// of connections or TLS handshakes from taking the CPU of the client path.
	maxAdminConns = 256
)

// serverErrorLog sends net/http's own log lines (a failed TLS handshake, a
// probe that connects and closes) to the router's logger at debug level,
// instead of raw lines on stderr that anyone reaching a port can produce.
var serverErrorLog = stdlog.New(debugLogWriter{}, "", 0)

type debugLogWriter struct{}

func (debugLogWriter) Write(p []byte) (int, error) {
	log.Debugf("http server: %s", strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// bodyTracker records whether a request body was read to its end.
type bodyTracker struct {
	io.ReadCloser
	done bool
}

func (b *bodyTracker) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.done = true // io.EOF, or an error after which nothing more is read
	}
	return n, err
}

// unreadBodyCloser bounds what net/http does when a handler returns without
// reading the request body (a request refused before its body: 401, 404,
// 413). net/http then reads the rest of the body before it writes the
// answer, with no deadline, so a client that declares a body and never sends
// it would hold the connection and its goroutine for ever, without a key.
// The read gets unreadBodyGrace; a body still missing closes the connection
// after the answer. A body the handler read is not touched, so a long
// request body or a streamed response is never cut.
func unreadBodyCloser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil || r.Body == http.NoBody {
			next.ServeHTTP(w, r)
			return
		}
		bt := &bodyTracker{ReadCloser: r.Body}
		r.Body = bt
		next.ServeHTTP(w, r)
		if !bt.done {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(unreadBodyGrace))
		}
	})
}

// limitListener accepts at most n connections at once: Accept waits for a
// connection to close when n are open.
type limitListener struct {
	net.Listener
	sem chan struct{}
}

func newLimitListener(ln net.Listener, n int) net.Listener {
	return &limitListener{Listener: ln, sem: make(chan struct{}, n)}
}

func (l *limitListener) Accept() (net.Conn, error) {
	l.sem <- struct{}{}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.sem
		return nil, err
	}
	return &limitConn{Conn: c, release: func() { <-l.sem }}, nil
}

type limitConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

// SetAdminListener moves the admin API to its own listener at addr: from
// then on /admin/* is served only there, and the HTTP API port answers it 404
// like an unknown path; the admin listener answers 404 to everything else.
// Both listeners answer 404 to a path that is not canonical (see
// canonicalPath). With certs the admin listener serves HTTPS (TLS 1.2
// minimum) and re-reads the certificate every CertReloadInterval. Call it
// before Listen or Start.
func (s *Server) SetAdminListener(addr string, certs *CertReloader) {
	// The HTTP API port keeps the write timeout of its clients' answers:
	// without it here, a router with an admin listener would never end the
	// answer of a client that does not read.
	s.httpServer.Handler = unreadBodyCloser(s.clientWriteDeadline(s.onlyPaths(false)))
	s.adminServer = &http.Server{
		Addr:                         addr,
		Handler:                      unreadBodyCloser(s.onlyPaths(true)),
		ReadHeaderTimeout:            readHeaderTimeout,
		IdleTimeout:                  adminIdleTimeout,
		MaxHeaderBytes:               maxHeaderBytes,
		ErrorLog:                     serverErrorLog,
		DisableGeneralOptionsHandler: true,
	}
	s.adminCerts = certs
	if certs != nil {
		s.adminServer.TLSConfig = certs.TLSConfig()
		if s.stopReload == nil {
			s.stopReload = make(chan struct{})
		}
	}
}

// SetHTTPTLS serves the HTTP API port over HTTPS (TLS 1.2 minimum, HTTP/1.1
// as without TLS) with certs, re-read every CertReloadInterval, so that API
// keys and prompts do not cross the network in clear between a proxy and the
// router. Call it before Listen or Start.
func (s *Server) SetHTTPTLS(certs *CertReloader) {
	s.httpCerts = certs
	cfg := certs.TLSConfig()
	cfg.NextProtos = []string{"http/1.1"}
	s.httpServer.TLSConfig = cfg
	if s.stopReload == nil {
		s.stopReload = make(chan struct{})
	}
}

// HealthHandler serves GET /health and GET /ready as the HTTP API port does,
// and 404 for anything else: for a listener that only probes reach (the
// metrics port), so the HTTP API port need not be open to them.
func (s *Server) HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || (r.URL.Path != "/health" && r.URL.Path != "/ready") {
			http.NotFound(w, r)
			return
		}
		s.engine.ServeHTTP(w, r)
	})
}

// canonicalPath reports whether p is an absolute path with no empty, "." or
// ".." segment (a trailing slash is allowed). p is the request's decoded
// path (URL.Path), the one gin routes on, so a percent-encoded dot segment
// (%2e%2e) or slash (%2F) is checked too. On a canonical path the prefix
// that decides the listener is the prefix gin routes on: "/v1/models/../../admin"
// cannot be served by an admin route on the HTTP API port, nor
// "/admin/models/../../x" by a non-admin route on the admin listener.
func canonicalPath(p string) bool {
	if !strings.HasPrefix(p, "/") {
		return false
	}
	segs := strings.Split(p[1:], "/")
	for i, seg := range segs {
		switch seg {
		case ".", "..":
			return false
		case "":
			if i != len(segs)-1 {
				return false
			}
		}
	}
	return true
}

// isAdminPath reports whether a canonical request path is under /admin.
func isAdminPath(p string) bool {
	return p == "/admin" || strings.HasPrefix(p, "/admin/")
}

// onlyPaths serves the canonical admin paths (admin=true) or the canonical
// other paths (admin=false) through the router, and answers 404 to the rest
// through s.refused, so the refusal is audited and counted like any request.
// The choice is made before gin routes the request, on the path gin routes
// on.
func (s *Server) onlyPaths(admin bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if !canonicalPath(p) || isAdminPath(p) != admin {
			s.refused.ServeHTTP(w, r)
			return
		}
		s.engine.ServeHTTP(w, r)
	})
}

// Close stops the server's bounded access-log drain goroutine and the admin
// certificate reload. Call it on shutdown (the HTTP server itself is stopped
// by Shutdown, or by the process exiting).
func (s *Server) Close() {
	s.stopCertReload()
	if s.accessLogWriter != nil {
		_ = s.accessLogWriter.Close()
	}
}

func (s *Server) stopCertReload() {
	if s.stopReload != nil {
		s.stopOnce.Do(func() { close(s.stopReload) })
	}
}

// ServeHTTP serves one request through the full middleware chain and route
// table, exactly as the HTTP API port does over TCP. Tests use it to exercise
// the real wiring (auth groups, middleware order) without opening a port.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.httpServer.Handler.ServeHTTP(w, r)
}

// AdminHandler is what the admin listener serves (nil without
// SetAdminListener). Tests use it like ServeHTTP.
func (s *Server) AdminHandler() http.Handler {
	if s.adminServer == nil {
		return nil
	}
	return s.adminServer.Handler
}

// Routes returns every registered method+path. Tests walk it so that a new
// route cannot be added outside the expected auth group unnoticed.
func (s *Server) Routes() gin.RoutesInfo {
	return s.engine.Routes()
}

// Listen binds the HTTP API port and, with SetAdminListener, the admin
// listener, without serving yet. A port that cannot be bound is an error and
// leaves nothing bound, so a caller can refuse to start before anything runs.
// Calling it again does nothing.
func (s *Server) Listen() error {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if s.httpLn != nil {
		return nil
	}
	ln, err := net.Listen("tcp", listenAddr(s.httpServer.Addr))
	if err != nil {
		return fmt.Errorf("HTTP API listener %s: %w", s.httpServer.Addr, err)
	}
	var adminLn net.Listener
	if s.adminServer != nil {
		if adminLn, err = net.Listen("tcp", listenAddr(s.adminServer.Addr)); err != nil {
			_ = ln.Close()
			return fmt.Errorf("admin listener %s: %w", s.adminServer.Addr, err)
		}
	}
	if adminLn != nil {
		adminLn = newLimitListener(adminLn, maxAdminConns)
	}
	s.httpLn, s.adminLn = ln, adminLn
	return nil
}

// listenAddr is the address net/http listens on for addr ("" = port 80).
func listenAddr(addr string) string {
	if addr == "" {
		return ":http"
	}
	return addr
}

// Start serves the HTTP API, and the admin API with SetAdminListener, on the
// listeners Listen bound (it calls Listen first if needed, and returns its
// error). It blocks until Shutdown is called or the HTTP API listener fails;
// a graceful shutdown returns nil. When the HTTP API listener fails the
// admin listener is closed too, so a router never serves its admin API alone.
func (s *Server) Start() error {
	if err := s.Listen(); err != nil {
		return err
	}
	s.lnMu.Lock()
	httpLn, adminLn := s.httpLn, s.adminLn
	s.lnMu.Unlock()
	if adminLn != nil {
		go s.ServeAdmin(adminLn)
	}
	var err error
	if s.httpCerts != nil {
		go s.httpCerts.Run(CertReloadInterval, s.stopReload)
		log.Infof("HTTP API starting on %s (HTTPS, certificate expires %s)", httpLn.Addr(), s.httpCerts.NotAfter().UTC().Format(time.RFC3339))
		err = s.httpServer.ServeTLS(httpLn, "", "")
	} else {
		log.Infof("HTTP API starting on %s", httpLn.Addr())
		err = s.httpServer.Serve(httpLn)
	}
	if errors.Is(err, http.ErrServerClosed) {
		if fatal := s.fatal.Load(); fatal != nil {
			return *fatal // the admin listener stopped: see ServeAdmin
		}
		return nil
	}
	if s.adminServer != nil {
		s.stopCertReload()
		_ = s.adminServer.Close()
	}
	return err
}

// HTTPAddr and AdminAddr are the bound addresses (nil before Listen, and
// AdminAddr without an admin listener).
func (s *Server) HTTPAddr() net.Addr {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	return addrOf(s.httpLn)
}

// AdminAddr: see HTTPAddr.
func (s *Server) AdminAddr() net.Addr {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	return addrOf(s.adminLn)
}

func addrOf(ln net.Listener) net.Addr {
	if ln == nil {
		return nil
	}
	return ln.Addr()
}

// ServeAdmin serves the admin API (SetAdminListener) on ln until Shutdown or
// until ln fails, which makes /ready answer 503 and Start return the error. Start calls it with the
// listener Listen bound.
func (s *Server) ServeAdmin(ln net.Listener) {
	var err error
	if s.adminCerts != nil {
		go s.adminCerts.Run(CertReloadInterval, s.stopReload)
		log.Infof("Admin API starting on %s (HTTPS, certificate expires %s)", ln.Addr(), s.adminCerts.NotAfter().UTC().Format(time.RFC3339))
		err = s.adminServer.ServeTLS(ln, "", "")
	} else {
		log.Infof("Admin API starting on %s (plain HTTP)", ln.Addr())
		err = s.adminServer.Serve(ln)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		// Key pushes and revocations no longer reach this router, and nothing
		// would bring the listener back: report not ready and stop the HTTP
		// API too, so Start returns the error and the router exits. Its
		// supervisor restarts it, and it serves again once it has its keys.
		s.adminDown.Store(true)
		err = fmt.Errorf("admin API server stopped: %w", err)
		s.fatal.Store(&err)
		log.Errorf("%v; reporting not ready and stopping", err)
		_ = s.httpServer.Close()
	}
}

// Shutdown stops accepting new requests and waits for in-flight requests to
// finish (bounded by ctx). Call it before SyncAuditLog so every request that
// was served has written its audit line. Long-lived SSE streams do not become
// idle, so once ctx expires the remaining connections are force-closed; their
// handlers return (the request context is cancelled) and still write their
// audit line.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	s.stopCertReload()
	var adminErr error
	var wg sync.WaitGroup
	if s.adminServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if adminErr = s.adminServer.Shutdown(ctx); adminErr != nil {
				_ = s.adminServer.Close()
			}
		}()
	}
	err := s.httpServer.Shutdown(ctx)
	if err != nil {
		// The client connections still open are force-closed below: mark
		// the time first, so their requests are billed as shutdown cuts.
		if s.handlers != nil {
			s.handlers.forceClosedAt.Store(time.Now().UnixNano())
		}
	}
	wg.Wait()
	// Listeners bound by Listen but never served are not closed by Shutdown.
	s.lnMu.Lock()
	for _, ln := range []net.Listener{s.httpLn, s.adminLn} {
		if ln != nil {
			_ = ln.Close()
		}
	}
	s.lnMu.Unlock()
	if err == nil {
		err = adminErr
	}
	if err != nil {
		_ = s.httpServer.Close()
		// Wait briefly for the cancelled handlers to run their deferred audit
		// write before the caller closes the audit writer.
		deadline := time.Now().Add(2 * time.Second)
		for s.inflight.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		return err
	}
	return nil
}
