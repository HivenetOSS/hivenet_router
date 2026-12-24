// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata" // embed IANA timezone database so time.LoadLocation works in Docker

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/logger"
	"hivenet_router/internal/logging"
)

// cetLocation is loaded once at startup. Falls back to UTC if the zone is somehow absent.
var cetLocation = func() *time.Location {
	loc, err := time.LoadLocation("Europe/Rome")
	if err != nil {
		return time.UTC
	}
	return loc
}()

// Audit context keys — package-level constants accessible from handlers.go.
const (
	auditKeyModel        = "audit_model"
	auditKeyInputTokens  = "audit_input_tokens"
	auditKeyOutputTokens = "audit_output_tokens"
	auditKeyAgentID      = "audit_agent_id"
	// auditKeyErrorCode carries the precise domain error code (e.g. "queue_full",
	// "no_agents_available"). When set by a handler it takes precedence over
	// statusToErrorCode(), which cannot distinguish multiple domain codes that share
	// the same HTTP status (e.g. five distinct codes all map to 503).
	auditKeyErrorCode = "audit_error_code"
	// auditShutdownCut is the error code of a request that the router's own
	// shutdown ended (its connection was force-closed at the drain grace).
	auditShutdownCut = "shutdown"
	// auditKeyKind is the kind of inference a request asked for (kindChat,
	// kindEmbedding, kindRerank): the billing unit differs by kind, and
	// rating happens downstream.
	auditKeyKind = "audit_kind"
	// auditKeyUsageSource says where input_tokens and output_tokens come
	// from: "exact" (the backend's usage) or "estimated" (the router's
	// estimate, when the backend reported none).
	auditKeyUsageSource = "audit_usage_source"
	// auditKeyCachedInputTokens is the part of input_tokens the engine
	// reported serving from its prefix cache (int64, never above
	// input_tokens), and auditKeyCachedSource where it comes from: "exact"
	// (the engine reported it) or "unknown" (it did not: cached_input_tokens
	// is 0 and the whole input is billed at the full price). Never a router
	// prediction.
	auditKeyCachedInputTokens = "audit_cached_input_tokens"
	auditKeyCachedSource      = "audit_cached_source"
)

// The audit line's "cached_source" values.
const (
	cachedSourceExact   = "exact"
	cachedSourceUnknown = "unknown"
)

// The kinds of inference in the audit line's "kind" field.
const (
	kindChat      = "chat"
	kindEmbedding = "embedding"
	kindRerank    = "rerank"
)

// usageSource is the audit line's "usage_source" value.
func usageSource(exact bool) string {
	if exact {
		return "exact"
	}
	return "estimated"
}

// setCachedAudit records the cached input of a request on its audit line:
// the engine's count bounded to the input tokens billed (domain.BoundCached;
// the processor already bounded it and counted any clamp), or 0 and
// "unknown" when the engine reported none.
func setCachedAudit(c *gin.Context, cached int64, known bool, input int64) {
	if !known {
		c.Set(auditKeyCachedInputTokens, int64(0))
		c.Set(auditKeyCachedSource, cachedSourceUnknown)
		return
	}
	n, _ := domain.BoundCached(int(cached), int(input))
	c.Set(auditKeyCachedInputTokens, int64(n))
	c.Set(auditKeyCachedSource, cachedSourceExact)
}

// auditLog writes flat JSON audit lines to a dedicated file
// (HIVENET_ROUTER_AUDIT_LOG_PATH, default /var/log/hivenet-router/audit.jsonl).
// Keeping audit output separate from stdout ensures docker compose logs router
// stays human-readable; Promtail scrapes the file via a shared volume.
// Falls back to stdout if the file cannot be opened (e.g. local dev without a volume).
// Opened by OpenAuditLog at startup, or on first use, not at package init, so
// the path is read when the router starts.
var (
	auditLogOnce sync.Once
	auditLog     *zap.Logger
	// auditOpenErr is why the audit file could not be opened (the lines then
	// go to stdout); nil once it is open.
	auditOpenErr error
	// auditOpened reports whether the audit logger exists yet.
	auditOpened atomic.Bool
	// auditRouterID names this router on every audit line (SetAuditRouterID).
	auditRouterID string
)

// auditLogger returns the audit logger, opening the file on first use.
func auditLogger() *zap.Logger {
	auditLogOnce.Do(func() {
		auditLog = newAuditLogger()
		auditOpened.Store(true)
	})
	return auditLog
}

// OpenAuditLog opens the audit log now rather than on the first audited
// request, so a wrong path or a missing volume shows at startup. It returns
// why the file could not be opened: the audit lines, which name every tenant
// and key, then go to stdout, mixed into the application output.
func OpenAuditLog() error {
	auditLogger()
	return auditOpenErr
}

// SetAuditRouterID names this router (--router-id) on every audit line, so
// the lines of several routers writing to one log can be told apart. Call
// before serving.
func SetAuditRouterID(id string) { auditRouterID = id }

func newAuditLogger() *zap.Logger {
	cfg := zap.NewProductionEncoderConfig()
	cfg.TimeKey = ""    // ts is written explicitly as the request start time
	cfg.LevelKey = ""   // level is written as a computed field per request, not a fixed "info"
	cfg.MessageKey = "" // suppress "msg":"" — audit lines carry no message string
	cfg.EncodeTime = zapcore.ISO8601TimeEncoder
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(cfg),
		openAuditFile(),
		zapcore.InfoLevel,
	)
	return zap.New(core).With(zap.String("log_type", "audit"))
}

// auditLogFile is the underlying *os.File for auditLog (nil when falling back to stdout).
// Retained so SyncAuditLog can flush pending kernel buffers and release the file descriptor.
var auditLogFile *os.File

// auditBounded is the bounded writer the audit logger writes to. It is
// LOSSLESS: the audit line is the only durable per-request record of tenant,
// key and token counts, so it is never dropped. When its drain cannot keep
// up, AuditMiddleware fails closed (503) instead of serving requests that
// would not be recorded. The pointer is atomic because SyncAuditQueue and
// AuditReady may read it while openAuditFile (once) writes it.
var auditBounded atomic.Pointer[logging.BoundedWriter]

// openAuditFile opens (or creates) the audit log file for append, owner-only
// (logger.OpenOwnerOnly). Path is read from HIVENET_ROUTER_AUDIT_LOG_PATH;
// defaults to /var/log/hivenet-router/audit.jsonl. Falls back to stdout on any
// error, recorded in auditOpenErr (OpenAuditLog reports it at startup).
//
// The sink is wrapped in a bounded, non-blocking writer: a stalled
// drain must never hold a request goroutine on a log write.
func openAuditFile() zapcore.WriteSyncer {
	auditOpenErr = nil
	path := os.Getenv("HIVENET_ROUTER_AUDIT_LOG_PATH")
	if path == "" {
		path = "/var/log/hivenet-router/audit.jsonl"
	}
	var sink io.Writer
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		auditOpenErr = fmt.Errorf("audit: cannot create the directory of %s: %w", path, err)
		fmt.Fprintf(os.Stderr, "%v — falling back to stdout\n", auditOpenErr)
		sink = os.Stdout
	} else if f, err := logger.OpenOwnerOnly(path); f == nil {
		auditOpenErr = fmt.Errorf("audit: cannot open %s: %w", path, err)
		fmt.Fprintf(os.Stderr, "%v — falling back to stdout\n", auditOpenErr)
		sink = os.Stdout
	} else {
		if err != nil {
			fmt.Fprintf(os.Stderr, "audit: %v\n", err)
		}
		auditLogFile = f
		sink = f
	}
	w := logging.NewBoundedLossless(sink, logging.DefaultQueueSize)
	auditBounded.Store(w)
	logging.Register("audit", w)
	// zapcore.Lock wraps the bounded writer with a mutex so concurrent
	// goroutines don't interleave lines.
	return zapcore.Lock(zapcore.AddSync(w))
}

// SyncAuditLog flushes any pending audit log entries and closes the underlying file.
// Call this during graceful shutdown — after the HTTP server stops accepting requests
// and before os.Exit — to ensure the last audit lines are written to disk and the
// file descriptor is released cleanly.
// Safe to call multiple times; a router that never opened the audit log does
// not open (or create) it just to sync it.
func SyncAuditLog() {
	if !auditOpened.Load() {
		return
	}
	// Drain the bounded audit queue first (bounded by closeFlushTimeout, so a
	// stalled sink cannot hang shutdown; anything still queued is counted).
	if w := auditBounded.Load(); w != nil {
		_ = w.Close()
	}
	// BoundedWriter implements zapcore.WriteSyncer: this drains the queue and
	// fsyncs the underlying file (both bounded by syncTimeout, so a hung disk
	// cannot block shutdown).
	_ = auditLogger().Sync()
	if auditLogFile != nil {
		_ = auditLogFile.Close()
	}
}

// SyncAuditQueue waits (bounded) until the audit queue is fully drained to
// the underlying file — a NON-terminal flush: the logger keeps writing
// afterwards (contrast SyncAuditLog, the shutdown path that closes it).
// Call it after a batch of requests and before reading the audit file
// (the e2e log-isolation tests do).
func SyncAuditQueue() {
	if w := auditBounded.Load(); w != nil {
		_ = w.Sync()
	}
}

// AuditReady reports whether the audit pipeline can accept another line
// without risking a loss. When it cannot, AuditMiddleware rejects new
// requests with 503 rather than serving them without an audit record.
func AuditReady() bool {
	if !auditOpened.Load() {
		// The logger opens lazily on the first audited request; the file
		// fallback still yields a writer, so allow that first request.
		return true
	}
	w := auditBounded.Load()
	return w == nil || w.Ready()
}

// AuditMiddleware emits one JSON audit line per HTTP request after the response is sent.
// It skips health probes (/health) as they are high-frequency with no audit value.
// The audit log is written in a defer block to ensure it runs even if the handler panics.
//
// Placement: Must be after RequestIDMiddleware (so request_id is available)
// and before RecoveryMiddleware (so panics are caught before the post-hook runs).
func AuditMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		// Skip health probes and CORS preflights — infrastructure noise with no
		// tenant/model/inference value; would generate false error entries (204 != 200).
		if c.Request.URL.Path == "/health" || c.Request.Method == http.MethodOptions {
			c.Next()
			return
		}

		// Fail closed when the audit sink cannot keep up: the audit line is the
		// only durable per-request record, so an unrecordable request must not
		// be served. /health is registered before this middleware and stays
		// available; the 503 itself is not audited (no work was done).
		if !AuditReady() {
			c.Header("Retry-After", "1")
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"error": gin.H{"message": "audit log unavailable, retry shortly", "type": "service_unavailable"},
			})
			return
		}

		// Defer audit logging to ensure it runs even if handler panics.
		start := time.Now()
		defer func() {
			latencyMs := time.Since(start).Milliseconds()
			status := c.Writer.Status()

			reqID, _ := c.Get("request_id")
			clientReqID, _ := c.Get(ctxKeyClientRequestID)
			tenantID, _ := c.Get("tenant_id")
			keyID, _ := c.Get("key_id")
			// An authenticated request always names its key: no-auth requests
			// (tenant "default", no key) log "anonymous", like the metrics.
			if tenantID != nil && strDefault(keyID, "") == "" {
				keyID = auth.AnonymousID
			}
			model, _ := c.Get(auditKeyModel)
			inTok, _ := c.Get(auditKeyInputTokens)
			outTok, _ := c.Get(auditKeyOutputTokens)
			cachedTok, _ := c.Get(auditKeyCachedInputTokens)
			agentID, _ := c.Get(auditKeyAgentID)

			// 4xx/5xx → error; 2xx/3xx → success (standard HTTP classification).
			// Using status >= 400 rather than != 200 avoids false errors for valid
			// non-200 success codes (e.g. 204) that could appear on non-inference paths.
			errorCode := ""
			if status >= http.StatusBadRequest {
				if ec, _ := c.Get(auditKeyErrorCode); ec != nil {
					errorCode = strDefault(ec, statusToErrorCode(status))
				} else {
					errorCode = statusToErrorCode(status)
				}
			}
			// A stream the router's shutdown cut had already sent its 200:
			// the error code still says it did not end well.
			shutdownCut := c.GetString(auditKeyErrorCode) == auditShutdownCut
			if shutdownCut {
				errorCode = auditShutdownCut
			}

			// Grafana uses this field for color-coding instead of keyword-scanning the JSON.
			level := "info"
			if status >= http.StatusBadRequest || shutdownCut {
				level = "error"
			}

			// Extract trace ID from the OTEL span context so audit lines can be
			// correlated with Tempo traces in Grafana dashboards.
			traceID := ""
			if sc := trace.SpanFromContext(c.Request.Context()).SpanContext(); sc.HasTraceID() {
				traceID = sc.TraceID().String()
			}

			fields := []zap.Field{
				zap.String("level", level),
				zap.String("trace_id", traceID),
				zap.String("request_id", strDefault(reqID, "")),
				zap.String("client_request_id", strDefault(clientReqID, "")),
				zap.String("tenant_id", strDefault(tenantID, "")),
				zap.String("key_id", strDefault(keyID, "")),
				zap.String("model", strDefault(model, "")),
				// What was called, not only by whom: the route as the router
				// knows it (its pattern, "" for a path it does not serve), never
				// the path as sent, and the method among the known ones.
				zap.String("method", metricMethod(c.Request.Method)),
				zap.String("route", c.FullPath()),
				zap.Int("status_code", status),
				zap.Int64("latency_ms", latencyMs),
				zap.Int64("input_tokens", int64Default(inTok, 0)),
				zap.Int64("output_tokens", int64Default(outTok, 0)),
				zap.Int64("cached_input_tokens", int64Default(cachedTok, 0)),
				zap.String("agent_id", strDefault(agentID, "")),
				zap.String("error_code", errorCode),
				zap.String("source_ip", c.ClientIP()),
				zap.Time("ts", start.In(cetLocation)),
			}
			if auditRouterID != "" {
				fields = append(fields, zap.String("router_id", auditRouterID))
			}
			// Inference requests only: what was asked for, and whether the
			// token counts are the backend's or the router's estimate.
			if kind, ok := c.Get(auditKeyKind); ok {
				fields = append(fields, zap.String("kind", strDefault(kind, "")))
				// Whether cached_input_tokens is the engine's count; an
				// inference request that recorded none bills its whole input.
				cachedSrc, _ := c.Get(auditKeyCachedSource)
				fields = append(fields, zap.String("cached_source", strDefault(cachedSrc, cachedSourceUnknown)))
			}
			if src, ok := c.Get(auditKeyUsageSource); ok {
				fields = append(fields, zap.String("usage_source", strDefault(src, "")))
			}
			if bm, ok := c.Get(auditKeyBillingMode); ok {
				fields = append(fields, zap.String("billing_mode", strDefault(bm, "")))
			}
			// Semantic alias requests: model above is the resolved model; record
			// the alias the client asked for and the route that chose it.
			if alias, ok := c.Get(auditKeyAlias); ok {
				route, _ := c.Get(auditKeySemanticRoute)
				fields = append(fields, zap.String("alias", strDefault(alias, "")), zap.String("semantic_route", strDefault(route, "")))
			}
			auditLogger().Info("", fields...)
		}()

		c.Next()
	}
}

// strDefault returns the string value if present and non-empty, otherwise the default.
func strDefault(v interface{}, def string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return def
}

// int64Default returns the int64 value if present, otherwise the default.
func int64Default(v interface{}, def int64) int64 {
	switch val := v.(type) {
	case int64:
		return val
	case int:
		return int64(val)
	default:
		return def
	}
}

// statusToErrorCode maps HTTP status codes to human-readable error codes.
// Both RPM and token-budget rejections return HTTP 429; the audit log uses
// a single "rate_limit_exceeded" code to keep cardinality low. The distinction
// is visible in Prometheus counters (hivenet_tenant_rate_limited_total vs hivenet_tenant_token_limited_total).
func statusToErrorCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "request_invalid"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "model_forbidden"
	case http.StatusNotFound:
		return "model_not_found"
	case http.StatusTooManyRequests:
		return "rate_limit_exceeded"
	case http.StatusServiceUnavailable:
		return "no_agents_available"
	case http.StatusGatewayTimeout:
		return "request_timeout"
	default:
		return "backend_error"
	}
}
