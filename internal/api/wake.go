// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"hivenet_router/internal/admission"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/policy"
	"hivenet_router/internal/shared"
	"hivenet_router/internal/wake"

	"github.com/gin-gonic/gin"
)

// WakeConfig configures holding requests for a model that is scaled to zero.
type WakeConfig struct {
	// Budget is the default hold budget, used when the model's placement in
	// the sibling map has no hold_budget.
	Budget time.Duration
	// KeepAlive is how long a request is held before the router starts
	// sending keepalive bytes, and the interval between them. 0 disables
	// keepalives.
	KeepAlive time.Duration

	// Gate holds the wake limits (models woken from zero per owner and in
	// all, per sliding hour), applied to the shared pool only; nil or a
	// Gate with no limit applies none. OnWakeLimitRefused is told the
	// scope (wake.ScopeOwner or wake.ScopeTotal) of each refusal, and
	// OnWakeStarted the model of each wake a request of this router
	// started; both may be nil.
	Gate               *wake.Gate
	OnWakeLimitRefused func(scope string)
	OnWakeStarted      func(model string)
}

// statusClientClosedRequest is the status logged for a request whose client
// left before it was answered (the nginx convention).
const statusClientClosedRequest = 499

// wakeRetryAfter is the Retry-After of a model_waking answer: the model is
// still waking, so a retry soon is likely to find it ready.
const wakeRetryAfter = 30 * time.Second

// wakeMarkMargin is added to the hold budget for how long a started wake
// counts as in progress, across routers, without news of it: a request held
// for the whole budget still finds it, and so does its client's retry after
// the 503 model_waking that ends the hold (Retry-After wakeRetryAfter, well
// within the margin); a wake that failed is joined for free only that long
// after the last request that joined it.
const wakeMarkMargin = 2 * time.Minute

// SetWake enables holding requests for models that are scaled to zero here.
// Call once during wiring, before the server starts. A nil holder leaves it
// disabled. It needs cross-site redirect (SetRedirect): the sibling map says
// which models may be held here.
func (h *Handlers) SetWake(holder *wake.Holder, cfg WakeConfig) {
	h.wake, h.wakeCfg = holder, cfg
}

// QuotaReplicas returns the replica count the per-model RPM quota scales
// with: the healthy agents, but at least 1 for a request that may be held
// here while its model wakes (the model is placed here with scale_from_zero
// for the request's endpoint). At zero replicas the quota is skipped because
// the request fails at once; a held request is served later, so it is
// charged as if one replica served it, and a key cannot hold requests past
// its quota.
func (h *Handlers) QuotaReplicas(healthy func(model string) int) func(c *gin.Context, model string) int {
	if healthy == nil {
		return nil
	}
	return func(c *gin.Context, model string) int {
		// The request's pool when the router wires per-pool counts (always in
		// production); healthy, model-wide, only without them.
		var n int
		if h.pools.Healthy != nil {
			n = h.pools.Healthy(model, requestPool(c))
		} else {
			n = healthy(model)
		}
		if n > 0 || h.wake == nil || h.redirect == nil {
			return n
		}
		if kind := holdKind(c); kind != "" {
			if _, ok := h.redirect.Map.Wakeable(model, kind, h.redirect.Self); ok {
				return 1
			}
		}
		return 0
	}
}

// WakeHold holds a request for a model that is scaled to zero here until an
// agent serving it is healthy, then lets it continue as a normal request.
//
// A request is held when the sibling map places its model, for the
// endpoint's kind, on this site with scale_from_zero, and no healthy
// agent of the request's pool serves it here: the shared pool for a key with
// no reservation, the owner's reserved replicas for a key with one. Holds
// and the pending demand are per pool. RedirectDecision runs first: a warm sibling gets the
// request with a 307 before anything is held. The hold runs after the quota
// check and before the handler, so a key over its quota is refused at once
// and every capacity-based gate sees the agents that woke.
//
// The hold lasts at most the placement's hold_budget (WakeConfig.Budget when
// it has none). When the budget runs out, or a hold limit is reached (the
// owner's fair share of the model's holds, the per-key or the total limit),
// the answer is 503 model_waking with a Retry-After. Each held request counts once in the pending demand, the
// signal an autoscaler uses to wake the model, until it gets an agent slot: a
// request released by the wake that still waits for capacity stays counted.
//
// After WakeConfig.KeepAlive the router sends keepalive bytes so clients and
// proxies do not close an idle connection: an SSE comment for a streaming
// request, a space before the JSON body otherwise. They go on after the
// release, while the request waits for capacity, and stop when the response
// starts. The first keepalive sends the 200 status, so an error after it is
// written in the body: as a final SSE error event for a streaming request,
// as the JSON error envelope otherwise.
func (h *Handlers) WakeHold() gin.HandlerFunc {
	return func(c *gin.Context) {
		kind := holdKind(c)
		// A request is held for its own pool: a reserved pool scaled to zero
		// waits for its owner's replicas, never the shared ones, and the
		// reverse (see poolHealthy).
		if h.wake == nil || h.redirect == nil || h.healthyAgentCount == nil || kind == "" {
			c.Next()
			return
		}
		model := peekModel(c)
		if model == "" || !h.modelAllowed(c, model) || h.poolHealthy(c, model) > 0 {
			c.Next()
			return
		}
		budget, ok := h.redirect.Map.Wakeable(model, kind, h.redirect.Self)
		if !ok {
			c.Next()
			return
		}
		// A dedicated request whose key names its own provider account is
		// not held: dedicated replicas do not scale to zero, so an empty
		// pool means they are down, and the client set the provider up for
		// exactly that. The processor sends it there at once, as it did
		// before dedicated requests were held.
		if requestPool(c) != "" && requestExternalFallback(c) != nil {
			c.Next()
			return
		}
		if budget == 0 {
			budget = h.wakeCfg.Budget
		}
		// The wake limits, before the request enters the pending demand:
		// a refused request wakes nothing. Reserved pools are never
		// limited: their owner pays for the replicas.
		// A request the hold limits refuse is checked first: it is not
		// held, so it must not start (and pay for) a wake either.
		limited := requestPool(c) == domain.SharedPool && h.wakeCfg.Gate.Enabled()
		poolKey := domain.PoolKey(model, requestPool(c))
		if limited && h.wake.RefuseIfFull(poolKey, holdCaller(c), c.GetString("tenant_id")) {
			newHeldResponse(c).fail(holdFullMessage(model))
			return
		}
		if limited && !h.admitWake(c, model, budget) {
			return
		}

		resp := newHeldResponse(c)
		deadline := time.Now().Add(budget)
		outcome, release := h.wake.Hold(c.Request.Context(), poolKey, holdCaller(c), demandID(c), wake.Options{
			Budget:      budget,
			KeepAlive:   h.wakeCfg.KeepAlive,
			OnKeepAlive: resp.keepAlive,
			Owner:       c.GetString("tenant_id"),
		})
		switch outcome {
		case wake.Woken:
			// Released requests line up for the woken capacity instead of
			// being refused by it: the admission gate lets them wait until
			// their hold budget ends, and the capacity queue takes them past
			// its depth (the hold limits already bound how many there are).
			// The request leaves the pending demand when it gets an agent
			// slot, or else when its response starts or it ends.
			c.Set(ctxKeyHoldDeadline, deadline)
			if limited {
				// The wake is over: the next time the model is at zero,
				// its wake counts again.
				go h.wakeCfg.Gate.Woken(context.WithoutCancel(c.Request.Context()), model)
			}
			c.Request = c.Request.WithContext(policy.WithReleasedFromHold(c.Request.Context(), release))
			w := newReleasedWriter(c, resp, release)
			w.keepAliveUntilStart(c.Request.Context(), h.wakeCfg.KeepAlive)
			defer w.finish()
			c.Next()
		case wake.Gone:
			// The client left: nothing reaches it. 499 (client closed the
			// request) is for the audit log and the HTTP metrics.
			c.AbortWithStatus(statusClientClosedRequest)
		default: // wake.Expired, wake.Full
			msg := fmt.Sprintf("model %s is waking up; retry in %d seconds", model, int(wakeRetryAfter.Seconds()))
			if outcome == wake.Full {
				msg = holdFullMessage(model)
			}
			resp.fail(msg)
		}
	}
}

// holdFullMessage is the message of the 503 model_waking a request gets
// when a hold limit is reached.
func holdFullMessage(model string) string {
	return fmt.Sprintf("model %s is waking up and too many requests are already waiting for it; retry in %d seconds", model, int(wakeRetryAfter.Seconds()))
}

// admitWake applies the wake limits to a request that finds model at zero in
// the shared pool: it starts a wake (counted to its owner and to all
// owners), joins one in progress (free), or is refused with 429
// wake_limit_exceeded and a Retry-After for when a wake frees up. It
// reports false after writing the refusal. The owner is the key's tenant:
// without authentication every request has the same one, so the per-owner
// limit then bounds the whole location. A request refused by a later gate
// (a 429 from a key limit, a 400) has already started its wake and stays
// counted: the model wakes for it. WakeHold checks the hold limits before
// it, so a request they refuse starts no wake; only a slot taken by a
// concurrent request between that check and the hold can still leave a
// started wake with its request refused (503 model_waking).
func (h *Handlers) admitWake(c *gin.Context, model string, budget time.Duration) bool {
	d := h.wakeCfg.Gate.Start(c.Request.Context(), model, c.GetString("tenant_id"), budget+wakeMarkMargin)
	switch d.Verdict {
	case shared.WakeStarted:
		if h.wakeCfg.OnWakeStarted != nil {
			h.wakeCfg.OnWakeStarted(model)
		}
		return true
	case shared.WakeJoined:
		return true
	}
	if h.wakeCfg.OnWakeLimitRefused != nil {
		h.wakeCfg.OnWakeLimitRefused(d.Scope)
	}
	secs := int(math.Ceil(d.RetryAfter.Seconds()))
	msg := fmt.Sprintf("model %s is scaled to zero and this key's owner has woken too many models in the last hour; retry in %d seconds", model, secs)
	if d.Scope == wake.ScopeTotal {
		msg = fmt.Sprintf("model %s is scaled to zero and too many models were woken here in the last hour; retry in %d seconds", model, secs)
	}
	rerr := domain.NewRouterError(domain.ErrCodeWakeLimitExceeded, msg, domain.SourceRouter)
	rerr.RetryAfter = secs
	c.Header("Retry-After", strconv.Itoa(secs))
	c.Set(auditKeyErrorCode, string(rerr.Code))
	setRootSpanError(c, rerr)
	c.AbortWithStatusJSON(http.StatusTooManyRequests, domain.RouterErrorResponse{Error: rerr})
	return false
}

// ctxKeyHoldDeadline holds, for a request released by a wake, the time its
// hold budget ends.
const ctxKeyHoldDeadline = "wake_hold_deadline"

// admitRecheck is how often a released request waiting for room in the
// admission gate recomputes the pool's budget: replicas that join after the
// wake raise it, and nothing else would tell the waiting request.
const admitRecheck = time.Second

// admitOccupancy admits a request against ctrl, with the pool's budget and
// in-flight limit from pool. A request released by a wake waits for room
// until its hold budget ends, not only the short default park: it already
// waited for the model, and the burst of a wake is expected.
func admitOccupancy(c *gin.Context, ctrl *admission.Controller, key string, footprint int, grows bool, pool func() (budgetTokens, maxInflight int)) *admission.Reservation {
	ctx := c.Request.Context()
	budget, inflight := pool()
	v, released := c.Get(ctxKeyHoldDeadline)
	if !released {
		return ctrl.Admit(ctx, key, footprint, grows, budget, inflight)
	}
	deadline := v.(time.Time)
	for {
		wait := min(time.Until(deadline), admitRecheck)
		if res := ctrl.AdmitWithin(ctx, key, footprint, grows, budget, inflight, wait); res != nil {
			return res
		}
		if ctx.Err() != nil || time.Until(deadline) <= 0 {
			return nil
		}
		budget, inflight = pool()
	}
}

// rejectReleased answers a request released by a wake that still found no
// room when its hold budget ended: 503 model_waking with Retry-After, the
// same answer as a hold that expires, rather than a 429 after a long wait.
// It reports false, writing nothing, for any other request.
func rejectReleased(c *gin.Context, model string) bool {
	if _, ok := c.Get(ctxKeyHoldDeadline); !ok {
		return false
	}
	c.Header("Retry-After", strconv.Itoa(int(wakeRetryAfter.Seconds())))
	rerr := domain.NewRouterError(domain.ErrCodeModelWaking,
		fmt.Sprintf("model %s woke up but is still at capacity; retry in %d seconds", model, int(wakeRetryAfter.Seconds())),
		domain.SourceRouter)
	rerr.RetryAfter = int(wakeRetryAfter.Seconds())
	c.Set(auditKeyErrorCode, string(rerr.Code))
	setRootSpanError(c, rerr)
	c.JSON(http.StatusServiceUnavailable, domain.RouterErrorResponse{Error: rerr})
	return true
}

// heldResponse is the response of a held request: whether keepalives have
// already sent the 200 status, and how to frame an error after that.
type heldResponse struct {
	c         *gin.Context
	stream    bool      // the client asked for an SSE stream
	anthropic bool      // Anthropic Messages framing for SSE errors
	committed bool      // the status and headers are sent
	last      time.Time // the last keepalive, or the start of the hold
}

func newHeldResponse(c *gin.Context) *heldResponse {
	r := &heldResponse{c: c, anthropic: c.Request.URL.Path == "/v1/messages", last: time.Now()}
	if body, ok := cachedBody(c); ok {
		var peek struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(body.Bytes(), &peek)
		r.stream = peek.Stream
	}
	return r
}

// keepAlive sends one keepalive during the hold, sending the 200 status
// first if needed.
func (r *heldResponse) keepAlive() error {
	w, err := r.keepAliveOn(r.c.Writer)
	r.c.Writer = w
	return err
}

// keepAliveOn sends one keepalive on w. The first one sends the 200 status
// and returns the heldWriter that wraps w from then on.
func (r *heldResponse) keepAliveOn(w gin.ResponseWriter) (gin.ResponseWriter, error) {
	if !r.committed {
		if r.stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(http.StatusOK)
		r.committed = true
		// From here on the status on the wire is 200. heldWriter records the
		// status the rest of the request sets, for the audit log and the
		// HTTP metrics, and frames errors in the body.
		w = &heldWriter{ResponseWriter: w, resp: r}
	}
	ka := " "
	if r.stream {
		ka = ": keep-alive\n\n"
	}
	if _, err := w.WriteString(ka); err != nil {
		return w, err
	}
	w.Flush()
	r.last = time.Now()
	return w, nil
}

// fail answers model_waking: a 503 with Retry-After, or the error in the
// body when keepalives already sent the status.
func (r *heldResponse) fail(msg string) {
	c := r.c
	c.Set(auditKeyErrorCode, string(domain.ErrCodeModelWaking))
	rerr := domain.NewRouterError(domain.ErrCodeModelWaking, msg, domain.SourceRouter)
	setRootSpanError(c, rerr)
	rerr.RetryAfter = int(wakeRetryAfter.Seconds())
	body, _ := json.Marshal(domain.RouterErrorResponse{Error: rerr})
	if !r.committed {
		c.Header("Retry-After", strconv.Itoa(rerr.RetryAfter))
	}
	// After a keepalive, heldWriter records the 503 and frames the body.
	c.Data(http.StatusServiceUnavailable, "application/json", body)
	c.Writer.Flush()
	c.Abort()
}

// errorBody frames an error envelope for a response whose 200 status is
// already sent: unchanged for JSON, as a final SSE event for a stream.
func (r *heldResponse) errorBody(body []byte) []byte {
	if !r.stream {
		return body
	}
	var env domain.RouterErrorResponse
	if json.Unmarshal(body, &env) != nil || env.Error == nil {
		env.Error = domain.NewRouterError(domain.ErrCodeBackendError, string(bytes.TrimSpace(body)), domain.SourceBackend)
	}
	if r.anthropic {
		frame, _ := json.Marshal(map[string]any{
			"type":  "error",
			"error": map[string]string{"type": "api_error", "message": string(env.Error.Code) + ": " + env.Error.Message.Reveal()},
		})
		return []byte("event: error\ndata: " + string(frame) + "\n\n")
	}
	frame, _ := json.Marshal(env)
	return []byte("data: " + string(frame) + "\n\n")
}

// heldWriter is the response writer of a request released after keepalives
// sent its 200 status. The status can no longer change: it records the
// status the handler sets (for the audit log) and writes an error body in
// the framing the client expects.
type heldWriter struct {
	gin.ResponseWriter
	resp   *heldResponse
	status int
}

func (w *heldWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *heldWriter) WriteHeaderNow() {}

func (w *heldWriter) Status() int {
	if w.status != 0 {
		return w.status
	}
	return w.ResponseWriter.Status()
}

func (w *heldWriter) Write(b []byte) (int, error) {
	if w.status >= http.StatusBadRequest {
		if _, err := w.ResponseWriter.Write(w.resp.errorBody(b)); err != nil {
			return 0, err
		}
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

func (w *heldWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }

// holdKind is the placement kind that may hold the request's endpoint, or ""
// when the endpoint is never held. /v1/messages/count_tokens is not held: it
// is a quick lookup that a client sends just before the real request, which
// is held and wakes the model; holding it too would count each prompt twice
// in the pending demand and use up hold slots.
func holdKind(c *gin.Context) string {
	if c.Request.URL.Path == "/v1/messages/count_tokens" {
		return ""
	}
	return endpointKinds[c.Request.URL.Path]
}

// holdCaller is the caller a hold is limited and counted per: the API key,
// or "" for a request with no key (no authentication), which then has no
// per-caller limit, only the per-model and total ones.
func holdCaller(c *gin.Context) string {
	if c.GetString("key_id") == "" && c.GetString("key_preview") == "" {
		return ""
	}
	return callerIdentity(c)
}

// demandID is the ID a held request is counted under in the pending demand.
// A client that resends its own ID on a retry is counted once, so that ID is
// used when the client sent one. Otherwise the router's request ID: each
// such request counts on its own.
func demandID(c *gin.Context) string {
	if id := c.GetString(ctxKeyClientRequestID); id != "" {
		return id
	}
	return c.GetString("request_id")
}

// releasedWriter is the response writer of a request released by a wake.
// Until the response starts (the first write, status or flush), it sends
// keepalives while the request waits for capacity, and it keeps the request
// in the pending demand. When the response starts, or the request ends, it
// stops the keepalives and calls release.
//
// The keepalives run on their own goroutine, so every write goes through mu.
// Until the response starts, the handler sets headers on a copy: the
// keepalive goroutine may send the 200 status, which reads the real ones.
type releasedWriter struct {
	gin.ResponseWriter // the writer at release, for CloseNotify, Hijack and Pusher
	resp               *heldResponse
	release            func()

	mu      sync.Mutex
	inner   gin.ResponseWriter // where writes go; becomes a heldWriter after the first keepalive
	header  http.Header        // the handler's headers until the response starts
	started bool
	stop    chan struct{}
}

// newReleasedWriter installs a releasedWriter as c's writer.
func newReleasedWriter(c *gin.Context, resp *heldResponse, release func()) *releasedWriter {
	w := &releasedWriter{
		ResponseWriter: c.Writer,
		resp:           resp,
		release:        release,
		inner:          c.Writer,
		header:         c.Writer.Header().Clone(),
		stop:           make(chan struct{}),
	}
	c.Writer = w
	return w
}

// keepAliveUntilStart sends a keepalive every interval until the response
// starts or ctx ends. An interval of 0 sends none. The first one comes an
// interval after the hold's last keepalive (or its start), so the gap
// around the release is never longer than the interval.
func (w *releasedWriter) keepAliveUntilStart(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	w.mu.Lock()
	first := interval - time.Since(w.resp.last)
	w.mu.Unlock()
	go func() {
		t := time.NewTimer(max(first, 0))
		defer t.Stop()
		for {
			select {
			case <-w.stop:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if !w.keepAlive() {
					return
				}
				t.Reset(interval)
			}
		}
	}()
}

// keepAlive sends one keepalive unless the response has started. It reports
// whether more should follow.
func (w *releasedWriter) keepAlive() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return false
	}
	inner, err := w.resp.keepAliveOn(w.inner)
	w.inner = inner
	return err == nil
}

// start marks the response as started: no more keepalives, the request
// leaves the pending demand, and, unless a keepalive already sent the
// status, the handler's headers become the response's. Called with mu held.
func (w *releasedWriter) start() {
	if w.started {
		return
	}
	w.started = true
	close(w.stop)
	w.release()
	if !w.resp.committed {
		h := w.inner.Header()
		for k := range h {
			delete(h, k)
		}
		for k, v := range w.header {
			h[k] = v
		}
	}
}

// finish ends the keepalives and releases the request if the handler wrote
// nothing (gin then writes the status itself).
func (w *releasedWriter) finish() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
}

func (w *releasedWriter) Header() http.Header {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return w.inner.Header()
	}
	return w.header
}

func (w *releasedWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
	w.inner.WriteHeader(code)
}

func (w *releasedWriter) WriteHeaderNow() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
	w.inner.WriteHeaderNow()
}

func (w *releasedWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
	return w.inner.Write(b)
}

func (w *releasedWriter) WriteString(s string) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
	return w.inner.WriteString(s)
}

func (w *releasedWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.start()
	w.inner.Flush()
}

func (w *releasedWriter) Status() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inner.Status()
}

func (w *releasedWriter) Size() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inner.Size()
}

func (w *releasedWriter) Written() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inner.Written()
}
