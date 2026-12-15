// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// server_health_test pins the liveness contract under a stalled log drain:
// when the container's stdout stops draining — the audit log is
// the main volume on it, and a storage hang can stall the drain — the
// router must keep serving, and in particular /health must keep answering:
//
//   - /health is registered BEFORE the global middleware (v0.1.8), so the
//     probe does no log writes at all.
//   - the access logger writes to a bounded, non-blocking writer over
//     stdout (internal/logging), so a request that goes through the
//     middleware drops its log line (counted) instead of blocking the
//     request's goroutine.
package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bounded "hivenet_router/internal/logging"
	"hivenet_router/internal/metrics"
)

// stalledLogWriter records that a write happened and blocks until unblocked.
// It simulates a stalled container log drain: the pipe stops being read, so
// any synchronous write to it parks until the drain recovers.
type stalledLogWriter struct {
	hit     atomic.Bool
	unblock chan struct{}
}

func (w *stalledLogWriter) Write(p []byte) (int, error) {
	w.hit.Store(true)
	<-w.unblock
	return len(p), nil
}

// TestHealthSurvivesStalledLogWriter proves the full contract with the
// access log's drain stalled: a request that goes through the middleware
// completes (its access line is queued/dropped, never blocks), the drop is
// counted, and /health answers.
//
// The stalled writer is installed as the BOUNDED writer's underlying via
// the accessLogSink hook: NewServer builds its access logger around
// accessLogSink(), so the swap must happen before NewServer.
func TestHealthSurvivesStalledLogWriter(t *testing.T) {
	w := &stalledLogWriter{unblock: make(chan struct{})}
	var sink *bounded.BoundedWriter
	origSink := accessLogSink
	accessLogSink = func() *bounded.BoundedWriter {
		sink = bounded.NewBounded(w, 4)
		return sink
	}
	defer func() { accessLogSink = origSink }()

	// Release the stalled writer no matter how the test exits: if a t.Fatal
	// fired before the normal release, the bounded writer's drain goroutine
	// would otherwise stay blocked on it for the rest of the test binary.
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(w.unblock) }) }
	t.Cleanup(unblock)

	// Liveness reads no Handlers fields, so an empty Handlers suffices here.
	srv := NewServer(&Handlers{}, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)

	// Control: requests that go through the global middleware must complete
	// while the drain is stalled. The bounded queue (4 lines) absorbs the
	// first few; the rest are dropped — but the requests themselves must
	// never block on their log write (before the bounded writer this
	// control blocked forever, which is what stalled the probes).
	const controls = 10
	dones := make([]chan struct{}, controls)
	for i := range dones {
		dones[i] = make(chan struct{})
	}
	for i := range dones {
		i := i
		go func() {
			defer close(dones[i])
			rr := httptest.NewRecorder()
			srv.engine.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/nonexistent", nil))
		}()
	}
	deadline := time.Now().Add(3 * time.Second)
	for i, d := range dones {
		select {
		case <-d:
		case <-time.After(time.Until(deadline)):
			t.Fatalf("control request %d did not complete within 3s of the stalled drain — the access-log write still blocks the pipeline", i)
		}
	}

	// Self-verification: the stalled underlying was actually reached (the
	// bounded writer queued at least one line to it), and the queue overflow
	// dropped lines (10 access lines against a queue of 4).
	// The drain goroutine hands its first line to the stalled writer
	// asynchronously: on a loaded machine the requests can all complete
	// before it gets there, so wait for it instead of checking once.
	hitDeadline := time.Now().Add(2 * time.Second)
	for !w.hit.Load() && time.Now().Before(hitDeadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !w.hit.Load() {
		t.Fatal("stalled writer was never hit — the access log never reached the drain; test is vacuous")
	}
	if sink.DroppedLines() == 0 {
		t.Fatalf("DroppedLines = 0 with %d access lines against a queue of 4 — the drop path was not exercised", controls)
	}

	// /health must answer while the log pipeline is stalled.
	healthDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rr := httptest.NewRecorder()
		srv.engine.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/health", nil))
		healthDone <- rr
	}()

	select {
	case rr := <-healthDone:
		if rr.Code != http.StatusOK {
			t.Fatalf("GET /health during stalled log writer: status = %d, want %d", rr.Code, http.StatusOK)
		}
		var body map[string]string
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatalf("GET /health body %q: %v", rr.Body.String(), err)
		}
		if body["status"] != "ok" {
			t.Fatalf("GET /health body = %q, want status ok", rr.Body.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GET /health did not answer within 3s while the log pipeline was stalled — the probe still depends on logging")
	}

	// Release the drain and let the bounded writer flush the queued lines.
	unblock()
}

// TestAuditGateRejectsWhenAuditSinkStalled pins the audit no-loss contract's
// admission gate: when the audit sink cannot keep up, the router rejects new
// requests with 503 instead of serving them without an audit record, while
// /health (registered before the middleware) keeps answering.
func TestAuditGateRejectsWhenAuditSinkStalled(t *testing.T) {
	origOpened := auditOpened.Load()
	origWriter := auditBounded.Load()
	defer func() {
		auditOpened.Store(origOpened)
		auditBounded.Store(origWriter)
	}()

	stalled := &stalledLogWriter{unblock: make(chan struct{})}
	w := bounded.NewBoundedLossless(stalled, 4)
	defer func() {
		close(stalled.unblock)
		_ = w.Close()
	}()
	auditOpened.Store(true)
	auditBounded.Store(w)
	// One line parks in the drain, three fill the queue past the gate.
	for i := 0; i < 4; i++ {
		if _, err := w.Write([]byte("x")); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if w.Ready() {
		t.Fatalf("audit writer still Ready with %d/%d queued — the gate would not fire", w.QueuedLines(), w.Capacity())
	}

	srv := NewServer(&Handlers{}, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/nonexistent", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d with the audit sink stalled, want 503 (fail closed, do not serve unrecorded requests)", rr.Code)
	}

	// /ready reports the same condition, so a load balancer can drain this
	// replica; /health stays up for liveness (both bypass the middleware).
	rhr := httptest.NewRecorder()
	srv.ServeHTTP(rhr, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rhr.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /ready = %d with the audit sink stalled, want 503", rhr.Code)
	}
	hrr := httptest.NewRecorder()
	srv.ServeHTTP(hrr, httptest.NewRequest(http.MethodGet, "/health", nil))
	if hrr.Code != http.StatusOK {
		t.Fatalf("GET /health = %d with the audit sink stalled, want 200", hrr.Code)
	}
}

// TestOpenAuditFileWritesAndSyncs exercises the real audit path (openAuditFile,
// not an injected writer): a line written through the zap sink reaches the
// file, and Sync drains + fsyncs it.
func TestOpenAuditFileWritesAndSyncs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	t.Setenv("HIVENET_ROUTER_AUDIT_LOG_PATH", path)

	origWriter := auditBounded.Load()
	origFile := auditLogFile
	origErr := auditOpenErr
	defer func() {
		auditBounded.Store(origWriter)
		auditLogFile = origFile
		auditOpenErr = origErr
		if origWriter != nil {
			bounded.Register("audit", origWriter)
		}
	}()

	ws := openAuditFile()
	if auditOpenErr != nil {
		t.Fatalf("openAuditFile: %v", auditOpenErr)
	}
	w := auditBounded.Load()
	if w == nil {
		t.Fatal("openAuditFile did not install a bounded writer")
	}
	line := `{"log_type":"audit","tenant_id":"t"}` + "\n"
	if _, err := ws.Write([]byte(line)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit file: %v", err)
	}
	if !strings.Contains(string(data), line[:len(line)-1]) {
		t.Fatalf("audit file does not contain the written line: %q", data)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if auditLogFile != nil {
		_ = auditLogFile.Close()
	}
}
