// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"hivenet_router/internal/billing"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"
)

// Shutdown records the force-close time when the grace expires with a request
// still running: billing tells that apart from a client leaving. Without the
// marker a deploy mid-stream would bill every cut stream as client_gone.
func TestShutdownForceCloseSetsMarker(t *testing.T) {
	forceClosedAt.Store(0)
	t.Cleanup(func() { forceClosedAt.Store(0) })

	srv := NewServer(&Handlers{}, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
	started := make(chan struct{})
	srv.httpServer.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done() // a long stream: only the force-close ends it
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.httpServer.Serve(ln) }()
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the handler")
	}

	before := time.Now().UnixNano()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.Shutdown(ctx); err == nil {
		t.Fatal("Shutdown returned nil with a request still running")
	}
	if at := forceClosedAt.Load(); at < before {
		t.Fatalf("forceClosedAt = %d, want a time at or after %d: the shutdown marker was not set", at, before)
	}
}

// A shutdown that drains cleanly leaves the marker unset.
func TestShutdownCleanDrainLeavesMarkerUnset(t *testing.T) {
	forceClosedAt.Store(0)
	t.Cleanup(func() { forceClosedAt.Store(0) })
	srv := NewServer(&Handlers{}, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.httpServer.Serve(ln) }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("clean Shutdown: %v", err)
	}
	if at := forceClosedAt.Load(); at != 0 {
		t.Fatalf("forceClosedAt = %d after a clean drain, want 0", at)
	}
}

// TestShutdownWritesTerminalFrameToActiveStream: a stream still running when
// the shutdown grace expires gets the server_shutting_down error frame and
// [DONE] before its connection is closed, instead of being cut silently, and
// it is billed as interrupted/shutdown (not billed).
func TestShutdownWritesTerminalFrameToActiveStream(t *testing.T) {
	gin.SetMode(gin.TestMode)
	forceClosedAt.Store(0)
	t.Cleanup(func() { forceClosedAt.Store(0) })

	h := &Handlers{}
	srv := NewServer(h, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
	started := make(chan struct{})
	type result struct{ outcome, reason string }
	billed := make(chan result, 1)
	engine := gin.New()
	engine.GET("/stream", func(c *gin.Context) {
		pr, pw := io.Pipe()
		pending := domain.NewPendingRequest("req-shutdown", &domain.ChatRequest{Stream: true}, time.Minute)
		pending.StreamDone = make(chan struct{})
		// A stand-in for drainStream: an endless stream that stops once
		// the handler closes the pipe, then publishes its totals.
		go func() {
			defer close(pending.StreamDone)
			if _, err := io.WriteString(pw, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"); err != nil {
				return
			}
			close(started)
			for {
				if _, err := io.WriteString(pw, ": keepalive\n\n"); err != nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
		resp := &domain.ChatResponse{Body: pr, HttpHeaders: http.Header{"Content-Type": []string{"text/event-stream"}}}
		h.writeSuccessResponse(c, pending, pending.Request, reqMeta{}, resp)
		o, r := billingOutcome(c)
		billed <- result{o, r}
	})
	srv.httpServer.Handler = engine
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.httpServer.Serve(ln) }()
	body := make(chan string, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/stream")
		if err != nil {
			body <- "error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body) // the force-close may end it with an error
		body <- string(b)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("stream never started")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.Shutdown(ctx); err == nil {
		t.Fatal("Shutdown returned nil with a stream still running")
	}
	var got string
	select {
	case got = <-body:
	case <-time.After(5 * time.Second):
		t.Fatal("client never finished reading")
	}
	wantTail := `"code":"server_shutting_down"`
	if !strings.Contains(got, wantTail) || !strings.HasSuffix(got, "data: [DONE]\n\n") {
		t.Fatalf("client body does not end with the shutdown frame and [DONE]: %q", got)
	}
	if i, j := strings.Index(got, wantTail), strings.LastIndex(got, "data: [DONE]"); i > j {
		t.Fatalf("[DONE] before the shutdown frame: %q", got)
	}
	select {
	case r := <-billed:
		if r.outcome != billing.OutcomeInterrupted || r.reason != billing.ReasonShutdown {
			t.Fatalf("billing outcome %s/%s, want %s/%s", r.outcome, r.reason, billing.OutcomeInterrupted, billing.ReasonShutdown)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler never returned")
	}
}

// A stream that ended on its own gets no shutdown frame, and stopStreams
// does not wait on it.
func TestStopStreamsSkipsFinishedStream(t *testing.T) {
	stopped := false
	unregister := registerStream(func() { stopped = true })
	unregister()
	unregister() // idempotent
	start := time.Now()
	stopStreams(time.Second)
	if stopped || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("a finished stream was stopped (%v) or waited on (%v)", stopped, time.Since(start))
	}
}

func TestShutdownFrameDialects(t *testing.T) {
	if f := shutdownFrame("/v1/messages"); !strings.HasPrefix(f, "event: error\n") || !strings.Contains(f, `"type":"overloaded_error"`) || strings.Contains(f, "[DONE]") {
		t.Fatalf("anthropic shutdown frame = %q", f)
	}
	if f := shutdownFrame(""); !strings.Contains(f, `"code":"server_shutting_down"`) || !strings.Contains(f, `"type":"server_error"`) || !strings.HasSuffix(f, "data: [DONE]\n\n") {
		t.Fatalf("openai shutdown frame = %q", f)
	}
}
