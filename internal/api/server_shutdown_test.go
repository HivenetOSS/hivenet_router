// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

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
