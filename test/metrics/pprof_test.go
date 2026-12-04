// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package metrics_test

import (
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/metrics"
)

// TestServeMetrics_PprofOffWithoutToken: without a configured token pprof is
// not mounted at all — it exposes the command line and lets a caller run long
// CPU profiles, so it is never served unauthenticated.
func TestServeMetrics_PprofOffWithoutToken(t *testing.T) {
	addr := serveMetrics(t, "")
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/goroutine?debug=1", ""); status != http.StatusNotFound {
		t.Fatalf("no token configured: want 404, got %d", status)
	}
	if _, status := getBody(t, "http://"+addr+"/metrics", ""); status != http.StatusOK {
		t.Fatalf("/metrics without token: want 200, got %d", status)
	}
}

// TestServeMetrics_PprofToken: with a configured token the metrics server
// serves the standard pprof profiles under /debug/pprof/, gated by the same
// bearer auth as /metrics, so a hung router can be diagnosed while the hang is
// in progress (a frozen-volume hang): one GET /debug/pprof/goroutine?debug=1 names the
// stuck goroutine.
func TestServeMetrics_PprofToken(t *testing.T) {
	const token = "s3cret"
	addr := serveMetrics(t, token)
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/goroutine", ""); status != http.StatusUnauthorized {
		t.Fatalf("no token: want 401, got %d", status)
	}
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/goroutine", "Bearer wrong"); status != http.StatusUnauthorized {
		t.Fatalf("wrong token: want 401, got %d", status)
	}
	if body, status := getBody(t, "http://"+addr+"/debug/pprof/goroutine?debug=1", "Bearer "+token); status != http.StatusOK {
		t.Fatalf("right token: want 200, got %d", status)
	} else if !strings.Contains(body, "goroutine") {
		t.Fatalf("right token: body does not look like a goroutine dump: %.200s", body)
	}
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/", "Bearer "+token); status != http.StatusOK {
		t.Fatalf("pprof index: want 200, got %d", status)
	}
	// A misspelled profile is a 404, not the index page.
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/goroutines", "Bearer "+token); status != http.StatusNotFound {
		t.Fatalf("unknown profile: want 404, got %d", status)
	}
	// /metrics keeps working under the same gate.
	if _, status := getBody(t, "http://"+addr+"/metrics", "Bearer "+token); status != http.StatusOK {
		t.Fatalf("/metrics with token: want 200, got %d", status)
	}
}

func serveMetrics(t *testing.T, token string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()

	m := metrics.NewRouterMetrics()
	m.ServeMetrics(addr, token)

	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			c.Close()
			return addr
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics server did not start on %s", addr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func getBody(t *testing.T, url, auth string) (string, int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(body), resp.StatusCode
}
