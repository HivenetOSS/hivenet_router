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

// TestServeMetrics_Pprof: the metrics server serves the standard net/http/
// pprof profiles under /debug/pprof/ so a hung router can be diagnosed
// while the hang is in progress (HAI-404): one GET
// /debug/pprof/goroutine?debug=1 names the stuck goroutine. Without a
// configured token the endpoint is open, like /metrics itself.
func TestServeMetrics_Pprof(t *testing.T) {
	addr := serveMetrics(t, "")
	body, status := getBody(t, "http://"+addr+"/debug/pprof/goroutine?debug=1", "")
	if status != http.StatusOK {
		t.Fatalf("goroutine dump: want 200, got %d", status)
	}
	if !strings.Contains(body, "goroutine") {
		t.Fatalf("goroutine dump: body does not look like a goroutine dump: %.200s", body)
	}
	if _, status := getBody(t, "http://"+addr+"/debug/pprof/", ""); status != http.StatusOK {
		t.Fatalf("pprof index: want 200, got %d", status)
	}
}

// TestServeMetrics_PprofToken: with a configured token the pprof endpoint is
// gated by the same bearer auth as /metrics.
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
