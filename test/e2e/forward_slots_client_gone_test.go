// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// A client that sends a request and closes the connection at once must not
// keep its place in the pool's admission until the request timeout: the
// requests of the other clients of the pool would be refused meanwhile.
func TestClientGone_AdmissionIsFreedAtOnce(t *testing.T) {
	const timeout = 30 * time.Second
	backend := startStubBackend(t)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) { c.RequestTimeout = timeout }})
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "a.key"))
	waitFor(t, 20*time.Second, "agent registered", func() bool { return modelHealthy(base) })
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	gauge := fmt.Sprintf(`hivenet_admission_inflight_requests{model=%q,pool=""} `, stubModel)
	inflight := func() string { return strings.TrimSpace(strings.TrimPrefix(metricLine(metricsURL, gauge), gauge)) }

	// One normal request, so the gauge exists.
	resp, err := postChat(base, false)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("warm-up: %v %v", resp, err)
	}
	resp.Body.Close()
	waitFor(t, 5*time.Second, "admission idle after the warm-up", func() bool { return inflight() == "0" })

	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":10}`, stubModel)
	raw := fmt.Sprintf("POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	for i := 0; i < 8; i++ {
		conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		conn.Close() // the client leaves at once
	}

	// Well before the request timeout, nothing of them is left in the
	// admission, and another client is served.
	waitFor(t, 5*time.Second, "admission free after the clients left", func() bool { return inflight() == "0" })
	resp, err = postChat(base, false)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("a request after the abandoned ones: %v %v, want 200", resp, err)
	}
	resp.Body.Close()
}
