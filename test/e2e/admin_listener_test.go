// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
	"hivenet_router/internal/router"
)

// TestAdminListener_ProbeOnHTTPPortIsAudited: with --admin-addr, an /admin
// probe on the HTTP API port, plain or with a dot segment, is answered 404
// and still audited like any other request; the admin API answers on its
// own listener.
func TestAdminListener_ProbeOnHTTPPortIsAudited(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	adminAddr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
	base, _ := startRouterWith(t, routerOpts{
		AuthYAML: isoAuthYAML,
		AdminKey: isoAdminKey,
		Mutate:   func(c *config.Config) { c.AdminAddr = adminAddr },
	})
	do := func(method, url string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, url, nil)
		req.Header.Set("Authorization", "Bearer "+isoAdminKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body) //nolint:errcheck
		resp.Body.Close()
		return resp.StatusCode, resp.Header.Get("X-Request-ID")
	}
	if code, _ := do(http.MethodGet, "http://"+adminAddr+"/admin/health"); code != http.StatusOK {
		t.Fatalf("GET /admin/health on the admin listener: %d, want 200", code)
	}
	ids := map[string]string{}
	for _, probe := range []struct{ method, path string }{
		{http.MethodGet, "/admin/health"},
		{http.MethodDelete, "/admin/policy/models/../../../x"},
		{http.MethodGet, "/admin/models/%2e%2e/%2e%2e/x"},
	} {
		code, id := do(probe.method, base+probe.path)
		if code != http.StatusNotFound || id == "" {
			t.Fatalf("%s %s on the HTTP API port: %d, request ID %q; want 404 with a request ID", probe.method, probe.path, code, id)
		}
		ids[id] = probe.path
	}
	waitFor(t, 5*time.Second, "audit lines for the probes", func() bool {
		lines := auditLines(t)
		for id := range ids {
			if lines[id] == nil {
				return false
			}
		}
		return true
	})
	lines := auditLines(t)
	for id, p := range ids {
		if got := lines[id]["status_code"]; got != float64(http.StatusNotFound) {
			t.Errorf("audit line for %s: status_code %v, want 404", p, got)
		}
	}
}

// TestAdminListener_BusyPortRefusesStart: a router whose admin listener or
// HTTP API port cannot be bound refuses to start (Start returns an error, so
// the process exits non-zero) and leaves the other port unbound.
func TestAdminListener_BusyPortRefusesStart(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	for _, busyAdmin := range []bool{true, false} {
		name := "HTTP API port in use"
		if busyAdmin {
			name = "admin address in use"
		}
		t.Run(name, func(t *testing.T) {
			busy, err := net.Listen("tcp", fmt.Sprintf(":%d", freePort(t)))
			if err != nil {
				t.Fatal(err)
			}
			defer busy.Close() //nolint:errcheck
			_, busyPort, _ := net.SplitHostPort(busy.Addr().String())
			cfg := routerConfig(t, routerOpts{})
			cfg.AdminAddr = fmt.Sprintf(":%d", freePort(t))
			free := cfg.AdminAddr
			if busyAdmin {
				free, cfg.AdminAddr = cfg.HTTPPort, ":"+busyPort
			} else {
				cfg.HTTPPort = ":" + busyPort
			}
			r, err := router.New(cfg)
			if err != nil {
				t.Fatalf("router.New: %v", err)
			}
			defer r.Close() //nolint:errcheck
			started := make(chan error, 1)
			go func() { started <- r.Start() }()
			select {
			case err := <-started:
				if err == nil || !strings.Contains(err.Error(), "listener") {
					t.Fatalf("Start: %v, want a listener error", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Start did not refuse a port in use")
			}
			ln, err := net.Listen("tcp", free)
			if err != nil {
				t.Fatalf("%s still bound after a refused start: %v", free, err)
			}
			ln.Close() //nolint:errcheck
		})
	}
}
