// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/metrics"
)

// TestServerTimeouts: both servers bound the time to send a request's
// headers (and the admin TLS handshake), the admin listener closes idle
// connections, and neither has a read or write timeout, which would cut a
// long-lived SSE stream.
func TestServerTimeouts(t *testing.T) {
	srv := NewServer(&Handlers{}, "0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
	t.Cleanup(srv.Close)
	srv.SetAdminListener(":0", nil)
	for name, hs := range map[string]*http.Server{"HTTP API": srv.httpServer, "admin": srv.adminServer} {
		if hs.ReadHeaderTimeout != readHeaderTimeout {
			t.Errorf("%s: ReadHeaderTimeout %v, want %v", name, hs.ReadHeaderTimeout, readHeaderTimeout)
		}
		if hs.ReadTimeout != 0 || hs.WriteTimeout != 0 {
			t.Errorf("%s: ReadTimeout %v WriteTimeout %v, want none (SSE)", name, hs.ReadTimeout, hs.WriteTimeout)
		}
	}
	if srv.adminServer.IdleTimeout != adminIdleTimeout {
		t.Errorf("admin: IdleTimeout %v, want %v", srv.adminServer.IdleTimeout, adminIdleTimeout)
	}
}

// TestReady_AdminListenerDown: a router whose admin listener stops while it
// runs reports not ready; a graceful shutdown of it does not count.
func TestReady_AdminListenerDown(t *testing.T) {
	ready := func(srv *Server) int {
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
		return w.Code
	}
	start := func() *Server {
		srv := NewServer(&Handlers{}, "127.0.0.1:0", nil, nil, nil, metrics.NewRouterMetrics(), nil, 0)
		t.Cleanup(srv.Close)
		srv.SetAdminListener("127.0.0.1:0", nil)
		if err := srv.Listen(); err != nil {
			t.Fatal(err)
		}
		return srv
	}

	srv := start()
	done := make(chan struct{})
	go func() { srv.serveAdmin(srv.adminLn); close(done) }()
	if got := ready(srv); got != http.StatusOK {
		t.Fatalf("/ready with the admin listener up = %d, want 200", got)
	}
	_ = srv.adminLn.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serveAdmin did not return")
	}
	if got := ready(srv); got != http.StatusServiceUnavailable {
		t.Fatalf("/ready with the admin listener down = %d, want 503", got)
	}
	_ = srv.httpLn.Close()

	srv = start()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	srv.serveAdmin(srv.adminLn)
	if srv.adminDown.Load() {
		t.Fatal("a graceful shutdown must not count as a failure")
	}
}

// TestCanonicalPath: a path with an empty, "." or ".." segment is not
// canonical; a trailing slash is.
func TestCanonicalPath(t *testing.T) {
	for p, want := range map[string]bool{
		"/":                         true,
		"/admin":                    true,
		"/admin/":                   true,
		"/admin/health":             true,
		"/v1/models/org/model":      true,
		"/v1/models/a..b":           true,
		"":                          false,
		"admin/health":              false,
		"*":                         false,
		"//admin":                   false,
		"/admin//health":            false,
		"/admin/./health":           false,
		"/admin/..":                 false,
		"/admin/.":                  false,
		"/v1/models/../../admin":    false,
		"/admin/models/../../x":     false,
		"/admin/policy/models/../x": false,
	} {
		if got := canonicalPath(p); got != want {
			t.Errorf("canonicalPath(%q) = %v, want %v", p, got, want)
		}
	}
}
