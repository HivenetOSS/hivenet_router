// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"net/http"
	"testing"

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
