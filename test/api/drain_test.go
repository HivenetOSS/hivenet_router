// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestReady_Draining: /ready reports "shutting down" once the server starts
// draining, and only that server: the state is the server's own.
func TestReady_Draining(t *testing.T) {
	ready := func(s interface {
		ServeHTTP(http.ResponseWriter, *http.Request)
	}) (int, string) {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
		return w.Code, w.Body.String()
	}
	a, b := newIsoServer(t).srv, newIsoServer(t).srv
	if code, body := ready(a); code != http.StatusOK {
		t.Fatalf("/ready before the drain: %d %s", code, body)
	}
	a.StartDrain()
	if !a.Draining() || b.Draining() {
		t.Fatalf("Draining: a %v, b %v; want true and false", a.Draining(), b.Draining())
	}
	if code, body := ready(a); code != http.StatusServiceUnavailable || !strings.Contains(body, "shutting down") {
		t.Errorf("/ready while draining: %d %s, want 503 shutting down", code, body)
	}
	if code, body := ready(b); code != http.StatusOK {
		t.Errorf("/ready of another server: %d %s, want 200", code, body)
	}
	a.StartDrain() // a second call does nothing
}
