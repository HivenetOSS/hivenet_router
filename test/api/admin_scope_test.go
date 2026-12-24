// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"

	"github.com/gin-gonic/gin"
)

// scopedAdminServer serves the admin routes with the admin tokens file of
// tokens (token → scopes); key "*" is the legacy admin key, with no scopes.
func scopedAdminServer(t *testing.T, tokens map[string][]string) *api.Server {
	t.Helper()
	var b strings.Builder
	b.WriteString("tokens:\n")
	i := 0
	for tok, scopes := range tokens {
		h := sha256.Sum256([]byte(tok))
		fmt.Fprintf(&b, "  - name: t%d\n    sha256: %s\n    scopes: [%s]\n", i, hex.EncodeToString(h[:]), strings.Join(scopes, ", "))
		i++
	}
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	adminProv, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	return newAdminServer(t, adminProv)
}

func newAdminServer(t *testing.T, adminProv auth.Provider) *api.Server {
	t.Helper()
	apiProv, err := auth.NewStaticKeyProvider(isoKeys())
	if err != nil {
		t.Fatal(err)
	}
	lim := &fakeLimiter{remaining: 1_000_000, inAllowed: true, inRemaining: 1_000_000}
	healthy := func(string) int { return 1 }
	h := api.NewHandlers(
		aliasStorage{}, nil, make(chan *domain.PendingRequest, 8), 2*time.Second,
		nil, nil, lim,
		nil, nil, nil, nil, nil, nil,
		healthy,
		nil, nil, nil, nil, nil, nil, nil,
	)
	srv := api.NewServer(h, ":0", apiProv, adminProv, lim, metrics.NewRouterMetrics(), healthy, 1<<20)
	t.Cleanup(srv.Close)
	return srv
}

func adminDo(s *api.Server, method, path, token string) int {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader("{}"))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	s.ServeHTTP(w, r)
	return w.Code
}

// TestAdminRoutes_EveryRouteHasAScope fails when an admin route is added
// without a scope: such a route would be refused to every scoped token
// (deny by default), and the scope must be decided with the route.
func TestAdminRoutes_EveryRouteHasAScope(t *testing.T) {
	s := newIsoServer(t).srv
	routes := s.AdminRoutes()
	if len(routes) < 15 {
		t.Fatalf("only %d admin routes found: %v", len(routes), routes)
	}
	for _, r := range routes {
		if _, ok := api.AdminRouteScope(r); !ok {
			t.Errorf("admin route %s has no scope: add it to adminRouteScopes", r)
		}
	}
}

// adminCalls is calls of every scope, with the scope each needs. readToo
// marks the reads that show state and no secret: the read scope covers them
// as well, so that a check does not take the token that can change things.
var adminCalls = []struct {
	method, path, scope string
	readToo             bool
}{
	{http.MethodGet, "/admin/api-keys/version", auth.ScopeKeys, true},
	{http.MethodGet, "/admin/api-keys/owners", auth.ScopeKeys, true},
	{http.MethodGet, "/admin/api-keys", auth.ScopeKeys, false},
	{http.MethodGet, "/admin/api-keys/k1", auth.ScopeKeys, false},
	{http.MethodPost, "/admin/api-keys/replace", auth.ScopeKeys, false},
	{http.MethodPost, "/admin/api-keys/replace-owners", auth.ScopeKeys, false},
	{http.MethodPost, "/admin/api-keys/owners", auth.ScopeKeys, false},
	{http.MethodDelete, "/admin/api-keys/k1", auth.ScopeKeys, false},
	{http.MethodGet, "/admin/health", auth.ScopeRead, false},
	{http.MethodGet, "/admin/routing-table", auth.ScopeRead, false},
	{http.MethodGet, "/admin/models", auth.ScopeRead, false},
	{http.MethodGet, "/admin/policy", auth.ScopePolicy, true},
	{http.MethodGet, "/admin/policy/models", auth.ScopePolicy, true},
	{http.MethodGet, "/admin/policy/models/m", auth.ScopePolicy, true},
	{http.MethodPut, "/admin/policy", auth.ScopePolicy, false},
	{http.MethodPut, "/admin/policy/models/m", auth.ScopePolicy, false},
	{http.MethodDelete, "/admin/policy/models/m", auth.ScopePolicy, false},
	{http.MethodGet, "/admin/sibling-map", auth.ScopeMap, true},
	{http.MethodPost, "/admin/sibling-map", auth.ScopeMap, false},
	{http.MethodGet, "/admin/demand-stream", auth.ScopeRelay, false},
	{http.MethodGet, "/admin/storage", auth.ScopeOps, false},
	{http.MethodPost, "/admin/metrics/reset", auth.ScopeOps, false},
}

// TestAdminScope_EachTokenOnlyItsRoutes checks every scope against every
// call: a token reaches the routes of its scopes and is refused (403
// admin_scope_forbidden) everywhere else; scope all reaches every route.
func TestAdminScope_EachTokenOnlyItsRoutes(t *testing.T) {
	tokens := map[string][]string{"tok-all": {auth.ScopeAll}}
	for _, sc := range []string{auth.ScopeKeys, auth.ScopeRead, auth.ScopePolicy, auth.ScopeMap, auth.ScopeRelay, auth.ScopeOps} {
		tokens["tok-"+sc] = []string{sc}
	}
	tokens["tok-read-relay"] = []string{auth.ScopeRead, auth.ScopeRelay}
	s := scopedAdminServer(t, tokens)
	for tok, scopes := range tokens {
		for _, call := range adminCalls {
			allowed := false
			for _, sc := range scopes {
				allowed = allowed || sc == auth.ScopeAll || sc == call.scope || (call.readToo && sc == auth.ScopeRead)
			}
			code := adminDo(s, call.method, call.path, tok)
			switch {
			case allowed && (code == http.StatusForbidden || code == http.StatusUnauthorized):
				t.Errorf("%s (%v) on %s %s: %d, want it allowed", tok, scopes, call.method, call.path, code)
			case !allowed && code != http.StatusForbidden:
				t.Errorf("%s (%v) on %s %s: %d, want 403", tok, scopes, call.method, call.path, code)
			}
		}
	}
	// The read-only token on the API keys: refused, with the code.
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/admin/api-keys", nil)
	r.Header.Set("Authorization", "Bearer tok-read")
	s.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "admin_scope_forbidden") {
		t.Fatalf("read token on /admin/api-keys: %d %s, want 403 admin_scope_forbidden", w.Code, w.Body)
	}
}

// TestAdminScope_LegacyKeysReachEveryRoute checks the behaviour without the
// tokens file: an admin key of HIVENET_ROUTER_ADMIN_API_KEYS has no scopes
// and reaches every admin route, as before.
func TestAdminScope_LegacyKeysReachEveryRoute(t *testing.T) {
	s := newIsoServer(t).srv
	for _, call := range adminCalls {
		if code := adminDo(s, call.method, call.path, isoAdminKey); code == http.StatusForbidden || code == http.StatusUnauthorized {
			t.Errorf("legacy admin key on %s %s: %d, want it allowed", call.method, call.path, code)
		}
	}
}

// TestAdminScope_DenyByDefault checks the middleware on an admin route with
// no scope, as a route added later without one: every scoped token is
// refused, except scope all; a caller with no scopes (a legacy admin key)
// passes.
func TestAdminScope_DenyByDefault(t *testing.T) {
	gin.SetMode(gin.TestMode)
	call := func(scopes []string) int {
		e := gin.New()
		e.GET("/admin/new-route", func(c *gin.Context) {
			if scopes != nil {
				c.Set("admin_scopes", scopes) // what AuthMiddleware sets for a scoped token
			}
			c.Next()
		}, api.AdminScope(), func(c *gin.Context) { c.Status(http.StatusOK) })
		w := httptest.NewRecorder()
		e.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/admin/new-route", nil))
		return w.Code
	}
	if _, ok := api.AdminRouteScope("/admin/new-route"); ok {
		t.Fatal("the test route has a scope")
	}
	for _, scopes := range [][]string{{auth.ScopeRead}, {auth.ScopeKeys, auth.ScopeOps}} {
		if code := call(scopes); code != http.StatusForbidden {
			t.Errorf("scopes %v on a route with no scope: %d, want 403", scopes, code)
		}
	}
	if code := call([]string{auth.ScopeAll}); code != http.StatusOK {
		t.Errorf("scope all: %d, want 200", code)
	}
	if code := call(nil); code != http.StatusOK {
		t.Errorf("no scopes (legacy key): %d, want 200", code)
	}
}

// TestAdminStreamAllowed_FollowsTheTokensScopes checks the re-check of an open
// admin stream: it passes while the token keeps the stream route's scope (or
// all), and fails once the token loses that scope or leaves the file, so a
// feed opened before the change does not outlive it. The legacy admin keys,
// without scopes, pass.
func TestAdminStreamAllowed_FollowsTheTokensScopes(t *testing.T) {
	entry := func(name, tok string, scopes ...string) string {
		h := sha256.Sum256([]byte(tok))
		return fmt.Sprintf("  - name: %s\n    sha256: %s\n    scopes: [%s]\n", name, hex.EncodeToString(h[:]), strings.Join(scopes, ", "))
	}
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("tokens:\n"+body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(entry("relay", "tok-relay", "relay") + entry("reader", "tok-read", "read") + entry("root", "tok-all", "all"))
	p, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	allowed := api.AdminStreamAllowed(p)
	call := func(route, tok string) bool {
		r := httptest.NewRequest(http.MethodGet, route, nil)
		r.Header.Set("Authorization", "Bearer "+tok)
		return allowed(r)
	}
	for _, c := range []struct {
		route, tok string
		want       bool
	}{
		{"/admin/demand-stream", "tok-relay", true},
		{"/admin/demand-stream", "tok-read", false},
		{"/admin/demand-stream", "tok-all", true},
		{"/admin/registration-stream", "tok-read", true},
		{"/admin/registration-stream", "tok-relay", false},
		{"/admin/demand-stream", "tok-unknown", false},
	} {
		if got := call(c.route, c.tok); got != c.want {
			t.Errorf("%s with %s: %v, want %v", c.route, c.tok, got, c.want)
		}
	}

	// The relay token is narrowed to read: its open demand feed must end.
	write(entry("relay", "tok-relay", "read") + entry("reader", "tok-read", "read"))
	if _, err := p.Reload(); err != nil {
		t.Fatal(err)
	}
	if call("/admin/demand-stream", "tok-relay") {
		t.Error("demand feed still allowed after relay was removed from the token")
	}
	if call("/admin/demand-stream", "tok-all") {
		t.Error("demand feed still allowed after the token left the file")
	}
	if !call("/admin/registration-stream", "tok-relay") {
		t.Error("registration feed refused although the token now has read")
	}

	legacy, err := auth.NewStaticAdminKeyProvider([]string{strings.Repeat("k", 32)})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/admin/demand-stream", nil)
	r.Header.Set("Authorization", "Bearer "+strings.Repeat("k", 32))
	if !api.AdminStreamAllowed(legacy)(r) {
		t.Error("legacy admin key refused on the demand feed")
	}
}
