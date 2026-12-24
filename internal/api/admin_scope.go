// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"net/http"
	"slices"
	"strings"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"

	"github.com/gin-gonic/gin"
)

// ctxKeyAdminScopes holds, for a caller with an admin token of the admin
// tokens file, the token's scopes (auth.AuthResult.AdminScopes).
const ctxKeyAdminScopes = "admin_scopes"

// adminRouteScopes is the scope of every admin route, by its gin route path.
// A route missing here is refused to every scoped token (deny by default):
// add a route and its scope together. TestAdminRoutes_EveryRouteHasAScope
// fails when a route has none.
var adminRouteScopes = map[string]string{
	"/admin/health":                  auth.ScopeRead,
	"/admin/routing-table":           auth.ScopeRead,
	"/admin/registration-stream":     auth.ScopeRead,
	"/admin/models":                  auth.ScopeRead,
	"/admin/models/*model":           auth.ScopeRead,
	"/admin/demand-stream":           auth.ScopeRelay,
	"/admin/storage":                 auth.ScopeOps,
	"/admin/metrics/reset":           auth.ScopeOps,
	"/admin/policy":                  auth.ScopePolicy,
	"/admin/policy/models":           auth.ScopePolicy,
	"/admin/policy/models/*name":     auth.ScopePolicy,
	"/admin/api-keys":                auth.ScopeKeys,
	"/admin/api-keys/:id":            auth.ScopeKeys,
	"/admin/api-keys/replace":        auth.ScopeKeys,
	"/admin/api-keys/replace-owners": auth.ScopeKeys,
	"/admin/api-keys/version":        auth.ScopeKeys,
	"/admin/api-keys/owners":         auth.ScopeKeys,
	"/admin/sibling-map":             auth.ScopeMap,
}

// adminReadRoutes are the reads the read scope covers besides its own routes:
// GET requests that show what a router holds and no secret (versions, owner
// names and key counts, policies, the sibling map). So a runbook check or a
// dashboard does not need the token that can change what it looks at. The
// list of the keys themselves (GET /admin/api-keys, /admin/api-keys/:id) is
// not one of them.
var adminReadRoutes = map[string]bool{
	"/admin/api-keys/version":    true,
	"/admin/api-keys/owners":     true,
	"/admin/policy":              true,
	"/admin/policy/models":       true,
	"/admin/policy/models/*name": true,
	"/admin/sibling-map":         true,
}

// AdminRouteScope returns the scope of an admin route (its gin route path),
// and false when it has none.
func AdminRouteScope(routePath string) (string, bool) {
	s, ok := adminRouteScopes[routePath]
	return s, ok
}

// AdminRoutes returns the path of every admin route the server serves.
func (s *Server) AdminRoutes() []string {
	var out []string
	for _, r := range s.engine.Routes() {
		if (r.Path == "/admin" || strings.HasPrefix(r.Path, "/admin/")) && !slices.Contains(out, r.Path) {
			out = append(out, r.Path)
		}
	}
	return out
}

// AdminScope refuses with 403 an admin call whose token lacks the route's
// scope. A caller with no scopes in context (the keys of
// HIVENET_ROUTER_ADMIN_API_KEYS, or admin auth off) passes, as before scoped
// tokens existed. Runs after AuthMiddleware.
func AdminScope() gin.HandlerFunc {
	return func(c *gin.Context) {
		v, ok := c.Get(ctxKeyAdminScopes)
		if !ok {
			c.Next()
			return
		}
		scopes, _ := v.([]string)
		if scopesAllow(scopes, c.Request.Method, c.FullPath()) {
			c.Next()
			return
		}
		abortWithRouterError(c, http.StatusForbidden, domain.ErrCodeAdminScopeForbidden, "this admin token is not allowed on this route", domain.SourceRouter)
	}
}

// scopesAllow reports whether a token with scopes may call the admin route
// with method: it has the route's scope, or every scope, or the read scope
// for a GET of adminReadRoutes. A route with no scope is closed to every
// token but one with every scope.
func scopesAllow(scopes []string, method, route string) bool {
	if slices.Contains(scopes, auth.ScopeAll) {
		return true
	}
	need, known := adminRouteScopes[route]
	if !known {
		return false
	}
	if slices.Contains(scopes, need) {
		return true
	}
	return method == http.MethodGet && adminReadRoutes[route] && slices.Contains(scopes, auth.ScopeRead)
}

// AdminStreamAllowed returns the re-check of a long-lived admin stream: the
// caller's credential must still authenticate and, for a token of the admin
// tokens file, still carry the scope of the stream's route. A token removed
// from the file, or whose scopes no longer include the route's, ends the
// stream it opened before. Callers without scopes (the keys of
// HIVENET_ROUTER_ADMIN_API_KEYS) pass, as in AdminScope.
func AdminStreamAllowed(adminAuth auth.Provider) func(r *http.Request) bool {
	return func(r *http.Request) bool {
		res, err := adminAuth.Authenticate(r)
		if err != nil {
			return false
		}
		if res == nil || res.AdminScopes == nil {
			return true
		}
		return scopesAllow(res.AdminScopes, r.Method, r.URL.Path)
	}
}
