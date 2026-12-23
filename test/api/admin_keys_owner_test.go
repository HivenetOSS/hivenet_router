// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"hivenet_router/internal/api"
	"hivenet_router/internal/policy"

	"github.com/gin-gonic/gin"
)

// TestAdminKeys_PerOwner drives the admin key API of a registry with
// per-owner versions (a multi-tenant router): ?owner= scopes a replace, a
// delete and the version to one owner; writes without it, or naming the
// wrong owner, are refused; another owner's keys never move.
func TestAdminKeys_PerOwner(t *testing.T) {
	h, reg := newAdminKeyHandlers(&policy.Policy{})
	reg.SetPerOwnerVersions(true)
	hash := func(token string) string { s := sha256.Sum256([]byte(token)); return hex.EncodeToString(s[:]) }
	entry := func(id, owner string) map[string]any {
		return map[string]any{"id": id, "key_hash": hash("tok-" + id), "owner": owner, "name": "n", "enabled": true, "allowed_models": []string{"m"}}
	}
	call := func(handler func(*api.Handlers, *gin.Context), method, target, id string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var rd *bytes.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			rd = bytes.NewReader(raw)
		} else {
			rd = bytes.NewReader(nil)
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(method, target, rd)
		c.Request.Header.Set("Content-Type", "application/json")
		if id != "" {
			c.Params = gin.Params{{Key: "id", Value: id}}
		}
		handler(h, c)
		return w
	}
	replace := func(owner, version string, keys ...any) *httptest.ResponseRecorder {
		target := "/admin/api-keys/replace"
		if owner != "" {
			target += "?owner=" + owner
		}
		if keys == nil {
			keys = []any{} // "keys" is required; [] removes every key
		}
		return call((*api.Handlers).ReplaceAPIKeys, http.MethodPost, target, "", map[string]any{"version": version, "keys": keys})
	}
	version := func(owner string) map[string]any {
		w := call((*api.Handlers).GetAPIKeyVersion, http.MethodGet, "/admin/api-keys/version?owner="+owner, "", nil)
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return out
	}
	authOK := func(id string) bool {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		req.Header.Set("Authorization", "Bearer tok-"+id)
		_, err := reg.Authenticate(req)
		return err == nil
	}

	if w := replace("org-a", "rev_00000100", entry("a1", "org-a")); w.Code != http.StatusOK {
		t.Fatalf("replace org-a: %d %s", w.Code, w.Body)
	}
	if w := replace("org-b", "rev_00000005", entry("b1", "org-b")); w.Code != http.StatusOK {
		t.Fatalf("replace org-b with a lower revision: %d %s", w.Code, w.Body)
	}
	if !authOK("a1") || !authOK("b1") {
		t.Fatal("both owners' keys must be in force")
	}
	if v := version("org-b"); v["version"] != "rev_00000005" || v["count"] != float64(1) || v["per_owner"] != true {
		t.Fatalf("version?owner=org-b = %v", v)
	}

	// A replace without an owner is refused: it would replace every tenant.
	if w := replace("", "rev_00000999"); w.Code != http.StatusBadRequest {
		t.Fatalf("replace without owner: %d %s, want 400", w.Code, w.Body)
	}
	// A body entry of another owner than ?owner= is a malformed push: 400.
	if w := replace("org-b", "rev_00000006", entry("a1", "org-a")); w.Code != http.StatusBadRequest {
		t.Fatalf("replace carrying org-a's entry for org-b: %d %s, want 400", w.Code, w.Body)
	}
	// An entry for org-b reusing the id of org-a's key: 409, nothing applied.
	if w := replace("org-b", "rev_00000006", entry("a1", "org-b")); w.Code != http.StatusConflict {
		t.Fatalf("replace taking org-a's key id for org-b: %d %s, want 409", w.Code, w.Body)
	}
	// Stale for the owner: 409 with the owner's current version.
	w := replace("org-b", "rev_00000004")
	var stale map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &stale)
	if w.Code != http.StatusConflict || stale["current_version"] != "rev_00000005" {
		t.Fatalf("stale replace: %d %s, want 409 with org-b's version", w.Code, w.Body)
	}

	// Upsert moving a key to another owner: 409.
	up := entry("a1", "org-b")
	up["version"] = "rev_00000009"
	if w := call((*api.Handlers).UpsertAPIKey, http.MethodPut, "/admin/api-keys/a1", "a1", up); w.Code != http.StatusConflict {
		t.Fatalf("upsert of org-a's key as org-b: %d %s, want 409", w.Code, w.Body)
	}

	// Delete: owner required, wrong owner refused, right owner deletes.
	if w := call((*api.Handlers).DeleteAPIKey, http.MethodDelete, "/admin/api-keys/a1?version=rev_00000101", "a1", nil); w.Code != http.StatusBadRequest {
		t.Fatalf("delete without owner: %d %s, want 400", w.Code, w.Body)
	}
	if w := call((*api.Handlers).DeleteAPIKey, http.MethodDelete, "/admin/api-keys/a1?version=rev_00000101&owner=org-b", "a1", nil); w.Code != http.StatusConflict {
		t.Fatalf("delete under the wrong owner: %d %s, want 409", w.Code, w.Body)
	}
	if !authOK("a1") {
		t.Fatal("refused deletes must leave the key in force")
	}
	if w := call((*api.Handlers).DeleteAPIKey, http.MethodDelete, "/admin/api-keys/a1?version=rev_00000101&owner=org-a", "a1", nil); w.Code != http.StatusOK {
		t.Fatalf("delete under its owner: %d %s", w.Code, w.Body)
	}
	if authOK("a1") || !authOK("b1") {
		t.Fatal("the delete must remove org-a's key only")
	}
}

// TestAdminKeys_OwnerScopedReplaceNeedsMultiTenant: without per-owner
// versions (single-tenant router) ?owner= on a replace is refused and the
// full replace works as before.
func TestAdminKeys_OwnerScopedReplaceNeedsMultiTenant(t *testing.T) {
	h, reg := newAdminKeyHandlers(&policy.Policy{})
	hash := sha256.Sum256([]byte("tok-k1"))
	body, _ := json.Marshal(map[string]any{"version": "v1", "keys": []any{map[string]any{"id": "k1", "key_hash": hex.EncodeToString(hash[:]), "owner": "acme", "name": "n", "enabled": true}}})
	do := func(target string) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		h.ReplaceAPIKeys(c)
		return w.Code
	}
	if code := do("/admin/api-keys/replace?owner=acme"); code != http.StatusBadRequest {
		t.Fatalf("owner-scoped replace on a single-tenant registry: %d, want 400", code)
	}
	if code := do("/admin/api-keys/replace"); code != http.StatusOK {
		t.Fatalf("full replace: %d, want 200", code)
	}
	if v, n := reg.Version(); v != "v1" || n != 1 {
		t.Fatalf("registry = %q, %d", v, n)
	}
}
