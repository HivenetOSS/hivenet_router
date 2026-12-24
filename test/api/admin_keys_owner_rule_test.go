// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/policy"

	"github.com/gin-gonic/gin"
)

// ownerAPI drives the admin key handlers of one registry.
type ownerAPI struct {
	t   *testing.T
	h   *api.Handlers
	reg *auth.DynamicKeyProvider
}

func newOwnerAPI(t *testing.T, perOwner bool) *ownerAPI {
	h, reg := newAdminKeyHandlers(&policy.Policy{})
	reg.SetPerOwnerVersions(perOwner)
	return &ownerAPI{t: t, h: h, reg: reg}
}

func tokenHash(token string) string {
	s := sha256.Sum256([]byte(token))
	return hex.EncodeToString(s[:])
}

func ownerEntry(id, owner string) map[string]any {
	return map[string]any{"id": id, "key_hash": tokenHash("tok-" + id), "owner": owner, "name": "n", "enabled": true, "allowed_models": []string{"m"}}
}

func (a *ownerAPI) call(handler func(*api.Handlers, *gin.Context), method, target, id string, body any) *httptest.ResponseRecorder {
	a.t.Helper()
	raw := []byte(nil)
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, target, bytes.NewReader(raw))
	c.Request.Header.Set("Content-Type", "application/json")
	if id != "" {
		c.Params = gin.Params{{Key: "id", Value: id}}
	}
	handler(a.h, c)
	return w
}

func (a *ownerAPI) put(id, owner, query, version string) *httptest.ResponseRecorder {
	body := ownerEntry(id, owner)
	body["version"] = version
	return a.call((*api.Handlers).UpsertAPIKey, http.MethodPut, "/admin/api-keys/"+id+query, id, body)
}

func (a *ownerAPI) del(id, query string) *httptest.ResponseRecorder {
	return a.call((*api.Handlers).DeleteAPIKey, http.MethodDelete, "/admin/api-keys/"+id+query, id, nil)
}

func (a *ownerAPI) replace(query, version string, keys ...any) *httptest.ResponseRecorder {
	if keys == nil {
		keys = []any{} // "keys" is required; [] removes every key
	}
	return a.call((*api.Handlers).ReplaceAPIKeys, http.MethodPost, "/admin/api-keys/replace"+query, "", map[string]any{"version": version, "keys": keys})
}

func (a *ownerAPI) version(query string) (int, map[string]any) {
	w := a.call((*api.Handlers).GetAPIKeyVersion, http.MethodGet, "/admin/api-keys/version"+query, "", nil)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func (a *ownerAPI) reconcile(body any) (int, map[string]any) {
	w := a.call((*api.Handlers).ReconcileAPIKeyOwners, http.MethodPost, "/admin/api-keys/owners", "", body)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func (a *ownerAPI) has(id string) bool {
	_, ok := a.reg.GetKey(id)
	return ok
}

// TestAdminKeys_OwnerQueryRule checks the ?owner= rule on every endpoint in
// both modes:
//   - PUT: optional; must equal the body's owner (400 otherwise), both modes;
//   - DELETE: required and checked multi-tenant; ignored single-tenant;
//   - replace: required multi-tenant; refused (400) single-tenant;
//   - version: optional in both modes;
//   - an invalid owner (control character, leading space, reserved) is a 400.
func TestAdminKeys_OwnerQueryRule(t *testing.T) {
	invalid := []string{"?owner=bad%0Aowner", "?owner=%20org-a", "?owner=admin", "?owner=org%E2%80%8Ba"}

	t.Run("single-tenant", func(t *testing.T) {
		a := newOwnerAPI(t, false)
		if w := a.put("k1", "org-a", "?owner=org-a", "v1"); w.Code != http.StatusOK {
			t.Fatalf("PUT ?owner= equal to the body: %d %s", w.Code, w.Body)
		}
		if w := a.put("k1", "org-a", "?owner=org-b", "v2"); w.Code != http.StatusBadRequest {
			t.Fatalf("PUT ?owner= differing from the body: %d %s, want 400", w.Code, w.Body)
		}
		// DELETE ignores ?owner=, even another owner's or an invalid one.
		if w := a.del("k1", "?version=v3&owner=org-b"); w.Code != http.StatusOK || a.has("k1") {
			t.Fatalf("DELETE ?owner= on single-tenant: %d %s, want 200 and the key deleted", w.Code, w.Body)
		}
		if w := a.del("k1", "?version=v4&owner=bad%0Aowner"); w.Code != http.StatusOK {
			t.Fatalf("DELETE with an invalid ?owner= on single-tenant: %d %s, want 200 (ignored)", w.Code, w.Body)
		}
		if w := a.replace("?owner=org-a", "v5", ownerEntry("k2", "org-a")); w.Code != http.StatusBadRequest {
			t.Fatalf("replace ?owner= on single-tenant: %d %s, want 400", w.Code, w.Body)
		}
		if code, v := a.version("?owner=org-a"); code != http.StatusOK || v["version"] != "v4" || v["per_owner"] != false {
			t.Fatalf("version ?owner= on single-tenant: %d %v, want the registry version", code, v)
		}
		for _, q := range invalid {
			if w := a.put("k3", "org-a", q, "v6"); w.Code != http.StatusBadRequest {
				t.Fatalf("PUT %s: %d, want 400", q, w.Code)
			}
			if code, _ := a.version(q); code != http.StatusBadRequest {
				t.Fatalf("version %s: %d, want 400", q, code)
			}
		}
	})

	t.Run("multi-tenant", func(t *testing.T) {
		a := newOwnerAPI(t, true)
		if w := a.put("k1", "org-a", "", "rev_00000001"); w.Code != http.StatusOK {
			t.Fatalf("PUT without ?owner=: %d %s", w.Code, w.Body)
		}
		if w := a.put("k1", "org-a", "?owner=org-a", "rev_00000002"); w.Code != http.StatusOK {
			t.Fatalf("PUT ?owner= equal to the body: %d %s", w.Code, w.Body)
		}
		if w := a.put("k1", "org-a", "?owner=org-b", "rev_00000003"); w.Code != http.StatusBadRequest {
			t.Fatalf("PUT ?owner= differing from the body: %d %s, want 400", w.Code, w.Body)
		}
		if w := a.del("k1", "?version=rev_00000003"); w.Code != http.StatusBadRequest {
			t.Fatalf("DELETE without ?owner=: %d %s, want 400", w.Code, w.Body)
		}
		if w := a.del("k1", "?version=rev_00000003&owner=org-b"); w.Code != http.StatusConflict {
			t.Fatalf("DELETE under another owner: %d %s, want 409", w.Code, w.Body)
		}
		if w := a.replace("", "rev_00000003"); w.Code != http.StatusBadRequest {
			t.Fatalf("replace without ?owner=: %d %s, want 400", w.Code, w.Body)
		}
		for _, q := range invalid {
			if w := a.put("k1", "org-a", q, "rev_00000004"); w.Code != http.StatusBadRequest {
				t.Fatalf("PUT %s: %d, want 400", q, w.Code)
			}
			if w := a.del("k1", "?version=rev_00000004&"+q[1:]); w.Code != http.StatusBadRequest {
				t.Fatalf("DELETE %s: %d, want 400", q, w.Code)
			}
			if w := a.replace(q, "rev_00000004"); w.Code != http.StatusBadRequest {
				t.Fatalf("replace %s: %d, want 400", q, w.Code)
			}
			if code, _ := a.version(q); code != http.StatusBadRequest {
				t.Fatalf("version %s: %d, want 400", q, code)
			}
		}
		if !a.has("k1") {
			t.Fatal("refused requests must leave the key in force")
		}
		// A URL-encoded owner with a plain space inside is valid.
		if w := a.put("k9", "org with space", "?owner=org%20with%20space", "rev_00000001"); w.Code != http.StatusOK {
			t.Fatalf("PUT ?owner= encoded: %d %s", w.Code, w.Body)
		}
		if w := a.del("k9", "?version=rev_00000002&owner=org%20with%20space"); w.Code != http.StatusOK || a.has("k9") {
			t.Fatalf("DELETE ?owner= encoded: %d %s", w.Code, w.Body)
		}
	})
}

// A request refused for its owner (a replace without ?owner= on a
// multi-tenant router, ?owner= on a single-tenant one) is not a push with an
// invalid entry: no hivenet_api_key_push_rejected_total.
func TestAdminKeys_OwnerRefusalIsNotAPushRejection(t *testing.T) {
	for _, perOwner := range []bool{true, false} {
		a := newOwnerAPI(t, perOwner)
		var rejected atomic.Int32
		a.h.SetKeyPushRejectedObserver(func(string) { rejected.Add(1) })
		query := ""
		if !perOwner {
			query = "?owner=org-a"
		}
		// Even with an invalid entry in the body: the owner rule comes first.
		bad := ownerEntry("k1", "org-a")
		bad["key_hash"] = "not-hex"
		if w := a.replace(query, "rev_00000001", ownerEntry("k0", "org-a"), bad); w.Code != http.StatusBadRequest {
			t.Fatalf("per-owner %v: %d %s, want 400", perOwner, w.Code, w.Body)
		}
		if n := rejected.Load(); n != 0 {
			t.Fatalf("per-owner %v: push-rejected counter bumped %d times", perOwner, n)
		}
		if perOwner {
			// The counter still counts a real invalid entry.
			if w := a.replace("?owner=org-a", "rev_00000001", bad); w.Code != http.StatusBadRequest || rejected.Load() != 1 {
				t.Fatalf("invalid entry: %d, counter %d", w.Code, rejected.Load())
			}
		}
	}
}

// PUT reusing another owner's key_hash is a 409 (the documented answer for a
// write that would take another owner's key), not a 400.
func TestAdminKeys_UpsertHashOfAnotherOwnerIsConflict(t *testing.T) {
	a := newOwnerAPI(t, true)
	if w := a.put("a1", "org-a", "", "rev_00000001"); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	body := ownerEntry("b9", "org-b")
	body["key_hash"] = tokenHash("tok-a1")
	body["version"] = "rev_00000001"
	if w := a.call((*api.Handlers).UpsertAPIKey, http.MethodPut, "/admin/api-keys/b9", "b9", body); w.Code != http.StatusConflict {
		t.Fatalf("PUT reusing org-a's key_hash for org-b: %d %s, want 409", w.Code, w.Body)
	}
}

// TestAdminKeys_ReconcileOwners drives POST /admin/api-keys/owners.
func TestAdminKeys_ReconcileOwners(t *testing.T) {
	if code, _ := newOwnerAPI(t, false).reconcile(map[string]any{"owners": []string{"org-a"}}); code != http.StatusBadRequest {
		t.Fatalf("single-tenant: %d, want 400", code)
	}

	a := newOwnerAPI(t, true)
	for _, o := range []string{"org-a", "org-b", "org-c"} {
		if w := a.replace("?owner="+o, "rev_00000001", ownerEntry(o+"-1", o), ownerEntry(o+"-2", o)); w.Code != http.StatusOK {
			t.Fatal(w.Body)
		}
	}
	if code, v := a.version("?owner=org-a"); code != http.StatusOK || v["confirmed"] != true {
		t.Fatalf("version?owner=org-a after its replace: %v", v)
	}
	if code, v := a.version("?owner=org-z"); code != http.StatusOK || v["confirmed"] != false {
		t.Fatalf("version?owner=org-z (never replaced): %v", v)
	}
	if _, v := a.version(""); v["unconfirmed_owners"] != float64(0) || v["confirmed"] != true {
		t.Fatalf("version: %v", v)
	}

	for _, body := range []any{
		map[string]any{"owners": []string{}},
		map[string]any{},
		map[string]any{"owners": []string{"org-a", "bad\u0000owner"}},
		map[string]any{"owners": []string{"org-a", ""}},
		map[string]any{"owners": "org-a"},
	} {
		if code, out := a.reconcile(body); code != http.StatusBadRequest {
			t.Fatalf("reconcile %v: %d %v, want 400", body, code, out)
		}
	}
	if !a.has("org-c-1") {
		t.Fatal("refused reconciles must change nothing")
	}

	code, out := a.reconcile(map[string]any{"owners": []string{"org-a", "org-b"}})
	if code != http.StatusOK || out["removed_keys"] != float64(2) {
		t.Fatalf("reconcile: %d %v", code, out)
	}
	list, _ := out["removed_owners"].([]any)
	if len(list) != 1 {
		t.Fatalf("removed_owners = %v", out["removed_owners"])
	}
	if first, _ := list[0].(map[string]any); first["owner"] != "org-c" || first["keys"] != float64(2) {
		t.Fatalf("removed_owners = %v", list)
	}
	if a.has("org-c-1") || !a.has("org-a-1") || !a.has("org-b-2") {
		t.Fatal("only org-c's keys must be removed")
	}
	if _, v := a.version("?owner=org-c"); v["version"] != "" || v["count"] != float64(0) {
		t.Fatalf("org-c's version must be pruned: %v", v)
	}

	if code, out := a.reconcile(map[string]any{"owners": []string{}, "allow_empty": true}); code != http.StatusOK || out["removed_keys"] != float64(4) {
		t.Fatalf("allow_empty: %d %v", code, out)
	}
	if _, n := a.reg.Version(); n != 0 {
		t.Fatalf("registry count = %d", n)
	}
}

// TestAdminKeys_ListOwners drives GET /admin/api-keys/owners: every owner's
// version, key count and confirmation in one answer, and what the router
// still waits for.
func TestAdminKeys_ListOwners(t *testing.T) {
	list := func(a *ownerAPI) (int, string) {
		w := a.call((*api.Handlers).ListAPIKeyOwners, http.MethodGet, "/admin/api-keys/owners", "", nil)
		return w.Code, w.Body.String()
	}
	if code, body := list(newOwnerAPI(t, false)); code != http.StatusBadRequest {
		t.Fatalf("single-tenant: %d %s, want 400", code, body)
	}
	a := newOwnerAPI(t, true)
	want := func(when, body string) {
		t.Helper()
		if code, got := list(a); code != http.StatusOK || got != body {
			t.Fatalf("%s: %d %s, want %s", when, code, got, body)
		}
	}
	want("empty", `{"complete":false,"count":0,"owner_list_received":false,"owners":[],"pending_owners":[],"refused_owners":[],"released_owners":[]}`)
	if w := a.put("b1", "org-b", "", "rev_00000007"); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	if w := a.replace("?owner=org-a", "rev_00000003", ownerEntry("a1", "org-a"), ownerEntry("a2", "org-a")); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	if code, out := a.reconcile(map[string]any{"owners": []string{"org-a", "org-b", "org-c"}}); code != http.StatusOK {
		t.Fatal(out)
	}
	owners := `"owners":[{"owner":"org-a","version":"rev_00000003","count":2,"confirmed":true},{"owner":"org-b","version":"rev_00000007","count":1,"confirmed":false}]`
	want("pending", `{"complete":false,"count":2,"owner_list_received":true,`+owners+`,"pending_owners":["org-b","org-c"],"refused_owners":[],"released_owners":[]}`)

	// The answer has an ETag: asked again with it, an unchanged answer is
	// 304 without a body; after a change it is 200 with another ETag.
	conditional := func(etag string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/admin/api-keys/owners", nil)
		if etag != "" {
			c.Request.Header.Set("If-None-Match", etag)
		}
		a.h.ListAPIKeyOwners(c)
		return w
	}
	etag := conditional("").Header().Get("ETag")
	if etag == "" {
		t.Fatal("no ETag on the owner list")
	}
	if w := conditional(etag); w.Code != http.StatusNotModified || w.Body.Len() != 0 || w.Header().Get("ETag") != etag {
		t.Fatalf("unchanged list asked with its ETag: %d, %d bytes", w.Code, w.Body.Len())
	}

	// org-b's set is stale: refused, and still waited for. org-c's is invalid:
	// refused, and no longer waited for.
	if w := a.replace("?owner=org-b", "rev_00000001", ownerEntry("b1", "org-b")); w.Code != http.StatusConflict {
		t.Fatalf("stale replace: %d", w.Code)
	}
	if w := a.replace("?owner=org-c", "rev_00000001", ownerEntry("c1", "org-c"), ownerEntry("c1", "org-c")); w.Code != http.StatusBadRequest {
		t.Fatalf("a duplicate id: %d", w.Code)
	}
	want("org-c refused", `{"complete":false,"count":2,"owner_list_received":true,`+owners+`,"pending_owners":["org-b"],"refused_owners":["org-c"],"released_owners":[]}`)
	if w := conditional(etag); w.Code != http.StatusOK || w.Header().Get("ETag") == etag {
		t.Fatalf("changed list asked with the old ETag: %d, same ETag %v", w.Code, w.Header().Get("ETag") == etag)
	}
	if w := a.replace("?owner=org-b", "rev_00000008"); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	if _, v := a.version(""); v["complete"] != true {
		t.Fatalf("version = %v, want complete", v)
	}
}

// cutBody fails halfway, as a connection that drops does.
type cutBody struct{ io.Reader }

func (b cutBody) Read(p []byte) (int, error) {
	if n, err := b.Reader.Read(p); err == nil {
		return n, nil
	}
	return 0, io.ErrUnexpectedEOF
}

// A replace that can never be applied as sent releases its owner, whatever is
// wrong with it; one that may pass next time does not.
func TestAdminKeys_WhichRefusalsAreNotWaitedFor(t *testing.T) {
	entry := func(field string, v any) map[string]any {
		e := ownerEntry("a1", "org-a")
		e[field] = v
		return e
	}
	body := func(version string, keys ...any) string {
		if keys == nil {
			keys = []any{} // "keys" is required; [] removes every key
		}
		b, _ := json.Marshal(map[string]any{"version": version, "keys": keys})
		return string(b)
	}
	for name, tc := range map[string]struct {
		body     string
		cut      bool
		code     int
		complete bool
		curable  bool // waited for, then released after the wait
	}{
		"invalid hash":            {body: body("rev_00000005", entry("key_hash", "x")), code: 400, complete: true},
		"wrong JSON type":         {body: body("rev_00000005", entry("allowed_models", "m")), code: 400, complete: true},
		"malformed JSON":          {body: `{"version":"rev_00000005","keys":[}`, code: 400, complete: true},
		"no version":              {body: body(""), code: 400, complete: true},
		"too large":               {body: `{"version":"` + strings.Repeat("v", 16<<20) + `"}`, code: 400, complete: true},
		"key of another owner":    {body: body("rev_00000005", map[string]any{"id": "b1", "key_hash": tokenHash("tok-b1"), "owner": "org-a", "name": "n", "enabled": true}), code: 409, curable: true},
		"stale version":           {body: body("rev_00000001"), code: 409, curable: true},
		"connection cut mid-body": {body: body("rev_00000005", entry("name", "n")), cut: true, code: 400},
	} {
		t.Run(name, func(t *testing.T) {
			a := newOwnerAPI(t, true)
			for _, id := range []string{"a0", "b1"} {
				if w := a.put(id, "org-"+id[:1], "", "rev_00000002"); w.Code != http.StatusOK {
					t.Fatal(w.Body)
				}
			}
			if code, out := a.reconcile(map[string]any{"owners": []string{"org-a", "org-b"}}); code != http.StatusOK {
				t.Fatal(out)
			}
			if w := a.replace("?owner=org-b", "rev_00000003", ownerEntry("b1", "org-b")); w.Code != http.StatusOK {
				t.Fatal(w.Body)
			}
			var r io.Reader = strings.NewReader(tc.body)
			if tc.cut {
				r = cutBody{io.LimitReader(r, int64(len(tc.body)/2))}
			}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/admin/api-keys/replace?owner=org-a", r)
			a.h.ReplaceAPIKeys(c)
			if w.Code != tc.code {
				t.Fatalf("%d %.200s, want %d", w.Code, w.Body, tc.code)
			}
			if got := a.reg.Complete(); got != tc.complete {
				t.Fatalf("complete = %v, want %v", got, tc.complete)
			}
			// A refusal another push may cure is waited for, a bounded time.
			released := a.reg.ReleaseOverdue(time.Nanosecond)
			if got := fmt.Sprint(released) == "[org-a]"; got != tc.curable {
				t.Fatalf("released after the wait = %v, want org-a released: %v", released, tc.curable)
			}
			if tc.curable && !a.reg.Complete() {
				t.Fatal("not complete after org-a was released")
			}
		})
	}
}
