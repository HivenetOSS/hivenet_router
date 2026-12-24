// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/api"
)

// replaceOwners posts a batch and returns the status, the per-owner results
// by owner, and the decoded body.
func (a *ownerAPI) replaceOwners(items ...map[string]any) (int, map[string]map[string]any, map[string]any) {
	a.t.Helper()
	w := a.call((*api.Handlers).ReplaceAPIKeyOwners, http.MethodPost, "/admin/api-keys/replace-owners", "", map[string]any{"owners": items})
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	byOwner := map[string]map[string]any{}
	if rs, ok := out["results"].([]any); ok {
		for _, r := range rs {
			m := r.(map[string]any)
			byOwner[m["owner"].(string)] = m
		}
	}
	return w.Code, byOwner, out
}

func ownerItem(owner, version string, keys ...any) map[string]any {
	if keys == nil {
		keys = []any{}
	}
	return map[string]any{"owner": owner, "version": version, "keys": keys}
}

func (a *ownerAPI) authOK(id string) bool {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer tok-"+id)
	_, err := a.reg.Authenticate(req)
	return err == nil
}

// TestAdminKeys_ReplaceOwners: one call replaces many owners, each treated as
// its own replace would be. One owner's refusal does not touch the others,
// and the readiness bookkeeping is the same as for single replaces: invalid
// content is not waited for, a stale version is, for a bounded time.
func TestAdminKeys_ReplaceOwners(t *testing.T) {
	if code, _, out := newOwnerAPI(t, false).replaceOwners(ownerItem("org-a", "rev_00000001")); code != http.StatusBadRequest {
		t.Fatalf("single-tenant: %d %v, want 400", code, out)
	}
	a := newOwnerAPI(t, true)
	// org-f is already at a higher version: its replace in the batch is stale.
	if w := a.replace("?owner=org-f", "rev_00000009", ownerEntry("f1", "org-f")); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	if code, out := a.reconcile(map[string]any{"owners": []string{"org-a", "org-b", "org-c", "org-d", "org-e", "org-f"}, "force": true}); code != http.StatusOK {
		t.Fatal(out)
	}

	code, res, out := a.replaceOwners(
		ownerItem("org-a", "rev_00000003", ownerEntry("a1", "org-a"), ownerEntry("a2", "org-a")),
		ownerItem("org-b", "rev_00000001", ownerEntry("b1", "org-b")),
		ownerItem("org-c", "rev_00000001", ownerEntry("c1", "org-c"), ownerEntry("c1", "org-c")), // one ID twice
		ownerItem("org-d", "rev_00000001", ownerEntry("a1", "org-d")),                            // a key org-a holds
		map[string]any{"owner": "org-e", "version": "rev_00000001"},                              // no keys field
		ownerItem("org-f", "rev_00000002", ownerEntry("f2", "org-f")),                            // stale
	)
	if code != http.StatusOK || out["applied_owners"] != float64(2) || out["refused_owners"] != float64(4) {
		t.Fatalf("%d %v", code, out)
	}
	for owner, want := range map[string]float64{"org-a": 200, "org-b": 200, "org-c": 400, "org-d": 409, "org-e": 400, "org-f": 409} {
		if got := res[owner]["status"]; got != want {
			t.Errorf("%s: status %v (%v), want %v", owner, got, res[owner]["error"], want)
		}
	}
	if res["org-a"]["count"] != float64(2) || res["org-f"]["current_version"] != "rev_00000009" {
		t.Errorf("results: %v / %v", res["org-a"], res["org-f"])
	}
	for id, want := range map[string]bool{"a1": true, "a2": true, "b1": true, "c1": false, "f1": true, "f2": false} {
		if got := a.authOK(id); got != want {
			t.Errorf("key %s authenticates = %v, want %v", id, got, want)
		}
	}

	// Readiness: invalid content (org-c, org-e) is not waited for; the owner
	// whose replace another push may cure (org-d) is, until the wait has
	// passed; org-f, replaced since startup, holds its keys already.
	rep := a.reg.OwnerReport()
	if fmt.Sprint(rep.Pending) != "[org-d]" || fmt.Sprint(rep.Refused) != "[org-c org-e]" || rep.Complete {
		t.Fatalf("pending %v refused %v complete %v", rep.Pending, rep.Refused, rep.Complete)
	}
	if got := a.reg.ReleaseOverdue(time.Nanosecond); fmt.Sprint(got) != "[org-d]" || !a.reg.Complete() {
		t.Fatalf("released %v, complete %v", got, a.reg.Complete())
	}

	// A key that one owner gives up and a later owner of the same call takes.
	code, res, _ = a.replaceOwners(
		ownerItem("org-a", "rev_00000004", ownerEntry("a1", "org-a")),
		ownerItem("org-b", "rev_00000002", ownerEntry("b1", "org-b"), ownerEntry("a2", "org-b")),
	)
	if code != http.StatusOK || res["org-a"]["status"] != float64(200) || res["org-b"]["status"] != float64(200) {
		t.Fatalf("a key moved between two owners of one call: %d %v", code, res)
	}
	for _, k := range a.reg.ListKeys() {
		if k.ID == "a2" && k.Owner != "org-b" {
			t.Errorf("a2 belongs to %q, want org-b", k.Owner)
		}
	}
	// The other way round the taker comes first: refused for now (409).
	_, res, _ = a.replaceOwners(
		ownerItem("org-a", "rev_00000005", ownerEntry("a1", "org-a"), ownerEntry("b1", "org-a")),
		ownerItem("org-b", "rev_00000003", ownerEntry("a2", "org-b")),
	)
	if res["org-a"]["status"] != float64(409) || res["org-b"]["status"] != float64(200) {
		t.Fatalf("taker first: %v", res)
	}
}

// An entry that is wrong on its own is refused alone: one owner with a bad
// name, or named twice, does not stop the others' keys. Only a body with no
// owners at all is refused as a whole.
func TestAdminKeys_ReplaceOwnersOneBadEntryDoesNotStopTheOthers(t *testing.T) {
	a := newOwnerAPI(t, true)
	if code, _, out := a.replaceOwners(); code != http.StatusBadRequest {
		t.Fatalf("no owners: %d %v, want 400", code, out)
	}
	code, res, out := a.replaceOwners(
		ownerItem("org-a", "rev_00000001", ownerEntry("a1", "org-a")),
		ownerItem("org\nx", "rev_00000001"),
		ownerItem("", "rev_00000001"),
		ownerItem("org-twice", "rev_00000001", ownerEntry("t1", "org-twice")),
		ownerItem("org-twice", "rev_00000002"),
		ownerItem("org-b", "rev_00000001", ownerEntry("b1", "org-b")),
	)
	if code != http.StatusOK || out["applied_owners"] != float64(2) || out["refused_owners"] != float64(4) {
		t.Fatalf("%d %v", code, out)
	}
	for owner, want := range map[string]float64{"org-a": 200, "org-b": 200, "org\nx": 400, "": 400, "org-twice": 400} {
		if got := res[owner]["status"]; got != want {
			t.Errorf("%q: status %v, want %v", owner, got, want)
		}
	}
	if !a.authOK("a1") || !a.authOK("b1") || a.authOK("t1") {
		t.Fatalf("a1 %v, b1 %v (want applied), t1 %v (want not applied)", a.authOK("a1"), a.authOK("b1"), a.authOK("t1"))
	}
}
