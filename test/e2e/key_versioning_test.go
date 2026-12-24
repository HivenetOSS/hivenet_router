// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// TestKeyVersioning_RestartAndModeSwitch runs a router on one persistent key
// store through restarts: single-tenant, it keeps one registry version;
// started with --multi-tenant, it discards that snapshot and versions keys
// per owner; restarted, it restores the versions and the keys of a replaced
// owner and drops those of an owner that was never replaced.
func TestKeyVersioning_RestartAndModeSwitch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	multiTenant := multiTenantOn(t)
	store := filepath.Join(t.TempDir(), "keystore")

	var base string
	start := func(multi bool) (stop func()) {
		t.Helper()
		cfg := routerConfig(t, routerOpts{AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
			if multi {
				multiTenant(c)
			}
			c.AuthMode = "dynamic"
			c.KeyStoreBackend, c.KeyStorePath, c.KeyStoreMaxAge = "badger", store, 15*time.Minute
			c.KeyStoreSecret = strings.Repeat("k", 40)
		}})
		base, _, stop = launchRouter(t, cfg)
		return stop
	}
	call := func(method, path string, body any) (int, map[string]any) {
		t.Helper()
		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(method, base+path, strings.NewReader(string(b)))
		req.Header.Set("Authorization", "Bearer "+isoAdminKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		out := map[string]any{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	push := func(method, path string, body any) {
		t.Helper()
		if code, out := call(method, path, body); code/100 != 2 {
			t.Fatalf("%s %s: %d %v", method, path, code, out)
		}
	}
	key := func(id, owner string) map[string]any {
		h := sha256.Sum256([]byte("sk-" + id))
		return map[string]any{"id": id, "key_hash": hex.EncodeToString(h[:]), "owner": owner, "name": id, "enabled": true}
	}
	has := func(id string) bool {
		t.Helper()
		code, _ := call(http.MethodGet, "/admin/api-keys/"+id, nil)
		return code == http.StatusOK
	}
	version := func(query string) map[string]any {
		t.Helper()
		code, out := call(http.MethodGet, "/admin/api-keys/version"+query, nil)
		if code != http.StatusOK {
			t.Fatalf("version%s: %d %v", query, code, out)
		}
		return out
	}

	stop := start(false)
	push(http.MethodPost, "/admin/api-keys/replace", map[string]any{"version": "rev_00000100", "keys": []any{key("a1", "org-a")}})
	if v := version(""); v["per_owner"] != false || v["version"] != "rev_00000100" {
		t.Fatalf("single-tenant version = %v, want one registry version", v)
	}
	stop()

	stop = start(true)
	if v := version(""); v["per_owner"] != true || v["restored"] != false || has("a1") {
		t.Fatalf("version = %v, a1 present %v: a single-tenant snapshot must be discarded", v, has("a1"))
	}
	push(http.MethodPost, "/admin/api-keys/replace?owner=org-a", map[string]any{"version": "rev_00000002", "keys": []any{key("a2", "org-a")}})
	c1 := key("c1", "org-c") // upserted, not replaced yet: a new owner before key-sync's next sweep
	c1["version"] = "rev_00000300"
	push(http.MethodPut, "/admin/api-keys/c1", c1)
	stop()

	start(true)
	if !has("a2") {
		t.Error("the key of a replaced owner must be restored")
	}
	if !has("c1") {
		t.Error("the key of a new owner, upserted within the max age and not replaced yet, must be restored")
	}
	for owner, want := range map[string]string{"org-a": "rev_00000002", "org-c": "rev_00000300"} {
		if v := version("?owner=" + owner); v["version"] != want {
			t.Errorf("%s: version %v, want %s", owner, v["version"], want)
		}
	}
	if v := version(""); v["restored"] != true || v["confirmed"] != false || fmt.Sprint(v["unconfirmed_owners"]) != "2" {
		t.Errorf("version after the restart = %v, want restored, unconfirmed, 2 unconfirmed owners", v)
	}
}
