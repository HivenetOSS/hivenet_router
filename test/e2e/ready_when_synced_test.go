// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
	"hivenet_router/internal/router"
)

const (
	waitKeys     = "waiting for the API keys"
	waitSiblings = "waiting for the sibling map"
	waitAgents   = "waiting for the agents"
)

// syncedRouter is a multi-tenant router with --ready-when-synced, driven as
// its key-sync service does.
type syncedRouter struct {
	t    *testing.T
	base string
	r    *router.Router
	stop func()
}

func startSyncedRouter(t *testing.T, mutate ...func(*config.Config)) *syncedRouter {
	t.Helper()
	cfg := routerConfig(t, routerOpts{AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.AuthMode, c.ReadyWhenSynced = "dynamic", true
		for _, m := range mutate {
			m(c)
		}
	}})
	base, rt, stop := launchRouter(t, cfg)
	return &syncedRouter{t: t, base: base, r: rt, stop: stop}
}

// ready returns what /ready answers: "" when ready, else the reason.
func (r *syncedRouter) ready() string {
	r.t.Helper()
	resp, err := http.Get(r.base + "/ready")
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck
	var out struct{ Status, Reason string }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		r.t.Fatal(err)
	}
	if ok := resp.StatusCode == http.StatusOK; ok != (out.Status == "ready") || ok != (out.Reason == "") {
		r.t.Fatalf("/ready = %d %+v", resp.StatusCode, out)
	}
	return out.Reason
}

func (r *syncedRouter) wantUnready(reason string) {
	r.t.Helper()
	if got := r.ready(); got != reason {
		r.t.Fatalf("/ready waits for %q, want %q", got, reason)
	}
}

// wantReady allows for the first exchange with the shared store.
func (r *syncedRouter) wantReady() {
	r.t.Helper()
	waitFor(r.t, 5*time.Second, "/ready", func() bool { return r.ready() == "" })
}

func (r *syncedRouter) post(path, key, body string) (int, string) {
	r.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.base+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (r *syncedRouter) push(path, body string) {
	r.t.Helper()
	if code, b := r.post(path, isoAdminKey, body); code != http.StatusOK {
		r.t.Fatalf("POST %s: %d %s", path, code, b)
	}
}

// replace pushes owner's only key, sk-<owner>.
func (r *syncedRouter) replace(owner string) {
	r.t.Helper()
	h := sha256.Sum256([]byte("sk-" + owner))
	b, _ := json.Marshal(map[string]any{"version": "rev_00000001", "keys": []any{map[string]any{
		"id": "k-" + owner, "key_hash": hex.EncodeToString(h[:]), "owner": owner, "name": "n", "enabled": true,
		"allowed_models": []string{stubModel},
	}}})
	r.push("/admin/api-keys/replace?owner="+owner, string(b))
}

// TestReadyWhenSynced runs a router with --ready-when-synced through its
// first sync, an interrupted one and restarts, and checks what /ready says.
func TestReadyWhenSynced(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	store := filepath.Join(t.TempDir(), "keystore")
	base := []func(*config.Config){multiTenantOn(t), func(c *config.Config) {
		c.KeyStoreBackend, c.KeyStorePath, c.KeyStoreMaxAge = "badger", store, 15*time.Minute
		c.KeyStoreSecret = strings.Repeat("k", 40)
	}}

	r := startSyncedRouter(t, base...)
	r.wantUnready(waitKeys)
	r.replace("org-a")
	r.wantUnready(waitKeys)
	r.stop() // stopped halfway: org-b never arrived

	r = startSyncedRouter(t, base...)
	r.wantUnready(waitKeys)
	r.replace("org-a")
	r.push("/admin/api-keys/owners", `{"owners":["org-a","org-b"]}`)
	r.wantUnready(waitKeys)
	r.replace("org-b")
	r.wantReady()
	r.stop()

	r = startSyncedRouter(t, base...)
	r.wantReady() // from the key store, without a push
	r.stop()

	r = startSyncedRouter(t, append(base, func(c *config.Config) {
		c.SiteID, c.RedirectAllowedDomains = "site-a", ".example.com"
		c.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
	})...)
	r.wantUnready(waitSiblings)
	r.push("/admin/sibling-map", `{"schema":3,"version":1,"region":"eu","sites":[{"id":"site-a","url":"https://a.example.com","country":"FR","eu":true}],"placements":[]}`)
	r.wantReady()
}

// TestReadyWhenSynced_WaitsForTheAgents: a router that joins a site is not
// ready before the agents the other routers serve are connected to it, so its
// first request finds the model. An agent that never reaches it delays it for
// ReadyAgentWait only.
func TestReadyWhenSynced_WaitsForTheAgents(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	multiTenant := multiTenantOn(t)
	start := func(id string, grpcPort int, wait time.Duration) *syncedRouter {
		t.Helper()
		r := startSyncedRouter(t, multiTenant, func(c *config.Config) {
			c.RouterID, c.GRPCPort, c.ReadyAgentWait = id, fmt.Sprintf(":%d", grpcPort), wait
		})
		r.replace("org-a")
		r.push("/admin/api-keys/owners", `{"owners":["org-a"]}`)
		return r
	}
	serves := func(r *syncedRouter) bool {
		code, _ := r.post("/v1/chat/completions", "sk-org-a", `{"model":"`+stubModel+`","messages":[{"role":"user","content":"hi"}]}`)
		return code == http.StatusOK
	}
	port0, port1 := freePort(t), freePort(t)
	r0 := start("r0", port0, time.Minute)
	r0.wantReady() // no other router: no agent to wait for

	// The agent dials r1 from now on, long before r1 runs.
	startMultiHomeAgent(t, nil, startStubBackend(t).URL, 10, fmt.Sprintf("127.0.0.1:%d", port0), fmt.Sprintf("127.0.0.1:%d", port1))
	waitFor(t, 20*time.Second, "the agent on r0", func() bool { return serves(r0) })

	r1 := start("r1", port1, time.Minute)
	waitFor(t, 40*time.Second, "r1 ready", func() bool {
		reason := r1.ready()
		if reason != "" && reason != waitAgents {
			t.Fatalf("r1 waits for %q", reason)
		}
		return reason == ""
	})
	if !serves(r1) {
		t.Fatal("r1 is ready but cannot serve the model r0 serves")
	}

	// A later agent that r1 never gets does not take it out of service.
	startMultiHomeAgent(t, nil, startStubBackend(t).URL, 10, fmt.Sprintf("127.0.0.1:%d", port0))
	waitFor(t, 20*time.Second, "the second agent on r0", func() bool { return len(r0.r.GetRoutingTable()) == 2 })
	time.Sleep(500 * time.Millisecond) // r1 has read r0's new list
	r1.wantUnready("")

	// r2 is unknown to the agent.
	r2 := start("r2", freePort(t), 4*time.Second)
	waitFor(t, 3*time.Second, "r2 waiting for the agent", func() bool { return r2.ready() == waitAgents })
	waitFor(t, 10*time.Second, "r2 ready without the agent", func() bool { return r2.ready() == "" })
}

// TestReadyWhenSynced_StoreDown: without the shared store the router cannot
// know the other routers' agents; it waits ReadyAgentWait, then serves.
func TestReadyWhenSynced_StoreDown(t *testing.T) {
	var metricsPort string
	r := startSyncedRouter(t, multiTenantOn(t), func(c *config.Config) {
		c.SyncValkeyAddrs = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		c.ReadyAgentWait = 4 * time.Second
		metricsPort = c.MetricsPort
	})
	complete := func() string { // exported with the memory key store too
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1"+metricsPort+"/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+mtMetricsToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		b, _ := io.ReadAll(resp.Body)
		_, v, _ := strings.Cut(string(b), "\nhivenet_keystore_complete ")
		v, _, _ = strings.Cut(v, "\n")
		return v
	}
	if got := complete(); got != "0" {
		t.Fatalf("hivenet_keystore_complete = %q before the keys", got)
	}
	r.replace("org-a")
	r.push("/admin/api-keys/owners", `{"owners":["org-a"]}`)
	if got := complete(); got != "1" {
		t.Fatalf("hivenet_keystore_complete = %q with the keys", got)
	}
	r.wantUnready(waitAgents)
	waitFor(t, 10*time.Second, "ready without the store", func() bool { return r.ready() == "" })
}

// TestReadyWhenSynced_NeedsDynamicKeys: with static keys nothing is pushed,
// so the router would never be ready.
func TestReadyWhenSynced_NeedsDynamicKeys(t *testing.T) {
	cfg := routerConfig(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey, Mutate: func(c *config.Config) { c.ReadyWhenSynced = true }})
	r, err := router.New(cfg)
	if err == nil {
		r.Close() //nolint:errcheck
		t.Fatal("router.New accepted --ready-when-synced with static keys")
	}
	if !strings.Contains(err.Error(), "--ready-when-synced") {
		t.Fatalf("error %q does not name the flag", err)
	}
}
