// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"hivenet_router/internal/config"
)

// wakeLimitSite runs two routers of one site sharing counters through
// miniredis, with hold at zero on for models m1 to m3 (no agent: every model
// is at zero) and a wake limit of 2 per owner. It returns the routers'
// base and metrics URLs.
func wakeLimitSite(t *testing.T) (bases, metrics []string) {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.Set("hivenet:{site-a}:born", strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10)) //nolint:errcheck
	key := func(token, owner string) map[string]any {
		return map[string]any{"id": "k-" + owner, "key_hash": sha256Hex(token), "owner": owner, "name": "n", "enabled": true}
	}
	keys, _ := json.Marshal(map[string]any{"version": "rev_00000001",
		"keys": []any{key("sk-wake-acme", "acme"), key("sk-wake-globex", "globex")}})
	var placements []string
	for _, m := range []string{"m1", "m2", "m3"} {
		placements = append(placements, fmt.Sprintf(`{"model":%q,"kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"}`, m))
	}
	siblingMap := `{"schema":3,"version":1,"region":"eu",
		"sites":[{"id":"site-a","url":"https://site-a.example.com","country":"FR","eu":true}],
		"placements":[` + strings.Join(placements, ",") + `]}`
	const admin = "e2e-admin-key-wake-limit"
	t.Setenv("HIVENET_ROUTER_ADMIN_API_KEYS", admin)
	adminPost := func(url string, body []byte) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+admin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s: %d", url, resp.StatusCode)
		}
	}
	for i := 0; i < 2; i++ {
		cfg := config.DefaultConfig()
		cfg.HTTPPort = fmt.Sprintf(":%d", freePort(t))
		cfg.GRPCPort = fmt.Sprintf(":%d", freePort(t))
		cfg.MetricsPort = fmt.Sprintf(":%d", freePort(t))
		cfg.P2PPort = fmt.Sprintf("%d", freePort(t))
		cfg.AuthMode = "dynamic"
		cfg.SiteID = "site-a"
		cfg.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
		cfg.RedirectAllowedDomains = ".example.com"
		cfg.SyncStore = "valkey"
		cfg.SyncValkeyAddrs = mr.Addr()
		cfg.SyncInterval = 100 * time.Millisecond
		cfg.RouterID = fmt.Sprintf("r%d", i)
		cfg.WakeLimitPerOwner = 2
		r := startSiteRouterOn(t, cfg)
		adminPost(r.baseURL+"/admin/sibling-map", []byte(siblingMap))
		adminPost(r.baseURL+"/admin/api-keys/replace", keys)
		bases = append(bases, r.baseURL)
		metrics = append(metrics, "http://127.0.0.1"+cfg.MetricsPort+"/metrics")
	}
	for _, m := range metrics {
		waitFor(t, 10*time.Second, "the routers to see each other in the store", func() bool {
			return metricLine(m, "hivenet_sync_peers ") == "hivenet_sync_peers 1" && metricLine(m, "hivenet_sync_up ") == "hivenet_sync_up 1"
		})
	}
	return bases, metrics
}

// postHeld sends a chat request for model and returns a channel with its
// status once it is answered (a held request is answered when the test's
// routers stop).
func postHeld(base, key, model string) chan int {
	done := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions",
			strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, model)))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
		if err != nil {
			done <- 0
			return
		}
		io.Copy(io.Discard, resp.Body) //nolint:errcheck
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	return done
}

func waitDemand(t *testing.T, metricsURL, model string, n int) {
	t.Helper()
	line := fmt.Sprintf(`hivenet_pending_demand{model=%q,pool=""} `, model)
	waitFor(t, 5*time.Second, fmt.Sprintf("%s held on %s", model, metricsURL), func() bool {
		return metricLine(metricsURL, line) == line+strconv.Itoa(n)
	})
}

// TestWakeLimitAcrossRoutersEndToEnd: one owner waking models in turn,
// through either router, is stopped at its limit with 429
// wake_limit_exceeded, while joining a wake in progress stays free and
// another owner still wakes models.
func TestWakeLimitAcrossRoutersEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	bases, metrics := wakeLimitSite(t)

	postHeld(bases[0], "sk-wake-acme", "m1")
	waitDemand(t, metrics[0], "m1", 1)
	postHeld(bases[1], "sk-wake-acme", "m2")
	waitDemand(t, metrics[1], "m2", 1)

	// acme's third wake, on either router: refused at once.
	for i, base := range bases {
		select {
		case code := <-postHeld(base, "sk-wake-acme", "m3"):
			if code != http.StatusTooManyRequests {
				t.Fatalf("acme's third wake on router %d: %d, want 429", i, code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("acme's third wake on router %d was held, want 429 at once", i)
		}
	}
	refused := `hivenet_wake_limit_refused_total{scope="owner"} `
	if got := metricLine(metrics[0], refused); got != refused+"1" {
		t.Errorf("router 0: %q, want %s1", got, refused)
	}

	// Joining m1's wake from the other router is free.
	postHeld(bases[1], "sk-wake-acme", "m1")
	waitDemand(t, metrics[1], "m1", 1)

	// Another owner still wakes m3.
	postHeld(bases[1], "sk-wake-globex", "m3")
	waitDemand(t, metrics[1], "m3", 1)
	started := `hivenet_wakes_started_total{model="m3",pool=""} `
	if got := metricLine(metrics[1], started); got != started+"1" {
		t.Errorf("router 1: %q, want %s1", got, started)
	}
}

// TestWakeEndsWhenThePoolComesUpEndToEnd: the request that started a wake
// leaves before the model is up; when the router sees the model come up
// anyway, the wake ends, so the next wake from zero counts again instead of
// joining the leftover one for free.
func TestWakeEndsWhenThePoolComesUpEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	backend := startStubBackend(t)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) {
		c.SiteID = "site-a"
		c.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
		c.RedirectAllowedDomains = ".example.com"
		c.WakeLimitPerOwner = 2 // no authentication: one owner for everyone
	}})
	siblingMap := fmt.Sprintf(`{"schema":3,"version":1,"region":"eu",
		"sites":[{"id":"site-a","url":"https://site-a.example.com","country":"FR","eu":true}],
		"placements":[{"model":%q,"kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"},
		{"model":"m2","kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"}]}`, stubModel)
	resp, err := http.Post(base+"/admin/sibling-map", "application/json", strings.NewReader(siblingMap))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	metrics := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	started := fmt.Sprintf(`hivenet_wakes_started_total{model=%q,pool=""} `, stubModel)

	// The first wake: its request leaves while the model is at zero.
	ctx, leave := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/chat/completions",
		strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)))
	req.Header.Set("Content-Type", "application/json")
	go func() {
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	waitDemand(t, metrics, stubModel, 1)
	leave()
	waitDemand(t, metrics, stubModel, 0)

	// The model comes up anyway, then goes back to zero.
	a := startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	waitFor(t, 15*time.Second, "the model up", func() bool { return modelHealthy(base) })
	time.Sleep(1500 * time.Millisecond) // the feed sees it within its 1 s recheck
	a.Stop()
	waitFor(t, 5*time.Second, "the model back at zero", func() bool { return !modelHealthy(base) })

	// The next wake from zero counts (the second of two)...
	postHeld(base, "", stubModel)
	waitDemand(t, metrics, stubModel, 1)
	if got := metricLine(metrics, started); got != started+"2" {
		t.Fatalf("%q, want %s2: the second wake must count", got, started)
	}
	// ...so a third model is refused.
	select {
	case code := <-postHeld(base, "", "m2"):
		if code != http.StatusTooManyRequests {
			t.Fatalf("m2: %d, want 429", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("m2 was held, want 429 at once")
	}
}
