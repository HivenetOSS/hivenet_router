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
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// slowBackend answers every non-streaming chat after delay.
func slowBackend(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"x","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, stubModel)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// TestForwardSlots_NoisyNeighbour: the router's global forward limit is 2.
// One owner's dedicated replica is slow and the owner sends 6 requests at
// once; another owner's request, on its own dedicated replica, arrives while
// they run. No shared replica: the shares are the reservations' own. Each pool may always
// forward its own share (8 per healthy replica here, the router's default),
// so the second owner is served at once instead of waiting behind the first
// owner's backlog, and the first owner's 6 requests run together instead of
// 2 at a time.
func TestForwardSlots_NoisyNeighbour(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const delay = 2 * time.Second
	slow := slowBackend(t, delay)
	fast := startStubBackend(t)
	cfg := routerConfig(t, routerOpts{AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.AuthMode = "dynamic"
		c.MaxConcurrentForwards = 2
	}})
	base, _, _ := launchRouter(t, cfg)
	r := &syncedRouter{t: t, base: base}
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	key := func(owner, reservation string) map[string]any {
		h := sha256.Sum256([]byte("tok-" + owner))
		k := map[string]any{"id": "k-" + owner, "key_hash": hex.EncodeToString(h[:]), "owner": owner, "name": "n", "enabled": true}
		if reservation != "" {
			k["reservation"] = reservation
		}
		return k
	}
	keys, _ := json.Marshal(map[string]any{"version": "rev_00000001", "keys": []any{key("acme", "acme"), key("beta", "beta")}})
	r.push("/admin/api-keys/replace", string(keys))

	startAgentWith(t, cfg, slow.URL, filepath.Join(t.TempDir(), "acme.key"), func(c *config.AgentConfig) { c.ReservedFor = "acme" })
	startAgentWith(t, cfg, fast.URL, filepath.Join(t.TempDir(), "beta.key"), func(c *config.AgentConfig) { c.ReservedFor = "beta" })
	for _, pool := range []string{"acme", "beta"} {
		line := fmt.Sprintf(`hivenet_pool_healthy_agents{model=%q,pool=%q} `, stubModel, pool)
		waitFor(t, 15*time.Second, "agent of pool "+pool, func() bool { return metricLine(metricsURL, line) == line+"1" })
	}

	chat := func(owner string) (int, time.Duration) {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-"+owner)
		req.Header.Set("Content-Type", "application/json")
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, time.Since(start)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close() //nolint:errcheck
		return resp.StatusCode, time.Since(start)
	}

	var wg sync.WaitGroup
	acme := make([]time.Duration, 6)
	codes := make([]int, 6)
	for i := range acme {
		wg.Add(1)
		go func() { defer wg.Done(); codes[i], acme[i] = chat("acme") }()
	}
	time.Sleep(300 * time.Millisecond) // acme's requests are in flight
	code, took := chat("beta")
	if code != http.StatusOK || took > delay/2 {
		t.Fatalf("beta: %d after %v, want 200 at once (acme's backlog must not hold its slots)", code, took)
	}
	wg.Wait()
	for i := range acme {
		if codes[i] != http.StatusOK || acme[i] > delay+delay/2 {
			t.Fatalf("acme request %d: %d after %v, want 200 after about %v (all 6 within its share, together)", i, codes[i], acme[i], delay)
		}
	}
}
