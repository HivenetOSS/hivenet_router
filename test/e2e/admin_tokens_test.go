// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

func tokenLine(name, token, scopes string) string {
	h := sha256.Sum256([]byte(token))
	return fmt.Sprintf("  - name: %s\n    sha256: %s\n    scopes: [%s]\n", name, hex.EncodeToString(h[:]), scopes)
}

// auditLineOf returns the audit record of the request with id.
func auditLineOf(t *testing.T, id string) map[string]any {
	t.Helper()
	var found map[string]any
	waitFor(t, 5e9, "the audit line of "+id, func() bool {
		flushLogQueues()
		f, err := os.Open(auditLogPath())
		if err != nil {
			return false
		}
		defer f.Close() //nolint:errcheck
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var m map[string]any
			if json.Unmarshal(sc.Bytes(), &m) == nil && m["request_id"] == id {
				found = m
				return true
			}
		}
		return false
	})
	return found
}

func adminGet(t *testing.T, base, path, token string, header map[string]string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, base+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close() //nolint:errcheck
	return resp.StatusCode, resp.Header.Get("X-Request-ID")
}

// TestAdminTokens_E2E: a router with an admin tokens file. The keysync token
// reaches the API keys and is refused on the routing table; the watcher's
// read token reaches the routing table and is refused on the API keys; the
// audit names the token used, never the token itself. A token added to the
// file works after a reload, without a restart.
func TestAdminTokens_E2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	body := "tokens:\n" + tokenLine("keysync", "tok-keysync", "keys") + tokenLine("watcher", "tok-watcher", "read")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) {
		c.AuthMode = "dynamic"
		c.AdminTokensFile = path
		c.AdminTokensReload = 200 * time.Millisecond
	}})
	base, _, _ := launchRouter(t, cfg)

	for _, c := range []struct {
		path, token string
		want        int
	}{
		{"/admin/api-keys/version", "tok-keysync", http.StatusOK},
		{"/admin/routing-table", "tok-keysync", http.StatusForbidden},
		{"/admin/routing-table", "tok-watcher", http.StatusOK},
		{"/admin/api-keys", "tok-watcher", http.StatusForbidden},
		{"/admin/api-keys", "tok-unknown", http.StatusUnauthorized},
	} {
		if code, _ := adminGet(t, base, c.path, c.token, nil); code != c.want {
			t.Errorf("%s with %s: %d, want %d", c.path, c.token, code, c.want)
		}
	}
	_, id := adminGet(t, base, "/admin/api-keys/version", "tok-keysync", nil)
	line := auditLineOf(t, id)
	if line["key_id"] != "admin-keysync" {
		t.Errorf("audit key_id %v, want admin-keysync", line["key_id"])
	}
	raw, _ := json.Marshal(line)
	if strings.Contains(string(raw), "tok-keysync") {
		t.Errorf("the token is in the audit line: %s", raw)
	}

	// Rotation: a second keysync token, then the old one removed.
	body = "tokens:\n" + tokenLine("keysync-2", "tok-keysync-2", "keys") + tokenLine("watcher", "tok-watcher", "read")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	// No reload call: the router re-reads the file on its own.
	waitFor(t, 5*time.Second, "the new token accepted", func() bool {
		code, _ := adminGet(t, base, "/admin/api-keys/version", "tok-keysync-2", nil)
		return code == http.StatusOK
	})
	if code, _ := adminGet(t, base, "/admin/api-keys/version", "tok-keysync", nil); code != http.StatusUnauthorized {
		t.Errorf("removed token after the reload: %d, want 401", code)
	}
}

// TestTrustedProxies_AuditSourceIP: without --trusted-proxies a client's own
// X-Forwarded-For is ignored and the audit records the connection's address;
// with the proxy listed, the address the proxy reports is recorded.
func TestTrustedProxies_AuditSourceIP(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	for _, c := range []struct {
		name    string
		trusted []string
		want    string
	}{
		{"no trusted proxy", nil, "127.0.0.1"},
		{"the proxy is trusted", []string{"127.0.0.1"}, "203.0.113.7"},
		{"another proxy is trusted", []string{"10.0.0.0/8"}, "127.0.0.1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := routerConfig(t, routerOpts{Mutate: func(cf *config.Config) { cf.TrustedProxies = c.trusted }})
			base, _, _ := launchRouter(t, cfg)
			_, id := adminGet(t, base, "/admin/health", "", map[string]string{"X-Forwarded-For": "203.0.113.7"})
			if got := auditLineOf(t, id)["source_ip"]; got != c.want {
				t.Errorf("audit source_ip %v, want %s", got, c.want)
			}
		})
	}
	// With a separate admin listener, a probe of /admin on the API port is
	// answered 404 by another engine, and audited: the same rule applies.
	for _, c := range []struct {
		name    string
		trusted []string
		want    string
	}{
		{"refused probe with an admin listener, no trusted proxy", nil, "127.0.0.1"},
		{"refused probe with an admin listener, the proxy trusted", []string{"127.0.0.1"}, "6.6.6.6"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := routerConfig(t, routerOpts{Mutate: func(cf *config.Config) {
				cf.AdminAddr = fmt.Sprintf("127.0.0.1:%d", freePort(t))
				cf.TrustedProxies = c.trusted
			}})
			base, _, _ := launchRouter(t, cfg)
			code, id := adminGet(t, base, "/admin/api-keys", "", map[string]string{"X-Forwarded-For": "6.6.6.6"})
			if code != http.StatusNotFound {
				t.Fatalf("/admin on the API port: %d, want 404", code)
			}
			if got := auditLineOf(t, id)["source_ip"]; got != c.want {
				t.Errorf("audit source_ip of the refused probe %v, want %s", got, c.want)
			}
		})
	}
}

// TestAdminTokens_OpenFeedEndsWhenItsTokenIsRemoved: on a real router, a
// registration feed opened with a token ends once the token leaves the admin
// tokens file, and a feed opened with a token that stays goes on. It also
// checks what the router shows of its file (metrics) and what the audit line
// of an admin call says (who, and what).
func TestAdminTokens_OpenFeedEndsWhenItsTokenIsRemoved(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("tokens:\n" + tokenLine("watcher", "tok-watcher", "read") + tokenLine("watcher-2", "tok-watcher-2", "read") + tokenLine("keysync", "tok-keysync", "keys"))
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) {
		c.AuthMode = "dynamic"
		c.AdminTokensFile = path
		c.AdminTokensReload = 200 * time.Millisecond
		c.AdminStreamRecheck = 200 * time.Millisecond
	}})
	base, _, _ := launchRouter(t, cfg)
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"

	open := func(token string) <-chan struct{} {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, base+"/admin/registration-stream", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("registration feed with %s: %v %v", token, resp, err)
		}
		ended := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close() //nolint:errcheck
			close(ended)
		}()
		return ended
	}
	removed, kept := open("tok-watcher"), open("tok-watcher-2")

	// What the router shows of its file.
	if got := metricLine(metricsURL, `hivenet_credential_file_entries{file="admin_tokens"} `); !strings.HasSuffix(got, " 3") {
		t.Errorf("token count metric: %q, want 3", got)
	}
	before := metricLine(metricsURL, `hivenet_credential_file_info{digest="`)
	if !strings.Contains(before, `file="admin_tokens"`) {
		t.Fatalf("no digest of the admin tokens file in the metrics: %q", before)
	}

	// The audit line of an admin call: who (the token's name) and what.
	_, id := adminGet(t, base, "/admin/api-keys/version", "tok-keysync", nil)
	if line := auditLineOf(t, id); line["key_id"] != "admin-keysync" || line["method"] != "GET" || line["route"] != "/admin/api-keys/version" {
		t.Errorf("audit line: key_id %v, method %v, route %v; want admin-keysync, GET, /admin/api-keys/version", line["key_id"], line["method"], line["route"])
	}

	write("tokens:\n" + tokenLine("watcher-2", "tok-watcher-2", "read") + tokenLine("keysync", "tok-keysync", "keys"))
	select {
	case <-removed:
	case <-time.After(10 * time.Second):
		t.Fatal("the feed of the removed token is still open")
	}
	select {
	case <-kept:
		t.Fatal("the feed of a token that is still in the file ended")
	case <-time.After(time.Second):
	}
	if after := metricLine(metricsURL, `hivenet_credential_file_info{digest="`); after == before {
		t.Errorf("the digest did not change with the file: %q", after)
	}
	if got := metricLine(metricsURL, `hivenet_credential_file_entries{file="admin_tokens"} `); !strings.HasSuffix(got, " 2") {
		t.Errorf("token count metric after the change: %q, want 2", got)
	}

	// A file that is refused: counted, and the tokens in use stay.
	write("tokens: []\n")
	waitFor(t, 5*time.Second, "the refused read counted", func() bool {
		got := metricLine(metricsURL, `hivenet_credential_file_read_failures_total{file="admin_tokens"} `)
		return got != "" && !strings.HasSuffix(got, " 0")
	})
	if code, _ := adminGet(t, base, "/admin/routing-table", "tok-watcher-2", nil); code != http.StatusOK {
		t.Errorf("a token in use after a refused file: %d, want 200", code)
	}
}

// TestMetricsToken_ChangedWithoutAGap: the /metrics token is changed on a
// running router with no scrape refused: the file lists the old and the new
// token, then only the new one. A file emptied by mistake changes nothing.
func TestMetricsToken_ChangedWithoutAGap(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	path := filepath.Join(t.TempDir(), "metrics-token")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("old-metrics-token\n")
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) {
		c.MetricsBearerToken = "old-metrics-token"
		c.MetricsBearerTokenFile = path
		c.AdminTokensReload = 200 * time.Millisecond
	}})
	launchRouter(t, cfg)
	scrape := func(token string) int {
		req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1"+cfg.MetricsPort+"/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		resp.Body.Close() //nolint:errcheck
		return resp.StatusCode
	}
	if scrape("old-metrics-token") != http.StatusOK || scrape("new-metrics-token") != http.StatusUnauthorized {
		t.Fatal("at the start only the old token must be accepted")
	}
	write("old-metrics-token\nnew-metrics-token\n")
	waitFor(t, 5*time.Second, "the new token accepted", func() bool { return scrape("new-metrics-token") == http.StatusOK })
	if code := scrape("old-metrics-token"); code != http.StatusOK {
		t.Fatalf("the old token during the change: %d, want 200 (no scrape refused)", code)
	}
	write("new-metrics-token\n")
	waitFor(t, 5*time.Second, "the old token refused", func() bool { return scrape("old-metrics-token") == http.StatusUnauthorized })
	write("")
	time.Sleep(time.Second)
	if scrape("new-metrics-token") != http.StatusOK || scrape("") != http.StatusUnauthorized {
		t.Fatal("an emptied token file must change nothing: the token in use stays, and /metrics stays closed")
	}
}
