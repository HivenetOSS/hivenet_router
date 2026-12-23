// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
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

// certifiedModelPolicy is a serverless per-model document whose certified
// block derives, per key, a request rate of 2 × ceil(0.5) = 2 requests per
// minute (one minute of burst).
var certifiedModelPolicy = fmt.Sprintf(`models: [%s]
mode: serverless
routing_policy:
  strategy: least-loaded
max_input_tokens: 4096
admit_budget_tokens: 100000
certified:
  max_model_len: 8192
  itpm_ceiling: 1000000
  otpm_ceiling: 1000000
  sellable_rpm: 0.5
`, stubModel)

// TestServerlessDerivedKeyLimitsEndToEnd runs a router whose model policy
// carries certified limits: two keys with no limits of their own are each
// bounded by the request rate the policy derives (and one key's refusals do
// not touch the other's bucket), the refusal is counted under reason
// b4_rpm, and a policy pushed through the admin API that would break a
// key's own input bucket is refused, checked against the keys in force even
// when auth.yaml on disk was changed but not reloaded.
func TestServerlessDerivedKeyLimitsEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const admin = "e2e-admin-key-serverless"
	policyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(policyDir, "stub.yaml"), []byte(certifiedModelPolicy), 0o600); err != nil {
		t.Fatal(err)
	}
	authYAML := writeAuthYAML(
		testKey{Token: "sk-serverless-a", Owner: "acme", Name: "a"},
		testKey{Token: "sk-serverless-b", Owner: "globex", Name: "b"},
	)
	// A third key with its own input bucket of 5000 tokens per minute.
	authYAML = strings.Replace(authYAML, "admin:\n", fmt.Sprintf(
		"    - key_hash: %q\n      metadata:\n        name: own\n        owner: initech\n      quota:\n        input_tokens_per_minute: 5000\nadmin:\n",
		sha256Hex("sk-serverless-own")), 1)
	baseURL, cfg := startRouterWith(t, routerOpts{AuthYAML: authYAML, AdminKey: admin, Mutate: func(c *config.Config) {
		c.PolicyModelDir = policyDir
	}})
	backend := startStubBackend(t)
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	waitFor(t, 15*time.Second, "agent healthy", func() bool { return modelHealthyAs(baseURL, "sk-serverless-a", stubModel) })

	for i := 0; i < 2; i++ {
		if code, body, _ := chatAs(baseURL, "sk-serverless-a", "ping", false); code != http.StatusOK {
			t.Fatalf("key a request %d: %d %s", i, code, body)
		}
	}
	code, body, _ := chatAs(baseURL, "sk-serverless-a", "ping", false)
	if code != http.StatusTooManyRequests || !strings.Contains(body, "request rate for this model") {
		t.Fatalf("key a third request: %d %s, want 429 from the derived request rate", code, body)
	}
	// Another key's bucket is its own.
	if code, body, _ := chatAs(baseURL, "sk-serverless-b", "ping", false); code != http.StatusOK {
		t.Fatalf("key b: %d %s, want 200", code, body)
	}
	metrics := getMetrics(t, "http://127.0.0.1"+cfg.MetricsPort+"/metrics")
	if !strings.Contains(metrics, `hivenet_admission_rejections_total{model="`+stubModel+`",reason="b4_rpm"} 1`) {
		t.Errorf("want one b4_rpm rejection in the metrics")
	}

	// A model document whose max_input_tokens (8192) exceeds the third key's
	// own input bucket (5000) is refused with 400, as a reload would be.
	doc := strings.Replace(certifiedModelPolicy, "max_input_tokens: 4096", "max_input_tokens: 8192", 1)
	req, _ := http.NewRequest(http.MethodPut, baseURL+"/admin/policy/models/stub", strings.NewReader(doc))
	req.Header.Set("Authorization", "Bearer "+admin)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(out), "input_tokens_per_minute") {
		t.Fatalf("PUT a policy breaking a key's own bucket: %d %s, want 400", resp.StatusCode, out)
	}
	// The same through the global policy; a compliant one is applied.
	for _, c := range []struct {
		maxInput int
		want     int
	}{{8192, http.StatusBadRequest}, {4096, http.StatusOK}} {
		global := fmt.Sprintf("mode: serverless\nmax_input_tokens: %d\nrouting_policy:\n  strategy: least-loaded\n", c.maxInput)
		req, _ := http.NewRequest(http.MethodPut, baseURL+"/admin/policy", strings.NewReader(global))
		req.Header.Set("Authorization", "Bearer "+admin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Fatalf("PUT /admin/policy with max_input_tokens %d: %d %s, want %d", c.maxInput, resp.StatusCode, out, c.want)
		}
	}

	// auth.yaml edited to raise the third key's bucket to 10000, not
	// reloaded: the key in force still has 5000, so the push is still
	// refused. So it is with an auth.yaml that cannot be read.
	raised, err := os.ReadFile(cfg.AuthConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(raised), "input_tokens_per_minute: 5000", "input_tokens_per_minute: 10000", 1)
	for _, content := range []string{edited, "not: [valid"} {
		if err := os.WriteFile(cfg.AuthConfigFile, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		req, _ := http.NewRequest(http.MethodPut, baseURL+"/admin/policy/models/stub", strings.NewReader(doc))
		req.Header.Set("Authorization", "Bearer "+admin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(out), "input_tokens_per_minute") {
			t.Fatalf("PUT a policy breaking the key in force (auth.yaml changed on disk, not reloaded): %d %s, want 400", resp.StatusCode, out)
		}
	}
}

// sha256Hex is the key_hash of a raw token.
func sha256Hex(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}
