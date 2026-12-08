// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

// Tenant-isolation checklist (test/isolation/CHECKLIST.md), end to end: a
// real router with two static-key tenants and a real agent.

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"hivenet_router/internal/agent"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/router"
)

const (
	isoAdminKey = "sk-e2e-admin"
	isoKeyA     = "sk-e2e-tenant-a"
	isoKeyB     = "sk-e2e-tenant-b"
)

// isoAuthYAML: tenant-a and tenant-b, one key each.
var isoAuthYAML = writeAuthYAML(
	testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a"},
	testKey{Token: isoKeyB, Owner: "tenant-b", Name: "b"},
)

var markerRe = regexp.MustCompile(`marker-[a-z]+-\d+`)

// startEchoBackend answers chat completions with the marker found in the
// request (marker-<tenant>-<n>), streaming or not, after a short delay so
// that concurrent requests overlap inside the router and agent.
func startEchoBackend(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(body, &req)
		marker := markerRe.FindString(string(body))
		time.Sleep(20 * time.Millisecond)
		if req.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl, _ := w.(http.Flusher)
			for _, part := range []string{marker[:len(marker)/2], marker[len(marker)/2:]} {
				fmt.Fprintf(w, `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":%q,"choices":[{"index":0,"delta":{"content":%q},"finish_reason":null}]}`+"\n\n", stubModel, part)
				if fl != nil {
					fl.Flush()
				}
				time.Sleep(5 * time.Millisecond)
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"c","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, stubModel, marker)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// chatAs sends one chat completion with the given key and returns the
// assistant text (joined across SSE chunks when streaming).
func chatAs(base, key, content string, stream bool) (int, string, error) {
	payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":10,"stream":%t}`,
		stubModel, content, stream)
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(payload))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	if !stream {
		var out struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		raw, _ := io.ReadAll(resp.Body)
		if err := json.Unmarshal(raw, &out); err != nil || len(out.Choices) == 0 {
			return resp.StatusCode, string(raw), nil
		}
		return resp.StatusCode, out.Choices[0].Message.Content, nil
	}
	var text strings.Builder
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok || line == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(line), &chunk) == nil && len(chunk.Choices) > 0 {
			text.WriteString(chunk.Choices[0].Delta.Content)
		}
	}
	return resp.StatusCode, text.String(), sc.Err()
}

// startIsoStack starts a router with the two-tenant auth.yaml and one agent
// on the given backend, and waits until tenant-a can see the model.
func startIsoStack(t *testing.T, backendURL string, capacity int) string {
	t.Helper()
	// The router's default in-flight cap (8 per replica) would park the
	// excess of a concurrent burst and refuse what waits too long with 429,
	// depending on how fast the machine runs. These tests check isolation,
	// not admission, so the router admits as much as the agent takes.
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.DefaultMaxInflightPerReplica = capacity
	}})
	startAgentWith(t, rcfg, backendURL, filepath.Join(t.TempDir(), "agent.key"), func(c *config.AgentConfig) {
		c.Capacity = capacity
	})
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool {
		return modelHealthyAs(base, isoKeyA, stubModel)
	})
	return base
}

// TestIsolation_ConcurrentResponsesNotCrossWired: two tenants send many
// concurrent requests, streaming and not, through one router and one agent.
// Every response carries its own request's marker, never another request's
// (in particular never the other tenant's).
func TestIsolation_ConcurrentResponsesNotCrossWired(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base := startIsoStack(t, startEchoBackend(t).URL, 64)

	const perTenant = 25
	var wg sync.WaitGroup
	errs := make(chan string, 2*perTenant)
	for _, tenant := range []struct{ name, key string }{{"a", isoKeyA}, {"b", isoKeyB}} {
		for i := range perTenant {
			wg.Add(1)
			go func() {
				defer wg.Done()
				marker := fmt.Sprintf("marker-%s-%d", tenant.name, i)
				status, got, err := chatAs(base, tenant.key, "echo "+marker, i%2 == 0)
				switch {
				case err != nil:
					errs <- fmt.Sprintf("%s: %v", marker, err)
				case status != http.StatusOK:
					errs <- fmt.Sprintf("%s: status %d body %q", marker, status, got)
				case got != marker:
					errs <- fmt.Sprintf("%s: got response %q (another request's answer)", marker, got)
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

// postAs sends one raw chat-completions body with the given key and returns
// the status and response body.
func postAs(t *testing.T, base, key, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

// TestIsolation_TwoTenantsQuotaE2E: one router, one agent, two tenants with
// two keys each. A key exhausting its request rate or its daily token budget
// is refused with 429; the other key of the same tenant and the other
// tenant's keys keep being served.
func TestIsolation_TwoTenantsQuotaE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const (
		rpmA1, rpmA2, rpmB1 = "sk-q-a1", "sk-q-a2", "sk-q-b1"
		tpdA, tpdB          = "sk-q-a-tpd", "sk-q-b-tpd"
	)
	auth := writeAuthYAML(
		testKey{Token: rpmA1, Owner: "tenant-a", Name: "a1", RPM: 2},
		testKey{Token: rpmA2, Owner: "tenant-a", Name: "a2", RPM: 2},
		testKey{Token: rpmB1, Owner: "tenant-b", Name: "b1", RPM: 2},
		// 170 tokens/day: the first request fits; the backend reports it
		// used 160 (110 prompt + 50 output), which leaves too little for
		// the next one.
		testKey{Token: tpdA, Owner: "tenant-a", Name: "a-tpd", TPD: 170},
		testKey{Token: tpdB, Owner: "tenant-b", Name: "b-tpd", TPD: 170},
	)
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startUsageStubBackend(t, 110, 50).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool {
		return modelHealthyAs(base, rpmB1, stubModel)
	})
	small := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":5}`, stubModel)

	t.Run("requests per minute", func(t *testing.T) {
		for i := range 2 {
			if code, body := postAs(t, base, rpmA1, small); code != http.StatusOK {
				t.Fatalf("a1 request %d: %d %s", i, code, body)
			}
		}
		if code, _ := postAs(t, base, rpmA1, small); code != http.StatusTooManyRequests {
			t.Fatalf("a1 third request: %d, want 429", code)
		}
		if code, body := postAs(t, base, rpmA2, small); code != http.StatusOK {
			t.Errorf("a2 (same tenant, own bucket) after a1 hit its limit: %d %s", code, body)
		}
		if code, body := postAs(t, base, rpmB1, small); code != http.StatusOK {
			t.Errorf("b1 (other tenant) after a1 hit its limit: %d %s", code, body)
		}
	})

	t.Run("tokens per day", func(t *testing.T) {
		big := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":10}`,
			stubModel, strings.Repeat("x", 40))
		if code, body := postAs(t, base, tpdA, big); code != http.StatusOK {
			t.Fatalf("a-tpd first request: %d %s", code, body)
		}
		if code, body := postAs(t, base, tpdA, big); code != http.StatusTooManyRequests || !strings.Contains(body, "token") {
			t.Fatalf("a-tpd second request: %d %s, want 429 (daily budget spent)", code, body)
		}
		if code, body := postAs(t, base, tpdB, big); code != http.StatusOK {
			t.Errorf("b-tpd (other tenant) after a-tpd spent its budget: %d %s", code, body)
		}
		if code, body := postAs(t, base, rpmA2, small); code != http.StatusOK {
			t.Errorf("a2 (same tenant, no daily limit) after a-tpd spent its budget: %d %s", code, body)
		}
	})
}

// TestIsolation_TenantCapE2E: a tenant's daily budget caps all its keys
// together, end to end. Its two keys declare different tenant budgets and the
// lowest applies to both; once one key has spent it, the other key is refused
// with a message naming the organization's budget, while another tenant's
// keys are untouched.
func TestIsolation_TenantCapE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const keyA1, keyA2, keyB1 = "sk-cap-a1", "sk-cap-a2", "sk-cap-b1"
	auth := writeAuthYAML(
		// The lowest value applies: 170 tokens a day for all of tenant-a.
		// The first request fits; the backend reports it used 160, which
		// leaves too little for the next one, on either key.
		testKey{Token: keyA1, Owner: "tenant-a", Name: "a1", TenantTPD: 1000},
		testKey{Token: keyA2, Owner: "tenant-a", Name: "a2", TenantTPD: 170},
		testKey{Token: keyB1, Owner: "tenant-b", Name: "b1", TenantTPD: 170},
	)
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startUsageStubBackend(t, 110, 50).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool {
		return modelHealthyAs(base, keyB1, stubModel)
	})
	big := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":10}`,
		stubModel, strings.Repeat("x", 40))

	if code, body := postAs(t, base, keyA1, big); code != http.StatusOK {
		t.Fatalf("a1 first request: %d %s", code, body)
	}
	for _, key := range []string{keyA2, keyA1} {
		code, body := postAs(t, base, key, big)
		if code != http.StatusTooManyRequests || !strings.Contains(body, "organization") {
			t.Errorf("%s after a1 spent tenant-a's budget: %d %s, want 429 naming the organization's budget", key, code, body)
		}
	}
	if code, body := postAs(t, base, keyB1, big); code != http.StatusOK {
		t.Errorf("b1 (other tenant) after tenant-a spent its budget: %d %s", code, body)
	}
}

// startUsageBackend serves the stub model and reports, for every chat
// completion, the given prompt and completion token counts, streaming or not.
func startUsageBackend(t *testing.T, promptTokens, completionTokens int) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"object":"list","data":[{"id":%q,"object":"model"}]}`, stubModel)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		usage := fmt.Sprintf(`{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}`, promptTokens, completionTokens, promptTokens+completionTokens)
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\n", stubModel)
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":%s}\n\n", stubModel, usage)
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"c","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":%s}`, stubModel, usage)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// startBudgetStack starts a router with the given keys and one agent on a
// backend reporting the given usage, and returns its base URL and its
// /metrics URL.
func startBudgetStack(t *testing.T, promptTokens, completionTokens int, keys ...testKey) (string, string) {
	t.Helper()
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: writeAuthYAML(keys...), AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startUsageBackend(t, promptTokens, completionTokens).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, keys[0].Token, stubModel) })
	return base, "http://127.0.0.1" + rcfg.MetricsPort + "/metrics"
}

// TestIsolation_TenantCapOutputRefusalNamesOrganization: when a budget
// refuses the output charge after the response (the prompt fit, the
// completion does not), the 429 names the budget that ran out: the
// organization's when the tenant's budget overflowed, the key's own when only
// the key's did while the tenant still has room. The backend reports a
// completion larger than the budget.
func TestIsolation_TenantCapOutputRefusalNamesOrganization(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	hi := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, stubModel)
	base, _ := startBudgetStack(t, 10, 5000,
		testKey{Token: "sk-cap-out", Owner: "tenant-o", Name: "o", TenantTPD: 1000},
		// The completion fits the tenant (6000) but not the key (1000): once
		// charged, the tenant is at 5010 of 6000, with room for its other keys.
		testKey{Token: "sk-cap-key", Owner: "tenant-k", Name: "k", TPD: 1000, TenantTPD: 6000})
	if code, got := postAs(t, base, "sk-cap-out", hi); code != http.StatusTooManyRequests || !strings.Contains(got, "organization") {
		t.Errorf("a 5000-token completion over a 1000-token tenant budget: %d %s, want 429 naming the organization's budget", code, got)
	}
	if code, got := postAs(t, base, "sk-cap-key", hi); code != http.StatusTooManyRequests || strings.Contains(got, "organization") || !strings.Contains(got, "daily token budget") {
		t.Errorf("a 5000-token completion over a 1000-token key budget, tenant with room: %d %s, want 429 naming the key's budget", code, got)
	}
}

// TestIsolation_InputChargedFromBackendCount: the daily budget counts the
// prompt the backend reports, not only the router's estimate of it. A short
// prompt the backend counts as 5000 tokens on a key with 2000 a day: the
// non-streaming answer is refused (like a completion over the budget) and
// the budget is spent; a streaming one, already delivered, is still charged,
// so the next request is refused.
func TestIsolation_InputChargedFromBackendCount(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, metricsURL := startBudgetStack(t, 5000, 1,
		testKey{Token: "sk-in-a", Owner: "tenant-i", Name: "a", TPD: 2000},
		testKey{Token: "sk-in-b", Owner: "tenant-j", Name: "b", TPD: 2000})
	hi := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, stubModel)
	if code, got := postAs(t, base, "sk-in-a", hi); code != http.StatusTooManyRequests {
		t.Errorf("non-streaming, backend counts 5000 prompt tokens on a 2000 budget: %d %s, want 429", code, got)
	}
	if code, got := postAs(t, base, "sk-in-a", hi); code != http.StatusTooManyRequests {
		t.Errorf("after that: %d %s, want 429 (the budget is spent)", code, got)
	}
	stream := fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, stubModel)
	if code, got := postAs(t, base, "sk-in-b", stream); code != http.StatusOK {
		t.Fatalf("streaming: %d %s, want 200 (delivered before the count is known)", code, got)
	}
	// The charge itself, not the estimator (which also learns from the
	// count): the tenant's usage today is the whole budget, not the estimate.
	waitFor(t, 5*time.Second, "tenant-j's usage to count the backend's prompt tokens", func() bool {
		sum, _ := tenantSeries(t, metricsURL, "hivenet_tenant_tokens_used_today")
		return sum["tenant-j"] >= 2000
	})
}

// tenantSeries sums a Prometheus counter's samples per tenant_id and lists
// the key_id values seen per tenant.
func tenantSeries(t *testing.T, metricsURL, name string) (sum map[string]float64, keys map[string]map[string]bool) {
	t.Helper()
	resp, err := http.Get(metricsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sum, keys = map[string]float64{}, map[string]map[string]bool{}
	label := func(line, l string) string {
		m := regexp.MustCompile(l + `="([^"]*)"`).FindStringSubmatch(line)
		if m == nil {
			return ""
		}
		return m[1]
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		var v float64
		if _, err := fmt.Sscan(line[strings.LastIndex(line, " ")+1:], &v); err != nil {
			continue
		}
		tenant, key := label(line, "tenant_id"), label(line, "key_id")
		sum[tenant] += v
		if keys[tenant] == nil {
			keys[tenant] = map[string]bool{}
		}
		keys[tenant][key] = true
	}
	return sum, keys
}

// TestIsolation_TenantMetricsAttribution: a tenant's requests move only that
// tenant's hivenet_tenant_* series, labelled with its own key ID (a static
// key's derived ID, not "anonymous").
func TestIsolation_TenantMetricsAttribution(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startStubBackend(t).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool {
		return modelHealthyAs(base, isoKeyA, stubModel)
	})
	metricsURL := "http://127.0.0.1" + rcfg.MetricsPort + "/metrics"
	const success = "hivenet_tenant_requests_success_total"
	small := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":5}`, stubModel)

	for range 3 {
		if code, body := postAs(t, base, isoKeyA, small); code != http.StatusOK {
			t.Fatalf("tenant-a request: %d %s", code, body)
		}
	}
	waitFor(t, 5*time.Second, "tenant-a success counter at 3", func() bool {
		sum, _ := tenantSeries(t, metricsURL, success)
		return sum["tenant-a"] == 3
	})
	if sum, _ := tenantSeries(t, metricsURL, success); sum["tenant-b"] != 0 {
		t.Errorf("tenant-b success %v after only tenant-a sent requests, want 0", sum["tenant-b"])
	}

	if code, body := postAs(t, base, isoKeyB, small); code != http.StatusOK {
		t.Fatalf("tenant-b request: %d %s", code, body)
	}
	waitFor(t, 5*time.Second, "tenant-b success counter at 1", func() bool {
		sum, _ := tenantSeries(t, metricsURL, success)
		return sum["tenant-b"] == 1
	})
	sum, keys := tenantSeries(t, metricsURL, success)
	if sum["tenant-a"] != 3 {
		t.Errorf("tenant-a success %v after tenant-b's request, want still 3", sum["tenant-a"])
	}
	for tenant, token := range map[string]string{"tenant-a": isoKeyA, "tenant-b": isoKeyB} {
		want := derivedStaticKeyID(token)
		if !keys[tenant][want] || keys[tenant]["anonymous"] {
			t.Errorf("%s key_id labels %v, want only its own %q", tenant, keys[tenant], want)
		}
	}
	// Usage today counts keys without a daily budget too (these keys have
	// none, like every key key-sync pushes): each tenant's gauge moves, and
	// by its own requests only (tenant-a sent 3, tenant-b 1).
	waitFor(t, 5*time.Second, "tokens used today for both tenants", func() bool {
		used, _ := tenantSeries(t, metricsURL, "hivenet_tenant_tokens_used_today")
		return used["tenant-a"] > 0 && used["tenant-b"] > 0 && used["tenant-a"] > used["tenant-b"]
	})
}

// derivedStaticKeyID is the key ID the router derives for a static key.
func derivedStaticKeyID(token string) string {
	h := sha256.Sum256([]byte(token))
	id := sha256.Sum256([]byte("hivenet-router/key-id/v1\x00static-\x00" + hex.EncodeToString(h[:])))
	return "static-" + hex.EncodeToString(id[:8])
}

// bodyRecorder is a backend for every engine path the router forwards to. It
// records each request body by path and answers with a minimal valid reply
// (streaming for chat when asked). It reports engine versions the way vLLM
// (/version), SGLang (/server_info) and llama.cpp (/props) do; empty fields
// get defaults recent enough for every isolation feature.
type bodyRecorder struct {
	mu    sync.Mutex
	calls []backendCall

	sglangVersion string // default 0.5.11
	llamaBuild    string // default b11795-261700b
}

func (b *bodyRecorder) start(t *testing.T, models ...string) *httptest.Server {
	t.Helper()
	record := func(r *http.Request) []byte {
		body, _ := io.ReadAll(r.Body)
		b.mu.Lock()
		b.calls = append(b.calls, backendCall{path: r.URL.Path, body: body})
		b.mu.Unlock()
		return body
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	sglang, llama := cmp.Or(b.sglangVersion, "0.5.11"), cmp.Or(b.llamaBuild, "b11795-261700b")
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"version":"0.31.0"}`) })
	mux.HandleFunc("/server_info", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintf(w, `{"version":%q}`, sglang) })
	mux.HandleFunc("/props", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintf(w, `{"build_info":%q}`, llama) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		data := make([]string, len(models))
		for i, m := range models {
			data[i] = fmt.Sprintf(`{"id":%q,"object":"model"}`, m)
		}
		fmt.Fprintf(w, `{"object":"list","data":[%s]}`, strings.Join(data, ","))
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(record(r), &req)
		if req.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"PONG"},"finish_reason":null}]}`+"\n\n")
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"x","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	})
	mux.HandleFunc("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"m","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"PONG"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	})
	mux.HandleFunc("/v1/messages/count_tokens", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"input_tokens":1}`)
	})
	mux.HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]}],"model":"m","usage":{"prompt_tokens":1,"total_tokens":1}}`)
	})
	mux.HandleFunc("/v1/rerank", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":0.5}]}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// lastOn is the last call on path.
func (b *bodyRecorder) lastOn(path string) backendCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := len(b.calls) - 1; i >= 0; i-- {
		if b.calls[i].path == path {
			return b.calls[i]
		}
	}
	return backendCall{}
}

func (b *bodyRecorder) last() backendCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.calls) == 0 {
		return backendCall{}
	}
	return b.calls[len(b.calls)-1]
}

// startEngineAgent runs an agent with the given engine, serving model with
// the given capability, against backendURL.
func startEngineAgent(t *testing.T, rcfg *config.Config, backendURL string, engine agent.Engine, model, capability string) {
	t.Helper()
	startAgentWithEngine(t, rcfg, backendURL, filepath.Join(t.TempDir(), model+".key"), engine, func(c *config.AgentConfig) {
		c.Model = model
		c.Capability = capability
	})
}

// TestIsolation_CacheSaltPerTenant: with --cache-salt, every request the
// router forwards to a vLLM agent carries exactly one cache_salt, the
// tenant's: chat (streaming and not), Anthropic messages, embeddings and
// rerank. Two keys of one tenant share the salt; two tenants never do. A
// cache_salt sent by the client (escaped spellings included) is replaced,
// and the rest of the body is unchanged; one sent twice, which two readers
// could pick differently, is refused before routing.
// An agent whose engine has no salt support gets no cache_salt at all.
func TestIsolation_CacheSaltPerTenant(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const keyA2 = "sk-e2e-tenant-a-2"
	authYAML := writeAuthYAML(
		testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a1"},
		testKey{Token: keyA2, Owner: "tenant-a", Name: "a2"},
		testKey{Token: isoKeyB, Owner: "tenant-b", Name: "b"},
	)
	saltSecret := "e2e-cache-salt-secret-0123456789abcdef"
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: authYAML, AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.CacheSalt = true
		c.CacheSaltSecret = saltSecret
	}})
	be := &bodyRecorder{}
	backend := be.start(t, "chat-vllm", "embed-vllm", "rerank-vllm", "chat-plain", "chat-sglang", "chat-llama")
	// A llama.cpp build older than b11795 cannot isolate /v1/messages.
	oldBackend := (&bodyRecorder{llamaBuild: "b11000-0a1ef30"}).start(t, "chat-llama-old")
	startEngineAgent(t, rcfg, oldBackend.URL, &agent.LlamaCPPEngine{}, "chat-llama-old", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "chat-vllm", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "embed-vllm", domain.CapabilityEmbedding)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "rerank-vllm", domain.CapabilityReranker)
	startEngineAgent(t, rcfg, backend.URL, &agent.CustomEngine{HealthURL: backend.URL + "/health"}, "chat-plain", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.SGLangEngine{}, "chat-sglang", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.LlamaCPPEngine{}, "chat-llama", domain.CapabilityLLM)
	for _, m := range []string{"chat-vllm", "embed-vllm", "rerank-vllm", "chat-plain", "chat-sglang", "chat-llama", "chat-llama-old"} {
		waitFor(t, 30*time.Second, m+" registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, m) })
	}

	type call struct{ name, path, body string }
	vllmCalls := []call{
		{"chat", "/v1/chat/completions", `{"model":"chat-vllm","cache\u005fsalt":"guess-1","messages":[{"role":"user","content":"hi"}],"max_tokens":5}`},
		{"streaming chat", "/v1/chat/completions", `{"model":"chat-vllm","messages":[{"role":"user","content":"hi"}],"max_tokens":5,"stream":true,"cache_salt":"guess"}`},
		{"messages", "/v1/messages", `{"model":"chat-vllm","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`},
		{"embeddings", "/v1/embeddings", `{"model":"embed-vllm","input":"x","cache_salt":"guess"}`},
		{"rerank", "/v1/rerank", `{"model":"rerank-vllm","query":"q","documents":["d"]}`},
	}
	// send posts c with key and returns the body the backend received,
	// decoded, plus how many top-level cache_salt members it had.
	send := func(t *testing.T, key string, c call) (map[string]any, int) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, base+c.path, strings.NewReader(c.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d body %s", c.name, resp.StatusCode, raw)
		}
		got := be.last()
		if got.path != c.path {
			t.Fatalf("%s: backend saw path %q, want %q", c.name, got.path, c.path)
		}
		var m map[string]any
		if err := json.Unmarshal(got.body, &m); err != nil {
			t.Fatalf("%s: backend body %q: %v", c.name, got.body, err)
		}
		return m, strings.Count(string(got.body), `"cache_salt"`)
	}
	saltFmt := regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

	t.Run("client cache_salt twice", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(
			`{"model":"chat-vllm","cache_salt":"guess-1","messages":[{"role":"user","content":"hi"}],"cache_salt":"guess-2"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+isoKeyA)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status %d, want 400", resp.StatusCode)
		}
	})
	for _, c := range vllmCalls {
		t.Run(c.name, func(t *testing.T) {
			salts := map[string]any{}
			for name, key := range map[string]string{"a1": isoKeyA, "a2": keyA2, "b": isoKeyB} {
				got, n := send(t, key, c)
				salt, _ := got["cache_salt"].(string)
				if n != 1 || !saltFmt.MatchString(salt) || strings.HasPrefix(salt, "guess") {
					t.Fatalf("%s: backend got %d cache_salt members, value %q; want exactly one router salt", name, n, salt)
				}
				salts[name] = salt
				var sent map[string]any
				_ = json.Unmarshal([]byte(c.body), &sent)
				delete(sent, "cache_salt")
				delete(got, "cache_salt")
				if !reflect.DeepEqual(got, sent) {
					t.Errorf("%s: body changed beyond cache_salt:\n got  %v\n sent %v", name, got, sent)
				}
			}
			if salts["a1"] != salts["a2"] {
				t.Errorf("keys of one tenant got different salts %v / %v", salts["a1"], salts["a2"])
			}
			if salts["a1"] == salts["b"] {
				t.Errorf("tenant-a and tenant-b share salt %v", salts["a1"])
			}
		})
	}

	t.Run("engine without salt support", func(t *testing.T) {
		got, n := send(t, isoKeyA, call{"plain chat", "/v1/chat/completions",
			`{"model":"chat-plain","cache_salt":"guess","messages":[{"role":"user","content":"hi"}],"max_tokens":5}`})
		if n != 0 {
			t.Errorf("custom-engine backend got %d cache_salt members (%v), want none", n, got["cache_salt"])
		}
	})

	t.Run("sglang chat is salted", func(t *testing.T) {
		got, n := send(t, isoKeyA, call{"sglang chat", "/v1/chat/completions",
			`{"model":"chat-sglang","cache_salt":"guess","messages":[{"role":"user","content":"hi"}],"max_tokens":5}`})
		if salt, _ := got["cache_salt"].(string); n != 1 || !saltFmt.MatchString(salt) {
			t.Errorf("sglang backend got %d cache_salt members, value %q; want the router salt", n, salt)
		}
	})

	t.Run("llama.cpp chat skips its prompt cache", func(t *testing.T) {
		got, n := send(t, isoKeyA, call{"llama.cpp chat", "/v1/chat/completions",
			`{"model":"chat-llama","cache_salt":"guess","cache_prompt":true,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`})
		if n != 0 || got["cache_prompt"] != false {
			t.Errorf("llama.cpp backend got %d cache_salt members and cache_prompt %v; want none and false", n, got["cache_prompt"])
		}
	})

	t.Run("llama.cpp messages skip the prompt cache through extra_params", func(t *testing.T) {
		got, n := send(t, isoKeyA, call{"llama.cpp messages", "/v1/messages",
			`{"model":"chat-llama","max_tokens":5,"extra_params":{"seed":7,"cache_prompt":true},"messages":[{"role":"user","content":"hi"}]}`})
		extra, _ := got["extra_params"].(map[string]any)
		if n != 0 || extra["cache_prompt"] != false || extra["seed"] != float64(7) {
			t.Errorf("llama.cpp backend got %d cache_salt members and extra_params %v; want none, cache_prompt false and the client's seed", n, got["extra_params"])
		}
	})

	// The router counts the LLM agents left with a gap: custom (no
	// isolation), SGLang (no isolation on /v1/messages) and the llama.cpp
	// build older than b11795 (none on /v1/messages either); the vLLM agents
	// and the recent llama.cpp build have none. The agents report their
	// versions, and the router reads them.
	t.Run("agents without isolation are counted", func(t *testing.T) {
		resp, err := http.Get("http://127.0.0.1" + rcfg.MetricsPort + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		for _, want := range []string{
			`hivenet_cache_isolation_enabled 1`,
			`hivenet_cache_isolation_gaps{engine="custom",model="chat-plain"} 1`,
			`hivenet_cache_isolation_gaps{engine="sglang",model="chat-sglang"} 1`,
			`hivenet_cache_isolation_gaps{engine="llamacpp",model="chat-llama-old"} 1`,
		} {
			if !strings.Contains(string(raw), want) {
				t.Errorf("metrics lack %s", want)
			}
		}
		for _, unwanted := range []string{`hivenet_cache_isolation_gaps{engine="vllm"`, `hivenet_cache_isolation_gaps{engine="llamacpp",model="chat-llama"}`} {
			if strings.Contains(string(raw), unwanted) {
				t.Errorf("metrics count an isolated agent as a gap: %s", unwanted)
			}
		}
	})
}

// postFull posts body to path with key and returns the status and the
// router's X-Request-ID.
func postFull(t *testing.T, base, key, path, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body) //nolint:errcheck
	resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("X-Request-ID")
}

// auditLines returns the audit log's records keyed by request_id.
func auditLines(t *testing.T) map[string]map[string]any {
	t.Helper()
	flushLogQueues() // drain the async audit queue before reading
	b, err := os.ReadFile(auditLogPath())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]any{}
	for _, line := range strings.Split(string(b), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil {
			if id, _ := rec["request_id"].(string); id != "" {
				out[id] = rec
			}
		}
	}
	return out
}

// TestIsolation_LogsAttributable: every authenticated request's audit line
// names the caller's tenant and its own key ID (static keys' derived ID,
// never empty), so a customer's activity can be selected from a shared log.
func TestIsolation_LogsAttributable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, (&bodyRecorder{}).start(t, stubModel).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool {
		return modelHealthyAs(base, isoKeyA, stubModel)
	})
	small := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":5}`, stubModel)
	want := map[string][2]string{} // request ID → tenant, key ID
	for tenant, key := range map[string]string{"tenant-a": isoKeyA, "tenant-b": isoKeyB} {
		for _, path := range []string{"/v1/chat/completions", "/v1/messages"} {
			code, id := postFull(t, base, key, path, small)
			if code != http.StatusOK || id == "" {
				t.Fatalf("%s %s: status %d request ID %q", tenant, path, code, id)
			}
			want[id] = [2]string{tenant, derivedStaticKeyID(key)}
		}
	}
	waitFor(t, 5*time.Second, "audit lines written", func() bool {
		lines := auditLines(t)
		for id := range want {
			if lines[id] == nil {
				return false
			}
		}
		return true
	})
	lines := auditLines(t)
	for id, w := range want {
		if got := lines[id]; got["tenant_id"] != w[0] || got["key_id"] != w[1] {
			t.Errorf("audit line %s: tenant_id %v key_id %v, want %s / %s", id, got["tenant_id"], got["key_id"], w[0], w[1])
		}
	}
}

// TestIsolation_AuditFileMode: the audit log, which names every tenant and
// key, is readable by the router's user only, even when the file already
// existed with a wider mode.
func TestIsolation_AuditFileMode(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _ := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey})
	postFull(t, base, isoKeyA, "/v1/chat/completions", `{"model":"none"}`) // any audited request opens the file
	fi, err := os.Stat(auditLogPath())
	if err != nil {
		t.Fatal(err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Errorf("audit log mode %o, want 600", perm)
	}
}

// TestIsolation_LogsContentFree: no log the router or agent writes (audit,
// application at debug level, access) contains a prompt, a completion, an
// API key, a client-sent cache_salt, the salt secret or a derived salt, on
// chat (streaming or not), /v1/messages, count_tokens, embeddings and
// rerank. With TestContentGuard (content typed so that it cannot print) this
// is doc-18 G7: content-free logging enforced by type, checked end to end.
func TestIsolation_LogsContentFree(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const (
		promptCanary = "canary-prompt-7f3a9c"
		clientSalt   = "canary-client-salt-41d2"
		badKey       = "sk-canary-not-a-key-90b1"
		saltSecret   = "canary-salt-secret-5e8b0123456789abcdef"
	)
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.CacheSalt = true
		c.CacheSaltSecret = saltSecret
	}})
	be := &bodyRecorder{}
	backend := be.start(t, "chat-vllm", "embed-vllm", "rerank-vllm")
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "chat-vllm", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "embed-vllm", domain.CapabilityEmbedding)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "rerank-vllm", domain.CapabilityReranker)
	for _, m := range []string{"chat-vllm", "embed-vllm", "rerank-vllm"} {
		waitFor(t, 30*time.Second, m+" registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, m) })
	}

	for _, body := range []string{
		fmt.Sprintf(`{"model":"chat-vllm","cache_salt":%q,"messages":[{"role":"user","content":%q}],"max_tokens":5}`, clientSalt, promptCanary),
		fmt.Sprintf(`{"model":"chat-vllm","stream":true,"messages":[{"role":"user","content":%q}],"max_tokens":5}`, promptCanary),
	} {
		if code, _ := postFull(t, base, isoKeyA, "/v1/chat/completions", body); code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
	}
	if code, _ := postFull(t, base, isoKeyA, "/v1/messages", fmt.Sprintf(`{"model":"chat-vllm","max_tokens":5,"messages":[{"role":"user","content":%q}]}`, promptCanary)); code != http.StatusOK {
		t.Fatalf("messages status %d", code)
	}
	for path, body := range map[string]string{
		"/v1/embeddings": fmt.Sprintf(`{"model":"embed-vllm","input":%q}`, promptCanary),
		"/v1/rerank":     fmt.Sprintf(`{"model":"rerank-vllm","query":%q,"documents":[%q]}`, promptCanary, promptCanary),
	} {
		if code, _ := postFull(t, base, isoKeyA, path, body); code != http.StatusOK {
			t.Fatalf("%s status %d", path, code)
		}
	}
	if code, _ := postFull(t, base, isoKeyA, "/v1/messages/count_tokens", fmt.Sprintf(`{"model":"chat-vllm","messages":[{"role":"user","content":%q}]}`, promptCanary)); code != http.StatusOK {
		t.Fatalf("count_tokens status %d", code)
	}
	if code, _ := postFull(t, base, badKey, "/v1/chat/completions", `{"model":"chat-vllm"}`); code != http.StatusUnauthorized {
		t.Fatalf("bad key status %d", code)
	}
	var derived map[string]any
	_ = json.Unmarshal(be.lastOn("/v1/chat/completions").body, &derived)
	salt, _ := derived["cache_salt"].(string)
	if salt == "" {
		t.Fatal("backend saw no salt; the test would not check the derived salt")
	}

	time.Sleep(200 * time.Millisecond) // let the last log lines land
	secrets := map[string]string{
		"prompt": promptCanary, "completion": "PONG", "API key": isoKeyA, "rejected key": badKey,
		"client salt": clientSalt, "salt secret": saltSecret, "derived salt": salt,
	}
	flushLogQueues() // drain the async access/audit queues before scanning
	for _, path := range []string{auditLogPath(), appLogPath(), accessLogPath()} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 {
			t.Errorf("%s is empty; the check would prove nothing", filepath.Base(path))
		}
		for what, s := range secrets {
			if strings.Contains(string(b), s) {
				t.Errorf("%s contains the %s", filepath.Base(path), what)
			}
		}
	}
}

const (
	mtSaltSecret   = "e2e-multi-tenant-salt-secret-0123456789"
	mtMetricsToken = "e2e-metrics-token"
)

// mtValkeyPassword is the password of the Valkey multiTenantOn starts.
const mtValkeyPassword = "e2e-valkey-password"

// multiTenantOn starts a password-protected Valkey (miniredis) for the test
// and returns a config edit that turns on --multi-tenant with what it needs to
// start: a salt secret, a metrics token, and the shared store with its
// password.
func multiTenantOn(t *testing.T) func(*config.Config) {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.RequireAuth(mtValkeyPassword)
	// An established store: a store created moments ago makes a router wait
	// for its peers before it admits from the shared occupancy budget.
	mr.Set("hivenet:{default}:born", strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10)) //nolint:errcheck
	return func(c *config.Config) {
		c.MultiTenant = true
		c.CacheSaltSecret = mtSaltSecret
		c.MetricsBearerToken = mtMetricsToken
		c.SyncStore, c.SyncValkeyAddrs, c.SyncValkeyPassword = "valkey", mr.Addr(), mtValkeyPassword
		c.SyncInterval = 100 * time.Millisecond
		if c.RouterID == "" {
			c.RouterID = "router-mt"
		}
	}
}

// TestRouterNew_MultiTenantRefusesOpenMetrics: in multi-tenant mode the
// router refuses to start while /metrics, without a token, listens on
// anything but a loopback or private address (here every interface); a token,
// or a loopback bind address, lets it start.
func TestRouterNew_MultiTenantRefusesOpenMetrics(t *testing.T) {
	multiTenant := multiTenantOn(t)
	auth := writeAuthYAML(testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a", Models: []string{"m"}})
	open := routerConfig(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		multiTenant(c)
		c.MetricsBearerToken = ""
	}})
	if r, err := router.New(open); err == nil {
		r.Close() //nolint:errcheck
		t.Fatal("router started in multi-tenant mode with an open /metrics")
	} else if !strings.Contains(err.Error(), "metrics") {
		t.Fatalf("error %q does not name /metrics", err)
	}
	for name, mutate := range map[string]func(*config.Config){
		"token": multiTenant,
		"private address": func(c *config.Config) {
			multiTenant(c)
			c.MetricsBearerToken = ""
			c.MetricsPort = "127.0.0.1" + c.MetricsPort
		},
	} {
		cfg := routerConfig(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey, Mutate: mutate})
		r, err := router.New(cfg)
		if err != nil {
			t.Fatalf("%s: router.New: %v", name, err)
		}
		r.Close() //nolint:errcheck
	}
}

// TestIsolation_MultiTenantProductionProfile: a router started with only
// --multi-tenant (plus its secrets) applies every isolation control at once:
// keys without an allowlist are refused, vLLM bodies carry per-tenant salts,
// /v1/models/:model hides agent identity, /metrics needs its token, and
// tenant keys cannot reach /admin. Run with static auth.yaml keys and with
// dynamic keys pushed through the admin API, as the key-sync service does in
// production.
func TestIsolation_MultiTenantProductionProfile(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const keyC = "sk-e2e-tenant-c-no-allowlist"
	keys := []testKey{
		{Token: isoKeyA, Owner: "tenant-a", Name: "a", Models: []string{"chat-vllm"}},
		{Token: isoKeyB, Owner: "tenant-b", Name: "b", Models: []string{"chat-vllm"}},
		{Token: keyC, Owner: "tenant-c", Name: "c"},
	}
	for _, mode := range []string{"static", "dynamic"} {
		t.Run(mode, func(t *testing.T) {
			multiTenant := multiTenantOn(t)
			opts := routerOpts{AdminKey: isoAdminKey, Mutate: multiTenant}
			if mode == "static" {
				opts.AuthYAML = writeAuthYAML(keys...)
			} else {
				opts.Mutate = func(c *config.Config) { multiTenant(c); c.AuthMode = "dynamic" }
			}
			base, rcfg := startRouterWith(t, opts)
			if mode == "dynamic" {
				for i, k := range keys {
					h := sha256.Sum256([]byte(k.Token))
					body, _ := json.Marshal(map[string]any{
						"version": fmt.Sprintf("v%d", i+1), "key_hash": hex.EncodeToString(h[:]),
						"owner": k.Owner, "name": k.Name, "enabled": true, "allowed_models": k.Models,
					})
					req, _ := http.NewRequest(http.MethodPut, base+"/admin/api-keys/key-"+k.Name, strings.NewReader(string(body)))
					req.Header.Set("Authorization", "Bearer "+isoAdminKey)
					req.Header.Set("Content-Type", "application/json")
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("push key %s: status %d", k.Name, resp.StatusCode)
					}
				}
			}
			be := &bodyRecorder{}
			backend := be.start(t, "chat-vllm")
			startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "chat-vllm", domain.CapabilityLLM)
			waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, "chat-vllm") })
			chat := `{"model":"chat-vllm","messages":[{"role":"user","content":"hi"}],"max_tokens":5}`

			salts := map[string]string{}
			for name, key := range map[string]string{"a": isoKeyA, "b": isoKeyB} {
				if code, body := postAs(t, base, key, chat); code != http.StatusOK {
					t.Fatalf("tenant %s: %d %s", name, code, body)
				}
				var got map[string]any
				_ = json.Unmarshal(be.last().body, &got)
				salts[name], _ = got["cache_salt"].(string)
			}
			if salts["a"] == "" || salts["a"] == salts["b"] {
				t.Errorf("salts %v, want one per tenant", salts)
			}
			if code, _ := postAs(t, base, keyC, chat); code != http.StatusForbidden {
				t.Errorf("key without an allowlist: status %d, want 403", code)
			}

			req, _ := http.NewRequest(http.MethodGet, base+"/v1/models/chat-vllm", nil)
			req.Header.Set("Authorization", "Bearer "+isoKeyA)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			detail, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || strings.Contains(string(detail), "peer_id") {
				t.Errorf("/v1/models/chat-vllm: status %d body %s, want 200 without peer_id", resp.StatusCode, detail)
			}

			metricsURL := "http://127.0.0.1" + rcfg.MetricsPort + "/metrics"
			if resp, err := http.Get(metricsURL); err != nil || resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("/metrics without token: %v %v, want 401", resp.StatusCode, err)
			}
			mreq, _ := http.NewRequest(http.MethodGet, metricsURL, nil)
			mreq.Header.Set("Authorization", "Bearer "+mtMetricsToken)
			if resp, err := http.DefaultClient.Do(mreq); err != nil || resp.StatusCode != http.StatusOK {
				t.Errorf("/metrics with token: %v %v, want 200", resp.StatusCode, err)
			}

			areq, _ := http.NewRequest(http.MethodGet, base+"/admin/api-keys", nil)
			areq.Header.Set("Authorization", "Bearer "+isoKeyA)
			if resp, err := http.DefaultClient.Do(areq); err != nil || resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("/admin with a tenant key: %v %v, want 401", resp.StatusCode, err)
			}
		})
	}
}

// TestIsolation_SIGHUPCannotDropToNoAuth: in multi-tenant mode an auth
// reload (what SIGHUP does) that would switch API auth to mode none is
// refused, and the previous keys stay in force.
func TestIsolation_SIGHUPCannotDropToNoAuth(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, rcfg, r := startRouterHandle(t, routerOpts{
		AuthYAML: writeAuthYAML(testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a", Models: []string{stubModel}}),
		AdminKey: isoAdminKey, Mutate: multiTenantOn(t),
	})
	startAgentWith(t, rcfg, (&bodyRecorder{}).start(t, stubModel).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, stubModel) })

	if err := os.WriteFile(rcfg.AuthConfigFile, []byte("api:\n  mode: none\nadmin:\n  mode: api-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.ReloadAuthProviders()

	chat := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)
	if code, body := postAs(t, base, "", chat); code != http.StatusUnauthorized {
		t.Errorf("no key after the rejected reload: status %d %s, want 401", code, body)
	}
	if code, body := postAs(t, base, isoKeyA, chat); code != http.StatusOK {
		t.Errorf("tenant key after the rejected reload: status %d %s, want 200", code, body)
	}
}

// TestIsolation_MultiTenantCacheSaltOptOut: on a multi-tenant router,
// prefix-cache isolation can be switched off only explicitly. The router then
// forwards bodies byte-identical (no router salt exists that a client salt
// could imitate), and counts every LLM agent in hivenet_cache_isolation_gaps,
// so the opt-out is visible.
func TestIsolation_MultiTenantCacheSaltOptOut(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	multiTenant := multiTenantOn(t)
	base, rcfg := startRouterWith(t, routerOpts{
		AuthYAML: writeAuthYAML(testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a", Models: []string{"chat-vllm"}}),
		AdminKey: isoAdminKey,
		Mutate: func(c *config.Config) {
			multiTenant(c)
			c.CacheSaltSet, c.CacheSalt = true, false
		},
	})
	be := &bodyRecorder{}
	backend := be.start(t, "chat-vllm")
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "chat-vllm", domain.CapabilityLLM)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, "chat-vllm") })

	sent := `{"model":"chat-vllm","cache_salt":"client-chosen","messages":[{"role":"user","content":"hi"}],"max_tokens":5}`
	if code, body := postAs(t, base, isoKeyA, sent); code != http.StatusOK {
		t.Fatalf("status %d %s", code, body)
	}
	if got := string(be.last().body); got != sent {
		t.Errorf("backend got %s, want the client's body unchanged with isolation off", got)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1"+rcfg.MetricsPort+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+mtMetricsToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		"hivenet_cache_isolation_enabled 0",
		`hivenet_cache_isolation_gaps{engine="vllm",model="chat-vllm"} 1`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("metrics lack %s", want)
		}
	}
}
