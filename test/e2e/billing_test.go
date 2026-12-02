// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// The billing end-to-end tests run a real router and agent against a billing
// service. Two kinds:
//
//   - In-process (always): a fake billing service in the test, to check what
//     the router sends and what a block mid-stream does to a client.
//   - Against an external service (HIVENET_TEST_BILLING_URL, e.g. the
//     billing-mocks rig's centralgate-uas): reconciliation of the tokens the
//     backend produced with what the service recorded. Skipped when unset.

// slowStreamBackend streams `chunks` chunks of 4 bytes, `gap` apart, then a
// usage object (exact counts) and [DONE]. Non-streaming requests get
// "PONG" with usage 3/5.
func slowStreamBackend(t *testing.T, chunks int, gap time.Duration) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(body, &req)
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":"x","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}`, stubModel)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		for i := 0; i < chunks; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(gap):
			}
			fmt.Fprintf(w, `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":%q,"choices":[{"index":0,"delta":{"content":"abcd"},"finish_reason":null}]}`+"\n\n", stubModel)
			fl.Flush()
		}
		fmt.Fprintf(w, `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":%q,"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":%d,"total_tokens":%d}}`+"\n\n", stubModel, chunks, chunks+3)
		fmt.Fprint(w, "data: [DONE]\n\n")
		fl.Flush()
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// fakeBilling is an in-test billing service: fixed states, a push channel,
// every usage record kept, every call counted.
type fakeBilling struct {
	srv   *httptest.Server
	mu    sync.Mutex
	users map[string]map[string]any
	usage []map[string]any
	calls atomic.Int32 // lookups, subs and usage posts (not the push stream)
	push  chan string
}

func newFakeBilling(t *testing.T) *fakeBilling {
	f := &fakeBilling{users: map[string]map[string]any{}, push: make(chan string, 16)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		f.mu.Lock()
		s, ok := f.users[r.PathValue("id")]
		f.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("POST /subs", func(w http.ResponseWriter, _ *http.Request) {
		f.calls.Add(1)
		_, _ = w.Write([]byte(`{"states":[]}`))
	})
	mux.HandleFunc("POST /usage", func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		var b struct {
			Records []map[string]any `json:"records"`
		}
		_ = json.NewDecoder(r.Body).Decode(&b)
		f.mu.Lock()
		f.usage = append(f.usage, b.Records...)
		f.mu.Unlock()
	})
	mux.HandleFunc("GET /push", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		fl.Flush()
		hb := time.NewTicker(time.Second)
		defer hb.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case line := <-f.push:
				fmt.Fprintf(w, "data: %s\n\n", line)
				fl.Flush()
			case <-hb.C:
				fmt.Fprint(w, ": hb\n\n")
				fl.Flush()
			}
		}
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeBilling) finals() map[string]map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]map[string]any{}
	for _, r := range f.usage {
		if r["final"] == true {
			out[r["request_id"].(string)] = r
		}
	}
	return out
}

// billedStack starts a router (billing on, api-key auth with the given keys)
// and one agent on backend, and waits until the model is served.
func billedStack(t *testing.T, billingURL string, outputPrice float64, backend *httptest.Server, keys ...testKey) string {
	t.Helper()
	auth := writeAuthYAML(keys...)
	baseURL, cfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: "admin-key-billing-e2e", Mutate: func(c *config.Config) {
		c.BillingMode = config.BillingModeCentralGate
		c.BillingURLs = []string{billingURL}
		c.BillingOutputPrice = outputPrice
		c.BillingSpoolDir = filepath.Join(t.TempDir(), "spool")
		c.RouterID = "e2e-router"
	}})
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "id.key"))
	waitFor(t, 30*time.Second, "agent healthy", func() bool { return modelHealthyAs(baseURL, keys[0].Token, stubModel) })
	return baseURL
}

func chat(baseURL, token string, stream bool) (*http.Response, error) {
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(fmt.Sprintf(
		`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":%t,"stream_options":{"include_usage":true}}`, stubModel, stream))))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	return http.DefaultClient.Do(req)
}

// TestBillingE2E_BlockCutsStream: a block pushed mid-stream ends the
// client's stream with the billing frame, the next request is refused with
// 402, and the router reports the cut stream as aborted with what it served.
func TestBillingE2E_BlockCutsStream(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e6, "subscribers": 1, "version": 1}
	backend := slowStreamBackend(t, 200, 20*time.Millisecond) // ~4 s
	baseURL := billedStack(t, f.srv.URL, 1, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

	resp, err := chat(baseURL, "tok-acme", true)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status %d: %s", resp.StatusCode, b)
	}
	sc := bufio.NewScanner(resp.Body)
	var chunks int
	var frame string
	blocked := false
	for sc.Scan() {
		line := sc.Text()
		if strings.Contains(line, "insufficient_credits") {
			frame = line
			break
		}
		if strings.HasPrefix(line, "data: {") {
			chunks++
		}
		if chunks == 20 && !blocked {
			blocked = true
			f.push <- `{"user_id":"acme","event":"block","authorized":false,"reason":"no_credits","amount":0,"subscribers":1,"version":2}`
		}
		if line == "data: [DONE]" {
			t.Fatalf("stream completed (%d chunks) despite the block\n%s", chunks, grepLines(getMetrics(t, baseURL+"/metrics"), "hivenet_billing"))
		}
	}
	if frame == "" || !strings.Contains(frame, "no_credits") {
		t.Fatalf("no billing frame after %d chunks", chunks)
	}

	r2, err := chat(baseURL, "tok-acme", false)
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	if r2.StatusCode != http.StatusPaymentRequired || !strings.Contains(string(b2), "insufficient_credits") {
		t.Fatalf("after the block: %d %s", r2.StatusCode, b2)
	}

	waitFor(t, 10*time.Second, "aborted final record", func() bool {
		for _, r := range f.finals() {
			if r["user_id"] == "acme" && r["outcome"] == "aborted" && r["reason"] == "no_credits" {
				out := int(r["output_tokens"].(float64))
				return out >= chunks && out < 200
			}
		}
		return false
	})
}

// TestBillingE2E_ReservedKeyNeverCallsService: a key with a reservation is
// served by its dedicated agent and never reaches the billing service.
func TestBillingE2E_ReservedKeyNeverCallsService(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	backend := slowStreamBackend(t, 3, time.Millisecond)
	// writeAuthYAML has no reservation field: add it to the key
	auth := writeAuthYAML(testKey{Token: "tok-ded", Owner: "dedco", Name: "k"})
	auth = strings.Replace(auth, `        owner: "dedco"`+"\n", `        owner: "dedco"`+"\n      reservation: \"dedco\"\n", 1)
	baseURL, cfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: "admin-key-billing-e2e", Mutate: func(c *config.Config) {
		c.BillingMode = config.BillingModeCentralGate
		c.BillingURLs = []string{f.srv.URL}
		c.BillingOutputPrice = 1
		c.RouterID = "e2e-router"
	}})
	startAgentWith(t, cfg, backend.URL, filepath.Join(t.TempDir(), "id.key"), func(ac *config.AgentConfig) {
		ac.ReservedFor = "dedco"
	})
	waitFor(t, 30*time.Second, "dedicated agent healthy", func() bool { return modelHealthyAs(baseURL, "tok-ded", stubModel) })
	for _, stream := range []bool{false, true} {
		resp, err := chat(baseURL, "tok-ded", stream)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("reserved request (stream=%t): %d %s", stream, resp.StatusCode, b)
		}
	}
	time.Sleep(1500 * time.Millisecond) // past a drain period
	if n := f.calls.Load(); n != 0 {
		t.Fatalf("reserved traffic made %d calls to the billing service", n)
	}
	if b, _ := os.ReadFile(auditLogPath()); !bytes.Contains(b, []byte(`"billing_mode":"reserved"`)) {
		t.Fatal("audit log has no billing_mode=reserved line")
	}
}

// TestBillingE2E_RigReconciliation runs traffic against an external billing
// service (the billing-mocks rig's centralgate-uas) and reconciles: every
// request the backend served appears once in the service's ledger, with the
// backend's exact output tokens. Set HIVENET_TEST_BILLING_URL to the UAS and
// HIVENET_TEST_BILLING_PRICE to its SPEND_PER_TOKEN; the tenant must be an
// integer id the rig knows (HIVENET_TEST_BILLING_USER, default 1001).
func TestBillingE2E_RigReconciliation(t *testing.T) {
	url := os.Getenv("HIVENET_TEST_BILLING_URL")
	if url == "" {
		t.Skip("HIVENET_TEST_BILLING_URL not set (point it at the billing-mocks centralgate-uas)")
	}
	user := envOr("HIVENET_TEST_BILLING_USER", "1001")
	var price float64
	if _, err := fmt.Sscanf(envOr("HIVENET_TEST_BILLING_PRICE", "1e-5"), "%g", &price); err != nil {
		t.Fatal(err)
	}
	const chunks, requests = 40, 30
	backend := slowStreamBackend(t, chunks, 2*time.Millisecond)
	baseURL := billedStack(t, url, price, backend, testKey{Token: "tok-rig", Owner: user, Name: "rig"})

	before := uasCounters(t, url)
	var served atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := chat(baseURL, "tok-rig", i%2 == 0)
			if err != nil {
				t.Errorf("request %d: %v", i, err)
				return
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK && !bytes.Contains(b, []byte("insufficient_credits")) {
				served.Add(1)
			} else {
				t.Errorf("request %d: %d %s", i, resp.StatusCode, b)
			}
		}(i)
	}
	wg.Wait()
	// streaming requests produce `chunks` output tokens, non-streaming 5
	wantTokens := float64(requests/2*chunks + requests/2*5)
	var got map[string]float64
	waitFor(t, 15*time.Second, "the service to record every request", func() bool {
		got = uasCounters(t, url)
		return got["uas_requests_inserted_total"]-before["uas_requests_inserted_total"] >= float64(served.Load())
	})
	if d := got["uas_requests_inserted_total"] - before["uas_requests_inserted_total"]; d != float64(served.Load()) {
		t.Fatalf("ledger rows %v, requests served %d", d, served.Load())
	}
	if d := got["uas_final_tokens_total"] - before["uas_final_tokens_total"]; d != wantTokens {
		t.Fatalf("ledger output tokens %v, backend produced %v", d, wantTokens)
	}
	if got["uas_ledger_errors_total"] != before["uas_ledger_errors_total"] {
		t.Fatal("the service reported ledger errors")
	}
	t.Logf("reconciled: %d requests, %v output tokens, ledger matches", served.Load(), wantTokens)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// uasCounters reads the rig UAS's uas_* counters.
func uasCounters(t *testing.T, url string) map[string]float64 {
	t.Helper()
	resp, err := http.Get(strings.TrimRight(url, "/") + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]float64{}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		var name string
		var v float64
		if _, err := fmt.Sscanf(sc.Text(), "%s %g", &name, &v); err == nil && strings.HasPrefix(name, "uas_") {
			out[name] = v
		}
	}
	return out
}
