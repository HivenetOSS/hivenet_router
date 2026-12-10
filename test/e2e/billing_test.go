// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"bytes"
	"context"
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

// The billing end-to-end tests run a real router and agent against an
// in-process fake billing service, to check what the router sends and what a
// stop mid-stream does to a client.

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
		var b struct {
			Records []map[string]any `json:"records"`
		}
		_ = json.NewDecoder(r.Body).Decode(&b)
		f.mu.Lock()
		for _, rec := range b.Records {
			if hb, _ := rec["heartbeat"].(bool); hb {
				continue // the router's liveness, not a call about a user
			}
			f.calls.Add(1)
			f.usage = append(f.usage, rec)
		}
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
func billedStack(t *testing.T, billingURL string, backend *httptest.Server, keys ...testKey) string {
	t.Helper()
	auth := writeAuthYAML(keys...)
	baseURL, cfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: "admin-key-billing-e2e", Mutate: func(c *config.Config) {
		c.BillingMode = config.BillingModeCentralGate
		c.BillingURLs = []string{billingURL}
		c.BillingInsecure = true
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
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e6, "subscribers": 1, "version": 1,
		"prices": map[string]any{"*": map[string]float64{"output": 1}}}
	backend := slowStreamBackend(t, 200, 20*time.Millisecond) // ~4 s
	baseURL := billedStack(t, f.srv.URL, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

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
			f.push <- `{"user_id":"acme","event":"block","authorized":false,"reason":"no_credits","cut":true,"amount":0,"subscribers":1,"version":2,"prices":{"*":{"input":0,"output":1}}}`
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
		c.BillingInsecure = true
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

// TestBillingE2E_ClientGoneIsBilledForWhatItReceived: a client that stops a
// stream mid-way pays for the tokens it received (aborted/client_gone), not
// 0, and the request is not recorded as a broken backend (interrupted).
func TestBillingE2E_ClientGoneIsBilledForWhatItReceived(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e6, "subscribers": 1, "version": 1,
		"prices": map[string]any{"*": map[string]float64{"output": 1}}, "prices_version": 1}
	backend := slowStreamBackend(t, 200, 20*time.Millisecond)
	baseURL := billedStack(t, f.srv.URL, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(fmt.Sprintf(
			`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":true,"stream_options":{"include_usage":true}}`, stubModel))))
		req.Header.Set("Authorization", "Bearer tok-acme")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(resp.Body)
		for chunks := 0; chunks < 30 && sc.Scan(); {
			if strings.HasPrefix(sc.Text(), "data: {") {
				chunks++
			}
		}
		cancel()
		resp.Body.Close()
	}

	waitFor(t, 10*time.Second, "three client_gone finals", func() bool {
		n := 0
		for _, r := range f.finals() {
			if r["user_id"] != "acme" {
				continue
			}
			if r["outcome"] != "aborted" || r["reason"] != "client_gone" || r["output_tokens"].(float64) < 30 {
				t.Fatalf("final = %v, want aborted/client_gone with >= 30 output tokens", r)
			}
			n++
		}
		return n == 3
	})
}

// brokenStreamBackend streams `chunks` chunks and then drops the connection
// without a terminal event: a backend that breaks mid-generation.
func brokenStreamBackend(t *testing.T, chunks int) *httptest.Server {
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
			fmt.Fprintf(w, `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":%q,"choices":[{"index":0,"delta":{"content":"abcd"},"finish_reason":null}]}`+"\n\n", stubModel)
			fl.Flush()
			time.Sleep(5 * time.Millisecond)
		}
		// no finish_reason, no [DONE]: drop the connection
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// TestBillingE2E_BrokenBackendStreamIsNotBilled: a backend that breaks mid-
// stream is a platform failure (interrupted, not billed) even when the client
// closes the moment it reads the router's error frame.
func TestBillingE2E_BrokenBackendStreamIsNotBilled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e6, "subscribers": 1, "version": 1,
		"prices": map[string]any{"*": map[string]float64{"output": 1}}, "prices_version": 1}
	backend := brokenStreamBackend(t, 10)
	baseURL := billedStack(t, f.srv.URL, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

	const runs = 10
	for i := 0; i < runs; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(fmt.Sprintf(
			`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":true,"stream_options":{"include_usage":true}}`, stubModel))))
		req.Header.Set("Authorization", "Bearer tok-acme")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "stream_truncated") || strings.Contains(sc.Text(), "error") {
				break // close as soon as the error frame is read
			}
		}
		cancel()
		resp.Body.Close()
	}

	waitFor(t, 10*time.Second, "all finals", func() bool {
		n := 0
		for _, r := range f.finals() {
			if r["user_id"] != "acme" {
				continue
			}
			if r["outcome"] != "interrupted" {
				t.Fatalf("final = %v, want interrupted (a broken backend stream is not billed)", r)
			}
			n++
		}
		return n == runs
	})
}
