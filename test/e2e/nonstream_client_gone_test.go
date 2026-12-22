// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBillingE2E_NonStreamingClientGoneIsNotBilled: a non-streaming client that
// leaves while its completion is generating stops the backend request
// immediately and pays nothing (aborted/client_gone, exact 0/0).
func TestBillingE2E_NonStreamingClientGoneIsNotBilled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e6, "subscribers": 1, "version": 1,
		"prices": map[string]any{"*": map[string]float64{"output": 1}}, "prices_version": 1}

	var once sync.Once
	started := make(chan struct{})
	var calls, cancelled, completed atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.ReadAll(r.Body)
		once.Do(func() { close(started) })
		select {
		case <-r.Context().Done():
			cancelled.Add(1)
			return
		case <-time.After(2 * time.Second):
			completed.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"x","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}`, stubModel)
	})
	backend := httptest.NewServer(mux)
	t.Cleanup(backend.Close)

	baseURL := billedStack(t, f.srv.URL, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(fmt.Sprintf(
		`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":false}`, stubModel))))
	req.Header.Set("Authorization", "Bearer tok-acme")
	req.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("backend did not receive request")
	}
	cancel()
	<-done

	waitFor(t, 10*time.Second, "non-streaming client_gone final", func() bool {
		for _, r := range f.finals() {
			if r["user_id"] == "acme" {
				return r["outcome"] == "aborted" && r["reason"] == "client_gone"
			}
		}
		return false
	})
	for _, r := range f.finals() {
		if r["user_id"] != "acme" {
			continue
		}
		if r["input_tokens"].(float64) != 0 || r["output_tokens"].(float64) != 0 {
			t.Fatalf("final billed tokens for a response the client never received: %v", r)
		}
		if r["exact"] != true {
			t.Fatalf("final not marked exact zero: %v", r)
		}
	}
	waitFor(t, 5*time.Second, "backend request cancelled", func() bool { return cancelled.Load() == 1 })
	if completed.Load() != 0 {
		t.Fatal("backend generation completed after the client left")
	}
	if calls.Load() != 1 {
		t.Fatalf("backend received %d requests, want 1 (no retry after client left)", calls.Load())
	}
}
