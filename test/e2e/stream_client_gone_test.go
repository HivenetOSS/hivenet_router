// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestE2E_StreamingClientsLeavingReleaseTheBackend: streaming clients that
// cancel at jittered moments, including around the arrival of the agent's
// headers, all free their backend request through the cancellation-aware
// transport. It covers the cancel-during-stream path end to end; the race
// where nobody reads the stream is pinned by TestCloseOnRequestDone_*.
func TestE2E_StreamingClientsLeavingReleaseTheBackend(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	f := newFakeBilling(t)
	f.users["acme"] = map[string]any{"user_id": "acme", "authorized": true, "amount": 1e9, "subscribers": 1, "version": 1,
		"prices": map[string]any{"*": map[string]float64{"output": 1}}, "prices_version": 1}

	var active, started atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		started.Add(1)
		active.Add(1)
		defer active.Add(-1)
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		fl.Flush() // headers go out at once: the cancel races their arrival
		for i := 0; ; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
			fmt.Fprintf(w, `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":%q,"choices":[{"index":0,"delta":{"content":"abcd"},"finish_reason":null}]}`+"\n\n", stubModel)
			fl.Flush()
		}
	})
	backend := httptest.NewServer(mux)
	t.Cleanup(backend.Close)

	baseURL := billedStack(t, f.srv.URL, backend, testKey{Token: "tok-acme", Owner: "acme", Name: "k"})

	const n = 40
	rng := rand.New(rand.NewSource(1))
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		delay := time.Duration(rng.Intn(60)) * time.Millisecond
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			time.AfterFunc(delay, cancel)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(fmt.Sprintf(
				`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":true,"stream_options":{"include_usage":true}}`, stubModel))))
			req.Header.Set("Authorization", "Bearer tok-acme")
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()

	waitFor(t, 10*time.Second, "every backend request released after its client left", func() bool {
		return active.Load() == 0
	})
	if started.Load() == 0 {
		t.Fatal("no request reached the backend: the test exercised nothing")
	}
}
