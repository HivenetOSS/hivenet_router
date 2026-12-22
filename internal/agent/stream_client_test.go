// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
)

func readAll(c *http.Client, url string) error {
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	return err
}

// A stream that keeps flowing past HTTPTimeout is not cut by the deadline client;
// the same stream through the total-timeout client is (the control).
func TestDeadlineClientDoesNotCapAFlowingStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl := w.(http.Flusher)
		for i := 0; i < 6; i++ {
			_, _ = io.WriteString(w, "data: x\n\n")
			fl.Flush()
			time.Sleep(100 * time.Millisecond)
		}
	}))
	defer srv.Close()
	cfg := &config.AgentConfig{HTTPTimeout: 300 * time.Millisecond, BackendURL: srv.URL}
	if err := readAll(newDeadlineClient(cfg), srv.URL); err != nil {
		t.Fatalf("deadline client cut a flowing stream: %v", err)
	}
	if err := readAll(&http.Client{Timeout: cfg.HTTPTimeout}, srv.URL); err == nil {
		t.Fatal("control: the total-timeout client should have cut the 600ms stream")
	}
}

// A non-streaming response that takes longer than HTTPTimeout to produce its first
// byte is allowed under the router's deadline (the router retries a 503 on another
// agent, so cutting it here would repeat a long generation).
func TestDeadlineClientAllowsASlowNonStreamingResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		_, _ = io.WriteString(w, "{}")
	}))
	defer srv.Close()
	cfg := &config.AgentConfig{HTTPTimeout: 200 * time.Millisecond, BackendURL: srv.URL}
	if err := readAll(newDeadlineClient(cfg), srv.URL); err != nil {
		t.Fatalf("deadline client cut a slow non-streaming response: %v", err)
	}
	if err := readAll(&http.Client{Timeout: cfg.HTTPTimeout}, srv.URL); err == nil {
		t.Fatal("control: the total-timeout client should have cut it")
	}
}

// A backend that sends its headers and then goes silent is cut after HTTPTimeout,
// not held until the router's deadline.
func TestDeadlineClientCutsASilentBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	cfg := &config.AgentConfig{HTTPTimeout: 200 * time.Millisecond, BackendURL: srv.URL}
	start := time.Now()
	if err := readAll(newDeadlineClient(cfg), srv.URL); err == nil {
		t.Fatal("expected the silent body to be cut")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %v, want about the 200ms idle timeout", d)
	}
}

// Only a request the router bounded with its deadline uses the deadline client.
func TestClientForFollowsTheRouterDeadline(t *testing.T) {
	cfg := &config.AgentConfig{HTTPTimeout: time.Second}
	a := &Agent{cfg: cfg, httpClient: &http.Client{Timeout: time.Second}, deadlineClient: newDeadlineClient(cfg)}

	plain := httptest.NewRequest("POST", "/v1/messages", nil)
	if got := a.clientFor(plain.Context()); got != a.httpClient {
		t.Fatal("a request with no router deadline must keep the total-timeout client")
	}
	withHeader := httptest.NewRequest("POST", "/v1/messages", nil)
	withHeader.Header.Set(domain.HeaderTimeout, strconv.Itoa(60000))
	tracked, done := a.track(withHeader)
	defer done()
	if got := a.clientFor(tracked.Context()); got != a.deadlineClient {
		t.Fatal("a request carrying the router deadline must use the deadline client")
	}
	if _, ok := tracked.Context().Deadline(); !ok {
		t.Fatal("track must bound the request with the router's deadline")
	}
	if got := (&Agent{httpClient: a.httpClient}).clientFor(context.Background()); got != a.httpClient {
		t.Fatal("an agent with no deadline client falls back to httpClient")
	}
}

// The generic passthrough (the /v1/messages path) must stream past HTTPTimeout
// under the router's deadline, which is the path the first version missed.
func TestProxyToBackendStreamsPastHTTPTimeout(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		for i := 0; i < 6; i++ {
			_, _ = io.WriteString(w, "data: x\n\n")
			fl.Flush()
			time.Sleep(100 * time.Millisecond)
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	cfg := &config.AgentConfig{HTTPTimeout: 300 * time.Millisecond, BackendURL: backend.URL, StreamWriteIdleTimeout: time.Second}
	a := &Agent{cfg: cfg, httpClient: &http.Client{Timeout: cfg.HTTPTimeout}, deadlineClient: newDeadlineClient(cfg)}

	run := func(withDeadline bool) string {
		req := httptest.NewRequest("POST", "/v1/messages", nil)
		if withDeadline {
			req.Header.Set(domain.HeaderTimeout, "60000")
		}
		req, done := a.track(req)
		defer done()
		rec := httptest.NewRecorder()
		a.proxyToBackend(rec, req, "/v1/messages")
		return rec.Body.String()
	}
	if got := run(true); got == "" || got[len(got)-len("data: [DONE]\n\n"):] != "data: [DONE]\n\n" {
		t.Fatalf("stream under the router deadline was cut: %q", got)
	}
	if got := run(false); len(got) >= len("data: x\n\n")*6 {
		t.Fatalf("control: without a router deadline the 300ms cap should cut the stream, got %q", got)
	}
}
