// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// A stream that keeps flowing past HTTPTimeout must not be cut by the client;
// the same stream through the total-timeout client is (the control).
func TestStreamClientHasNoTotalTimeout(t *testing.T) {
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

	read := func(c *http.Client) error {
		resp, err := c.Get(srv.URL)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	if err := read(newStreamClient(cfg)); err != nil {
		t.Fatalf("stream client cut a flowing stream: %v", err)
	}
	if err := read(&http.Client{Timeout: cfg.HTTPTimeout}); err == nil {
		t.Fatal("control: the total-timeout client should have cut the 600ms stream")
	}
}

// A backend that does not start answering within HTTPTimeout still fails.
func TestStreamClientBoundsTheWaitForFirstByte(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(600 * time.Millisecond)
	}))
	defer srv.Close()
	cfg := &config.AgentConfig{HTTPTimeout: 200 * time.Millisecond, BackendURL: srv.URL}
	start := time.Now()
	if resp, err := newStreamClient(cfg).Get(srv.URL); err == nil {
		resp.Body.Close()
		t.Fatal("expected a header timeout")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("took %v, want about the 200ms header timeout", time.Since(start))
	}
}
