// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logging

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"go.uber.org/zap"
)

// TestZapSinkRoutesThroughBoundedWriter pins the go-log path: go-log has no
// injectable writer, so its Config.URL resolves through the registered zap
// sink, which forwards to the bounded writer. A write through zap.Open must
// reach the underlying sink through the bounded drain.
func TestZapSinkRoutesThroughBoundedWriter(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	w := NewBounded(&syncWriter{mu: &mu, buf: &buf}, 16)
	url := RegisterZapSink(w)
	if url != ZapSinkURL {
		t.Fatalf("RegisterZapSink = %q, want %q", url, ZapSinkURL)
	}

	ws, closeFn, err := zap.Open(url)
	if err != nil {
		t.Fatalf("zap.Open(%q): %v", url, err)
	}
	defer closeFn()
	if _, err := ws.Write([]byte("go-log through bounded\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	w.Sync()
	mu.Lock()
	got := buf.String()
	mu.Unlock()
	if !strings.Contains(got, "go-log through bounded") {
		t.Fatalf("underlying sink did not receive the go-log line through the bounded writer: %q", got)
	}
}
