// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"io"
	"strings"
	"sync"
	"testing"

	"hivenet_router/internal/domain"
)

// recordingMeter is a domain.UsageMeter that records progress and can be cut.
type recordingMeter struct {
	mu       sync.Mutex
	progress []int
	cut      string
}

var _ domain.UsageMeter = (*recordingMeter)(nil)

func (m *recordingMeter) Bind(context.CancelFunc) {}
func (m *recordingMeter) Progress(n int) {
	m.mu.Lock()
	m.progress = append(m.progress, n)
	m.mu.Unlock()
}
func (m *recordingMeter) Cut() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cut
}

// TestDrainStream_BillingCutWritesBillingFrame: a stream billing stopped
// (the agent call cancelled, so the body fails) ends with the billing frame,
// not stream_truncated, and is not counted as a truncation.
func TestDrainStream_BillingCutWritesBillingFrame(t *testing.T) {
	for _, tc := range []struct{ path, want string }{
		{"", `"code":"insufficient_credits"`},
		{"/v1/messages", `"type":"billing_error"`},
	} {
		agent := drainTestAgent(t)
		p := newTestProcessor(t)
		pending := newDrainPending()
		pending.Path = tc.path
		pending.Usage = &recordingMeter{cut: "no_credits"}
		body := &failingReader{
			data: "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
			fail: context.Canceled,
		}
		pr, pw := io.Pipe()
		go p.drainStream(agent, pending, pw, newStreamingResponse(body), func() {}, NewSSETokenMeter(),
			"EU-France", "vllm", "test-model", 5.0, func() { agent.DecrementLoad() })
		b, err := io.ReadAll(pr)
		if err != nil {
			t.Fatal(err)
		}
		out := string(b)
		if !strings.Contains(out, tc.want) || !strings.Contains(out, "no_credits") {
			t.Fatalf("path %q: no billing frame; got %q", tc.path, out)
		}
		if strings.Contains(out, truncatedFrameMarker) {
			t.Fatalf("path %q: billing cut reported as truncation; got %q", tc.path, out)
		}
		if got := counterTotal(t, p.metrics, "hivenet_stream_truncated_total"); got != 0 {
			t.Fatalf("stream_truncated_total = %v, want 0 for a billing cut", got)
		}
	}
}

// TestContentObserver_ReportsProgress: streamed content reaches the billing
// meter as a growing token estimate (~4 bytes per token).
func TestContentObserver_ReportsProgress(t *testing.T) {
	m := &recordingMeter{}
	pending := newDrainPending()
	pending.Usage = m
	obs := contentObserver(pending)
	if obs == nil {
		t.Fatal("no observer with a billing meter")
	}
	obs("abc")      // 3 bytes: 0 tokens
	obs("defgh")    // 8 bytes: 2
	obs("ijklmnop") // 16 bytes: 4
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.progress) != 2 || m.progress[0] != 2 || m.progress[1] != 4 {
		t.Fatalf("progress = %v, want [2 4]", m.progress)
	}
	if contentObserver(newDrainPending()) != nil {
		t.Fatal("observer set with neither a reservation nor a meter")
	}
}
