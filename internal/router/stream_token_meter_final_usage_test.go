// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"strings"
	"testing"

	"hivenet_router/internal/domain"
)

// A /v1/messages stream cut after message_start has an exact prompt but no
// closing usage: the completion is the estimate from the text delivered, never
// message_start's placeholder, and it is not exact.
func TestMeterAnthropicCutAfterMessageStartUsesEstimate(t *testing.T) {
	text := strings.Repeat("abcd", 50) // 200 bytes = 50 tokens
	stream := anthropicEvents(
		`{"type":"message_start","message":{"usage":{"input_tokens":10,"output_tokens":1}}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"`+text+`"}}`,
	)
	m := NewSSETokenMeter()
	_, _ = m.Write([]byte(stream))
	m.Flush()
	prompt, completion := m.Tokens(&domain.ChatRequest{})
	if prompt != 10 || !m.HaveUsage() {
		t.Fatalf("prompt %d haveUsage %v, want the exact 10", prompt, m.HaveUsage())
	}
	if completion < 40 {
		t.Fatalf("completion = %d, want the estimate from the delivered text (~50)", completion)
	}
	if m.CompletionExact() {
		t.Fatal("a stream cut before its closing usage must not be exact")
	}
}

// With the closing message_delta the backend's count wins and is exact.
func TestMeterAnthropicCompleteStreamIsExact(t *testing.T) {
	stream := anthropicEvents(
		`{"type":"message_start","message":{"usage":{"input_tokens":10,"output_tokens":1}}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":42}}`,
		`{"type":"message_stop"}`,
	)
	m := NewSSETokenMeter()
	_, _ = m.Write([]byte(stream))
	m.Flush()
	if _, completion := m.Tokens(&domain.ChatRequest{}); completion != 42 || !m.CompletionExact() {
		t.Fatalf("completion %d exact %v, want the backend's 42, exact", completion, m.CompletionExact())
	}
}

func TestMeterEmptyBody(t *testing.T) {
	m := NewSSETokenMeter()
	if !m.Empty() {
		t.Fatal("a fresh meter has seen no bytes")
	}
	_, _ = m.Write([]byte(": keepalive\n"))
	if m.Empty() {
		t.Fatal("bytes were written")
	}
}
