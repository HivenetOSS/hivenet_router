// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"hivenet_router/internal/domain"
)

// streamOptions decodes the top-level stream_options of body.
func streamOptions(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var v struct {
		StreamOptions map[string]any `json:"stream_options"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, body)
	}
	return v.StreamOptions
}

// TestWithIncludeUsage covers every state stream_options can arrive in.
func TestWithIncludeUsage(t *testing.T) {
	for _, tc := range []struct {
		name, body  string
		wantChanged bool
		wantAsked   bool
		wantKeys    map[string]any // expected stream_options members, nil = unchanged body
	}{
		{"absent", `{"model":"m","stream":true,"messages":[]}`, true, false, map[string]any{"include_usage": true}},
		{"null", `{"model":"m","stream":true,"stream_options":null}`, true, false, map[string]any{"include_usage": true}},
		{"object without include_usage", `{"stream":true,"stream_options":{"x":1}}`, true, false, map[string]any{"x": float64(1), "include_usage": true}},
		{"include_usage false", `{"stream":true,"stream_options":{"include_usage":false,"y":"z"}}`, true, false, map[string]any{"include_usage": true, "y": "z"}},
		{"include_usage true", `{"stream":true,"stream_options":{"include_usage":true}}`, false, true, nil},
		{"string", `{"stream":true,"stream_options":"bad"}`, false, false, nil},
		{"number", `{"stream":true,"stream_options":3}`, false, false, nil},
		{"array", `{"stream":true,"stream_options":[1]}`, false, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := []byte(tc.body)
			orig := append([]byte(nil), in...)
			out, asked, err := withIncludeUsage(in)
			if err != nil {
				t.Fatalf("withIncludeUsage: %v", err)
			}
			if !bytes.Equal(in, orig) {
				t.Fatalf("input mutated: %s", in)
			}
			if asked != tc.wantAsked {
				t.Fatalf("clientAsked = %v, want %v", asked, tc.wantAsked)
			}
			if changed := !bytes.Equal(out, in); changed != tc.wantChanged {
				t.Fatalf("changed = %v, want %v (out %s)", changed, tc.wantChanged, out)
			}
			if tc.wantKeys == nil {
				return
			}
			got := streamOptions(t, out)
			if len(got) != len(tc.wantKeys) {
				t.Fatalf("stream_options = %v, want %v", got, tc.wantKeys)
			}
			for k, v := range tc.wantKeys {
				if got[k] != v {
					t.Fatalf("stream_options[%q] = %v, want %v", k, got[k], v)
				}
			}
			// The client's other fields are kept.
			var all map[string]json.RawMessage
			_ = json.Unmarshal(out, &all)
			var before map[string]json.RawMessage
			_ = json.Unmarshal(in, &before)
			for k, v := range before {
				if k == "stream_options" {
					continue
				}
				if !bytes.Equal(all[k], v) {
					t.Fatalf("member %q = %s, want %s", k, all[k], v)
				}
			}
		})
	}
}

// TestUpstreamBody_InjectsIncludeUsageOnStreamingChat: the body forwarded for a
// streaming chat request asks the backend for exact usage; every other request
// is forwarded as sent, and RawBytes is never modified.
func TestUpstreamBody_InjectsIncludeUsageOnStreamingChat(t *testing.T) {
	p := newTestProcessor(t)
	const raw = `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	for _, tc := range []struct {
		name       string
		capability string
		stream     bool
		path       string
		want       bool
	}{
		{"streaming chat", domain.CapabilityLLM, true, "", true},
		{"streaming chat, explicit path", domain.CapabilityLLM, true, "/v1/chat/completions", true},
		{"non-streaming chat", domain.CapabilityLLM, false, "", false},
		{"anthropic messages", domain.CapabilityLLM, true, "/v1/messages", false},
		{"legacy completions", domain.CapabilityLLM, true, "/v1/completions", false},
		{"embedding", domain.CapabilityEmbedding, true, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pending := newDrainPending()
			pending.Capability = tc.capability
			pending.Path = tc.path
			pending.Request.Stream = tc.stream
			pending.Request.RawBytes = []byte(raw)
			body, err := p.upstreamBody(pending, "vllm", forwardPathFor(pending))
			if err != nil {
				t.Fatal(err)
			}
			if string(pending.Request.RawBytes) != raw {
				t.Fatalf("RawBytes mutated: %s", pending.Request.RawBytes)
			}
			got := streamOptions(t, body)["include_usage"] == true
			if got != tc.want {
				t.Fatalf("include_usage injected = %v, want %v (body %s)", got, tc.want, body)
			}
			if !tc.want && string(body) != raw {
				t.Fatalf("body changed without injection: %s", body)
			}
		})
	}
}

// TestUsageChunkFilter: only the usage-only chunk the router asked for is
// hidden; everything else reaches the client unchanged.
func TestUsageChunkFilter(t *testing.T) {
	const usageOnly = `data: {"id":"c","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}` + "\n"
	for _, tc := range []struct {
		name string
		in   string
		drop bool
	}{
		{"content, usage absent", `data: {"choices":[{"delta":{"content":"a"}}]}` + "\n", false},
		{"content, usage null", `data: {"choices":[{"delta":{"content":"a"}}],"usage":null}` + "\n", false},
		{"finish_reason", `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n", false},
		{"usage-only", usageOnly, true},
		{"choices and usage", `data: {"choices":[{"delta":{"content":"z"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}` + "\n", false},
		{"done", "data: [DONE]\n", false},
		{"keepalive", "data: keepalive\n", false},
		{"comment", ": ping\n", false},
		{"blank", "\n", false},
		{"error event", `data: {"error":{"code":"x","message":"y"}}` + "\n", false},
		{"anthropic event line", "event: message_delta\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			f := &usageChunkFilter{w: &buf}
			n, err := f.Write([]byte(tc.in))
			if err != nil || n != len(tc.in) {
				t.Fatalf("Write = %d, %v", n, err)
			}
			want := tc.in
			if tc.drop {
				want = ""
			}
			if buf.String() != want {
				t.Fatalf("forwarded %q, want %q", buf.String(), want)
			}
		})
	}
	// A partial line is never judged, and a dropped line keeps the event
	// framing of what surrounds it.
	var buf bytes.Buffer
	f := &usageChunkFilter{w: &buf}
	stream := `data: {"choices":[{"delta":{"content":"a"}}]}` + "\n\n" + usageOnly + "\n" + "data: [DONE]\n\n"
	_, _ = f.Write([]byte(stream))
	want := `data: {"choices":[{"delta":{"content":"a"}}]}` + "\n\n" + "\n" + "data: [DONE]\n\n"
	if buf.String() != want {
		t.Fatalf("stream forwarded %q, want %q", buf.String(), want)
	}
}

// TestDrainStream_HidesInjectedUsageButBillsIt: the client that did not ask for
// usage never sees the usage-only chunk, the meter still bills from it; a
// client that asked sees it.
func TestDrainStream_HidesInjectedUsageButBillsIt(t *testing.T) {
	const stream = `data: {"choices":[{"delta":{"content":"hello"},"finish_reason":null}]}` + "\n\n" +
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n" +
		`data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}}` + "\n\n" +
		"data: [DONE]\n\n"
	for _, tc := range []struct {
		name, raw string
		visible   bool
	}{
		{"client did not ask", `{"model":"m","stream":true}`, false},
		{"client asked", `{"model":"m","stream":true,"stream_options":{"include_usage":true}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent := drainTestAgent(t)
			p := newTestProcessor(t)
			pending := newDrainPending()
			pending.Capability = domain.CapabilityLLM
			pending.Request.Stream = true
			pending.Request.RawBytes = []byte(tc.raw)
			pr, pw := io.Pipe()
			go p.drainStream(agent, pending, pw, newStreamingResponse(strings.NewReader(stream)), func() {}, newStreamMeter(pending),
				"EU-France", "vllm", "test-model", 5.0, func() { agent.DecrementLoad() })
			b, err := io.ReadAll(pr)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(b), `"usage":{"prompt_tokens":11`); got != tc.visible {
				t.Fatalf("usage chunk visible = %v, want %v; got %q", got, tc.visible, b)
			}
			if !strings.Contains(string(b), "data: [DONE]") || !strings.Contains(string(b), "hello") {
				t.Fatalf("content or [DONE] lost: %q", b)
			}
			if pending.StreamedPromptTokens.Load() != 11 || pending.StreamedCompletionTokens.Load() != 3 || !pending.StreamedCompletionExact.Load() {
				t.Fatalf("billed %d/%d exact=%v, want the backend's 11/3 exact",
					pending.StreamedPromptTokens.Load(), pending.StreamedCompletionTokens.Load(), pending.StreamedCompletionExact.Load())
			}
		})
	}
}

// TestDrainStream_NoUsageAuditPromptEqualsAdmission: without backend usage the
// stream audit reports the prompt estimate admission charged, not a second,
// different estimate (legacy floor(58/4)+4 = 18 against admission's 19).
func TestDrainStream_NoUsageAuditPromptEqualsAdmission(t *testing.T) {
	agent := drainTestAgent(t)
	p := newTestProcessor(t)
	pending := newDrainPending()
	content := strings.Repeat("x", 58)
	pending.Request = &domain.ChatRequest{Model: "m", Messages: []domain.ChatCompletionMessage{{Role: "user", Content: content}}}
	pending.EstimatedInputTokens = 19 // ceil(58/3.2), what admission charged
	body := `data: {"choices":[{"delta":{"content":"hi"},"finish_reason":"stop"}]}` + "\n\n" + "data: [DONE]\n\n"
	pr, pw := io.Pipe()
	go p.drainStream(agent, pending, pw, newStreamingResponse(strings.NewReader(body)), func() {}, newStreamMeter(pending),
		"EU-France", "vllm", "test-model", 5.0, func() { agent.DecrementLoad() })
	if _, err := io.ReadAll(pr); err != nil {
		t.Fatal(err)
	}
	if got := pending.StreamedPromptTokens.Load(); got != 19 {
		t.Fatalf("audit prompt tokens = %d, want the admission estimate 19", got)
	}
}

// TestDrainStream_NoUsageCompletionUsesCalibratedRatio: QA's 19,268-byte
// digit-heavy stream without usage was billed floor(bytes/4)+4 = 4,821 tokens;
// the calibrated cold ratio gives ceil(19268/3.2) = 6,022.
func TestDrainStream_NoUsageCompletionUsesCalibratedRatio(t *testing.T) {
	agent := drainTestAgent(t)
	p := newTestProcessor(t)
	pending := newDrainPending()
	var sb strings.Builder
	const total = 19268
	digits := "0123456789"
	for written := 0; written < total; {
		n := min(100, total-written)
		chunk := strings.Repeat(digits, 10)[:n]
		sb.WriteString(`data: {"choices":[{"delta":{"content":"` + chunk + `"},"finish_reason":null}]}` + "\n\n")
		written += n
	}
	sb.WriteString(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n" + "data: [DONE]\n\n")
	pr, pw := io.Pipe()
	go p.drainStream(agent, pending, pw, newStreamingResponse(strings.NewReader(sb.String())), func() {}, newStreamMeter(pending),
		"EU-France", "vllm", "test-model", 5.0, func() { agent.DecrementLoad() })
	if _, err := io.ReadAll(pr); err != nil {
		t.Fatal(err)
	}
	got := pending.StreamedCompletionTokens.Load()
	if got == 4821 {
		t.Fatalf("completion = 4821: the legacy floor(bytes/4)+4 estimate")
	}
	if got != 6022 {
		t.Fatalf("completion = %d, want ceil(19268/3.2) = 6022", got)
	}
}
