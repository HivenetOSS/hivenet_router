// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package router_test contains black-box tests for the streaming token meter,
// which estimates per-stream token usage from a copy of the SSE response so the
// processor can do post-hoc budget accounting without disturbing the byte-exact
// stream forwarded to the client.
package router_test

import (
	"strings"
	"testing"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/router"
)

// reqWithPrompt builds a minimal chat request whose messages estimate to a
// non-zero prompt token count.
func reqWithPrompt() *domain.ChatRequest {
	return &domain.ChatRequest{
		Model: "test-model",
		Messages: []domain.ChatCompletionMessage{
			{Role: "user", Content: "hello world, please write a short greeting"},
		},
	}
}

// TestMeter_EstimatesFromDeltas verifies that, when the backend does not emit a
// usage object, the meter estimates completion tokens from the accumulated delta
// text and prompt tokens from the request messages.
func TestMeter_EstimatesFromDeltas(t *testing.T) {
	m := router.NewSSETokenMeter()
	chunks := []string{
		`data: {"choices":[{"delta":{"content":"Hello"}}]}` + "\n\n",
		`data: {"choices":[{"delta":{"content":" there, friend"}}]}` + "\n\n",
		"data: [DONE]\n\n",
	}
	for _, c := range chunks {
		if _, err := m.Write([]byte(c)); err != nil {
			t.Fatalf("Write returned error: %v", err)
		}
	}

	prompt, completion := m.Tokens(reqWithPrompt())
	if completion <= 0 {
		t.Errorf("expected completion tokens estimated from deltas > 0, got %d", completion)
	}
	if prompt <= 0 {
		t.Errorf("expected prompt tokens estimated from messages > 0, got %d", prompt)
	}
}

// TestMeter_PrefersExactUsage verifies that an explicit usage object (emitted
// when the request set stream_options.include_usage) takes precedence over the
// text estimate, regardless of the request passed to Tokens.
func TestMeter_PrefersExactUsage(t *testing.T) {
	m := router.NewSSETokenMeter()
	stream := `data: {"choices":[{"delta":{"content":"Hi"}}]}` + "\n\n" +
		`data: {"choices":[],"usage":{"prompt_tokens":42,"completion_tokens":7}}` + "\n\n" +
		"data: [DONE]\n\n"
	if _, err := m.Write([]byte(stream)); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}

	// Pass nil to prove the exact usage is used, not the request estimate.
	prompt, completion := m.Tokens(nil)
	if prompt != 42 {
		t.Errorf("expected exact prompt_tokens 42, got %d", prompt)
	}
	if completion != 7 {
		t.Errorf("expected exact completion_tokens 7, got %d", completion)
	}
}

// TestMeter_ContentObserverFiresPerChunk verifies the growth hook: the content
// observer is invoked with each delta as it is parsed, so the occupancy budget
// can grow an undeclared request live rather than only at end-of-stream.
func TestMeter_ContentObserverFiresPerChunk(t *testing.T) {
	m := router.NewSSETokenMeter()
	var deltas []string
	m.SetContentObserver(func(d string) { deltas = append(deltas, d) })

	chunks := []string{
		`data: {"choices":[{"delta":{"content":"Hello"}}]}` + "\n\n",
		`data: {"choices":[{"delta":{"content":" there"}}]}` + "\n\n",
		`data: {"choices":[{"delta":{}}]}` + "\n\n", // no content → no callback
		"data: [DONE]\n\n",
	}
	for _, c := range chunks {
		if _, err := m.Write([]byte(c)); err != nil {
			t.Fatalf("Write returned error: %v", err)
		}
	}

	want := []string{"Hello", " there"}
	if len(deltas) != len(want) {
		t.Fatalf("observer must fire once per content delta; got %d calls %v, want %v", len(deltas), deltas, want)
	}
	for i := range want {
		if deltas[i] != want[i] {
			t.Errorf("delta %d = %q, want %q", i, deltas[i], want[i])
		}
	}
}

// countingReservation records the total tokens grown, for the growth-observer test.
type countingReservation struct{ grown int }

func (c *countingReservation) Grow(tokens int) { c.grown += tokens }
func (c *countingReservation) Adjust(int)      {}
func (c *countingReservation) Release()        {}

// TestGrowthObserver_ChargesFloorOfCumulativeBytes verifies growth charges the
// calibrated estimate of the cumulative bytes across many small deltas, not the
// sum of per-chunk estimates.
func TestGrowthObserver_ChargesFloorOfCumulativeBytes(t *testing.T) {
	res := &countingReservation{}
	obs := router.NewGrowthObserver(res, 0)

	// 100 deltas of 3 bytes each = 300 bytes; cumulative ceil(300/3.2) = 94
	// at the cold-start ratio (the legacy floor(300/4) was 75).
	for i := 0; i < 100; i++ {
		obs("abc")
	}
	if res.grown != 94 {
		t.Errorf("cumulative growth must be ceil(300/3.2)=94, got %d", res.grown)
	}
}

// TestGrowthObserver_LearnedRatioFlooredAtLegacy: a ratio learned from prose
// below 1/4 never grows a reservation slower than the legacy estimate.
func TestGrowthObserver_LearnedRatioFlooredAtLegacy(t *testing.T) {
	res := &countingReservation{}
	router.NewGrowthObserver(res, 0.1)(string(make([]byte, 400)))
	if res.grown != 100 {
		t.Errorf("growth at a 0.1 ratio = %d, want the 1/4 floor: 100", res.grown)
	}
}

// TestMeter_NoUsageDigitStreamUsesCalibratedRatio: the HAI-758 stream, 19,268
// bytes of digits with no usage object, was billed floor(19268/4)+4 = 4,821
// tokens; the calibrated estimator gives ceil(19268/3.2) = 6,022.
func TestMeter_NoUsageDigitStreamUsesCalibratedRatio(t *testing.T) {
	m := router.NewSSETokenMeter()
	const total = 19268
	for written := 0; written < total; {
		n := min(100, total-written)
		chunk := strings.Repeat("0123456789", 10)[:n]
		_, _ = m.Write([]byte(`data: {"choices":[{"delta":{"content":"` + chunk + `"}}]}` + "\n\n"))
		written += n
	}
	_, _ = m.Write([]byte("data: [DONE]\n\n"))
	_, completion := m.Tokens(reqWithPrompt())
	if completion == 4821 {
		t.Fatal("completion = 4821: the legacy floor(bytes/4)+4 estimate")
	}
	if completion != 6022 {
		t.Fatalf("completion = %d, want ceil(19268/3.2) = 6022", completion)
	}
}

// TestMeter_NoUsagePromptIsAdmissionEstimate: the prompt of a stream without
// usage is the estimate admission charged; without one (0) it falls back to
// the request messages, and a nil request does not panic.
func TestMeter_NoUsagePromptIsAdmissionEstimate(t *testing.T) {
	m := router.NewSSETokenMeter()
	m.SetEstimates(19, 0)
	_, _ = m.Write([]byte("data: [DONE]\n\n"))
	if p, _ := m.Tokens(reqWithPrompt()); p != 19 {
		t.Fatalf("prompt = %d, want the admission estimate 19", p)
	}
	fallback := router.NewSSETokenMeter()
	want := domain.EstimateTokens(domain.GetMessageSlice(reqWithPrompt().Messages))
	if p, _ := fallback.Tokens(reqWithPrompt()); p != want {
		t.Fatalf("prompt without an admission estimate = %d, want %d", p, want)
	}
	if p, _ := fallback.Tokens(nil); p != 0 {
		t.Fatalf("prompt with a nil request = %d, want 0", p)
	}
}

// TestMeter_HaveUsage verifies the exactness signal the handler uses to decide
// whether to feed a streaming prompt count into the learned estimator.
func TestMeter_HaveUsage(t *testing.T) {
	withUsage := router.NewSSETokenMeter()
	if _, err := withUsage.Write([]byte(`data: {"choices":[],"usage":{"prompt_tokens":42,"completion_tokens":7}}` + "\n\n")); err != nil {
		t.Fatal(err)
	}
	if !withUsage.HaveUsage() {
		t.Error("HaveUsage must be true after a backend usage chunk")
	}

	noUsage := router.NewSSETokenMeter()
	if _, err := noUsage.Write([]byte(`data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n")); err != nil {
		t.Fatal(err)
	}
	if noUsage.HaveUsage() {
		t.Error("HaveUsage must be false when the stream carried no usage object")
	}
}

// TestMeter_HandlesSplitWrites verifies that an SSE event split across multiple
// Write calls (as happens with TCP/stream chunking) is still parsed once the
// terminating newline arrives.
func TestMeter_HandlesSplitWrites(t *testing.T) {
	m := router.NewSSETokenMeter()
	// Split mid-JSON, before the newline that completes the event.
	if _, err := m.Write([]byte(`data: {"choices":[{"delta":{"con`)); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	if _, err := m.Write([]byte(`tent":"assembled across writes"}}]}` + "\n\n")); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}

	_, completion := m.Tokens(reqWithPrompt())
	if completion <= 0 {
		t.Errorf("expected the split event to be parsed and counted, got completion=%d", completion)
	}
}

// TestMeter_ParsesAnthropicEvents verifies the meter reads the Anthropic
// /v1/messages SSE dialect: exact input_tokens from message_start, cumulative
// output_tokens from message_delta, and streamed text from content_block_delta
// — so Anthropic streams get exact usage (metering, OTPM, estimator learning)
// instead of silently falling back to estimation.
func TestMeter_ParsesAnthropicEvents(t *testing.T) {
	m := router.NewSSETokenMeter()
	var streamed string
	m.SetContentObserver(func(delta string) { streamed += delta })

	chunks := []string{
		"event: message_start\n",
		`data: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":42,"output_tokens":1}}}` + "\n\n",
		"event: content_block_delta\n",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}` + "\n\n",
		"event: content_block_delta\n",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}` + "\n\n",
		"event: message_delta\n",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}` + "\n\n",
	}
	for _, c := range chunks {
		if _, err := m.Write([]byte(c)); err != nil {
			t.Fatalf("Write returned error: %v", err)
		}
	}

	if !m.HaveUsage() {
		t.Fatal("Anthropic message_start must mark usage as exact")
	}
	prompt, completion := m.Tokens(nil)
	if prompt != 42 {
		t.Errorf("prompt = %d, want 42 (message_start input_tokens)", prompt)
	}
	if completion != 9 {
		t.Errorf("completion = %d, want 9 (final message_delta output_tokens)", completion)
	}
	if streamed != "Hello world" {
		t.Errorf("content observer saw %q, want %q", streamed, "Hello world")
	}
}

// TestMeter_TerminalMarkers pins the stream-completion flags drainStream uses
// to detect truncation: which events count as "a stream was seen" and which
// as its terminal marker, in both dialects.
func TestMeter_TerminalMarkers(t *testing.T) {
	cases := []struct {
		name         string
		stream       string
		wantEvents   bool
		wantTerminal bool
	}{
		{
			name:       "openai delta with null finish_reason is not terminal",
			stream:     `data: {"choices":[{"delta":{"content":"hi"},"finish_reason":null}]}` + "\n\n",
			wantEvents: true,
		},
		{
			name:       "openai empty finish_reason is not terminal",
			stream:     `data: {"choices":[{"delta":{"content":"hi"},"finish_reason":""}]}` + "\n\n",
			wantEvents: true,
		},
		{
			name:         "openai finish_reason is terminal",
			stream:       `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			wantEvents:   true,
			wantTerminal: true,
		},
		{
			name:         "openai [DONE] is terminal",
			stream:       "data: [DONE]\n\n",
			wantEvents:   true,
			wantTerminal: true,
		},
		{
			name: "anthropic without message_stop is not terminal",
			stream: "event: message_start\n" +
				`data: {"type":"message_start","message":{"usage":{"input_tokens":3}}}` + "\n\n" +
				"event: message_delta\n" +
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}` + "\n\n",
			wantEvents: true,
		},
		{
			name:         "anthropic message_stop is terminal",
			stream:       "event: message_stop\n" + `data: {"type":"message_stop"}` + "\n\n",
			wantEvents:   true,
			wantTerminal: true,
		},
		{
			name:         "anthropic error event is terminal",
			stream:       "event: error\n" + `data: {"type":"error","error":{"type":"overloaded_error","message":"busy"}}` + "\n\n",
			wantEvents:   true,
			wantTerminal: true,
		},
		{
			name:   "keepalives and comments are not events",
			stream: ": ping\n\ndata: keepalive\n\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := router.NewSSETokenMeter()
			if _, err := m.Write([]byte(tc.stream)); err != nil {
				t.Fatalf("Write returned error: %v", err)
			}
			m.Flush()
			if got := m.SawEvents(); got != tc.wantEvents {
				t.Errorf("SawEvents() = %v, want %v", got, tc.wantEvents)
			}
			if got := m.SawTerminal(); got != tc.wantTerminal {
				t.Errorf("SawTerminal() = %v, want %v", got, tc.wantTerminal)
			}
		})
	}
}

// TestMeter_FlushParsesUnterminatedFinalLine verifies a final line without a
// trailing newline is parsed only once Flush is called at end of stream.
func TestMeter_FlushParsesUnterminatedFinalLine(t *testing.T) {
	m := router.NewSSETokenMeter()
	if _, err := m.Write([]byte(`data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n" + "data: [DONE]")); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	if m.SawTerminal() {
		t.Fatal("an unterminated line must not be parsed before Flush")
	}
	m.Flush()
	if !m.SawTerminal() {
		t.Fatal("Flush must parse the unterminated final [DONE]")
	}
}

// TestMeter_CachedInput: the meter reports the prompt tokens the engine
// served from its prefix cache only when the stream carried the engine's
// count: the OpenAI final usage chunk's prompt_tokens_details.cached_tokens,
// or Anthropic cache_read_input_tokens in message_start or message_delta.
// Nothing else is a cached count.
func TestMeter_CachedInput(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events []string
		cached int
		known  bool
	}{
		{"openai final usage chunk with prompt_tokens_details", []string{
			`data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}`,
			`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
			`data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":5,"total_tokens":105,"prompt_tokens_details":{"cached_tokens":64}}}`,
			`data: [DONE]`,
		}, 64, true},
		{"openai final usage chunk without details", []string{
			`data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}`,
			`data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":5,"total_tokens":105}}`,
			`data: [DONE]`,
		}, 0, false},
		{"openai without a usage chunk", []string{
			`data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}`,
			`data: [DONE]`,
		}, 0, false},
		{"anthropic message_start cache_read_input_tokens", []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":20,"output_tokens":1,"cache_read_input_tokens":80}}}`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			`data: {"type":"message_delta","usage":{"output_tokens":5}}`,
			`data: {"type":"message_stop"}`,
		}, 80, true},
		{"anthropic message_delta cache_read_input_tokens", []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":100,"output_tokens":1}}}`,
			`data: {"type":"message_delta","usage":{"output_tokens":5,"cache_read_input_tokens":32}}`,
			`data: {"type":"message_stop"}`,
		}, 32, true},
		{"anthropic without cache info", []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":100,"output_tokens":1}}}`,
			`data: {"type":"message_delta","usage":{"output_tokens":5}}`,
			`data: {"type":"message_stop"}`,
		}, 0, false},
	} {
		m := router.NewSSETokenMeter()
		for _, e := range tc.events {
			_, _ = m.Write([]byte(e + "\n\n"))
		}
		cached, known := m.Cached()
		if cached != tc.cached || known != tc.known {
			t.Errorf("%s: Cached() = %d, %v; want %d, %v", tc.name, cached, known, tc.cached, tc.known)
		}
	}
}

// TestMeter_AnthropicPromptIncludesCache: on /v1/messages input_tokens
// excludes cache reads and writes (vLLM v0.24+/Anthropic), so the stream's
// exact prompt is their sum, from message_start or message_delta, and a fresh
// prompt fully written to the cache (input_tokens 0) is still exact usage.
func TestMeter_AnthropicPromptIncludesCache(t *testing.T) {
	req := reqWithPrompt()
	for _, tc := range []struct {
		name           string
		events         []string
		prompt, cached int
	}{
		{"hit in message_start", []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":8,"output_tokens":1,"cache_read_input_tokens":9000,"cache_creation_input_tokens":992}}}`,
			`data: {"type":"message_delta","usage":{"output_tokens":50}}`,
			`data: {"type":"message_stop"}`,
		}, 10000, 9000},
		{"fresh prompt, input_tokens 0 everywhere", []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":0,"output_tokens":1,"cache_read_input_tokens":0,"cache_creation_input_tokens":10000}}}`,
			`data: {"type":"message_delta","usage":{"input_tokens":0,"output_tokens":50,"cache_read_input_tokens":0,"cache_creation_input_tokens":10000}}`,
			`data: {"type":"message_stop"}`,
		}, 10000, 0},
	} {
		m := router.NewSSETokenMeter()
		for _, e := range tc.events {
			_, _ = m.Write([]byte(e + "\n\n"))
		}
		prompt, completion := m.Tokens(req)
		cached, _ := m.Cached()
		if !m.HaveUsage() || prompt != tc.prompt || completion != 50 || cached != tc.cached {
			t.Errorf("%s: exact %v prompt %d completion %d cached %d; want exact, %d / 50 / %d",
				tc.name, m.HaveUsage(), prompt, completion, cached, tc.prompt, tc.cached)
		}
	}
}

// TestMeter_AnthropicDeltaNeverShrinksUsage: the usage counts are cumulative,
// so a message_delta that repeats input_tokens without the cache fields, or
// zeroes cache_read_input_tokens, keeps what message_start reported.
func TestMeter_AnthropicDeltaNeverShrinksUsage(t *testing.T) {
	for _, tc := range []struct {
		name           string
		delta          string
		prompt, cached int
	}{
		{"delta repeats input_tokens only", `{"input_tokens":20,"output_tokens":5}`, 100, 80},
		{"delta zeroes cache_read_input_tokens", `{"output_tokens":5,"cache_read_input_tokens":0}`, 100, 80},
		{"delta repeats all three fields", `{"input_tokens":20,"cache_read_input_tokens":80,"cache_creation_input_tokens":0,"output_tokens":5}`, 100, 80},
	} {
		m := router.NewSSETokenMeter()
		for _, e := range []string{
			`data: {"type":"message_start","message":{"usage":{"input_tokens":20,"output_tokens":1,"cache_read_input_tokens":80}}}`,
			`data: {"type":"message_delta","usage":` + tc.delta + `}`,
			`data: {"type":"message_stop"}`,
		} {
			_, _ = m.Write([]byte(e + "\n\n"))
		}
		prompt, _ := m.Tokens(nil)
		cached, _ := m.Cached()
		if prompt != tc.prompt || cached != tc.cached {
			t.Errorf("%s: prompt %d cached %d, want %d / %d", tc.name, prompt, cached, tc.prompt, tc.cached)
		}
	}
}
