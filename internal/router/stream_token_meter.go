// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"hivenet_router/internal/domain"
)

// SSETokenMeter estimates the token usage of a streamed (SSE) chat response
// without disturbing the byte-exact stream forwarded to the client. It is fed a
// copy of the stream via io.TeeReader: it buffers across Write boundaries (a
// single SSE event may be split across reads), parses OpenAI-style "data:"
// events, and either captures an exact usage object (when the backend emits one,
// i.e. the request set stream_options.include_usage) or accumulates the delta
// text so completion tokens can be estimated at end-of-stream.
//
// Streaming accounting is necessarily post-hoc: the bytes are already delivered
// by the time the totals are known, so the caller deducts from the budget and
// records metrics after the stream completes — it cannot reject mid-stream.
//
// Anthropic (/v1/messages) events are parsed too: message_start carries the
// exact input_tokens, message_delta the cumulative output_tokens, and
// content_block_delta the streamed text — so both dialects yield exact usage
// and live content observation.
//
// Exported so the streaming token metering can be tested in isolation.
type SSETokenMeter struct {
	buf     bytes.Buffer
	content strings.Builder

	haveUsage bool
	// finalUsage is set once the backend's closing usage arrived: the OpenAI
	// usage chunk, or the Anthropic message_delta. Anthropic's message_start
	// carries the exact prompt but only a placeholder output count, so a
	// stream cut after it has an exact prompt and no exact completion.
	finalUsage      bool
	bytesSeen       int
	usagePrompt     int
	usageCompletion int
	usageCached     int
	cachedKnown     bool

	// sawEvents reports whether any recognised stream event was seen: an
	// OpenAI chunk with a choices array or the [DONE] marker, or an Anthropic
	// event carrying a "type". A stream with none (empty body, unknown
	// dialect) is never judged truncated on a clean EOF.
	sawEvents bool
	// sawTerminal reports whether the stream's terminal marker was seen.
	// OpenAI: a choices chunk with a non-null, non-empty finish_reason, or
	// [DONE]. Anthropic: a message_stop event, or an error event (the
	// backend already told the client the stream failed).
	sawTerminal bool

	// onContent, when set, is called with each streamed delta's content as it is
	// parsed. It lets the occupancy budget grow an undeclared request's footprint
	// live, before the stream's total is known. Never called after the stream ends.
	onContent func(delta string)
}

// NewSSETokenMeter returns an empty meter ready to be wired into an io.TeeReader.
func NewSSETokenMeter() *SSETokenMeter {
	return &SSETokenMeter{}
}

// NewGrowthObserver returns an SSE content observer that grows res as output
// streams. It charges the increase in floor(cumulativeBytes/4) rather than
// summing floor(len(delta)/4) per chunk: the per-chunk form drops up to ~1 token
// on every delta, so a stream split into many small pieces would badly
// under-count its footprint. res must be non-nil.
func NewGrowthObserver(res domain.Reservation) func(delta string) {
	var bytesSoFar, tokensSoFar int
	return func(delta string) {
		bytesSoFar += len(delta)
		tokens := bytesSoFar / 4
		if tokens > tokensSoFar {
			res.Grow(tokens - tokensSoFar)
			tokensSoFar = tokens
		}
	}
}

// SetContentObserver registers a callback invoked with each streamed delta's
// content as it is parsed. Pass nil to clear. Set it before the meter starts
// receiving bytes.
func (m *SSETokenMeter) SetContentObserver(fn func(delta string)) {
	m.onContent = fn
}

// Write implements io.Writer. It never returns an error so that the TeeReader
// forwarding the stream to the client is never disrupted by metering.
func (m *SSETokenMeter) Write(p []byte) (int, error) {
	m.bytesSeen += len(p)
	m.buf.Write(p)
	data := m.buf.Bytes()
	for {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			break
		}
		m.parseLine(data[:i])
		data = data[i+1:]
	}
	// Retain any partial trailing line for the next Write (copy: the next
	// buf.Reset would otherwise alias the slice we keep).
	leftover := append([]byte(nil), data...)
	m.buf.Reset()
	m.buf.Write(leftover)
	return len(p), nil
}

// Flush parses a final line left in the buffer without a trailing newline.
// Call it once the stream has ended: a complete stream whose last line
// ("data: [DONE]") is unterminated must still register its terminal marker.
func (m *SSETokenMeter) Flush() {
	if m.buf.Len() == 0 {
		return
	}
	m.parseLine(m.buf.Bytes())
	m.buf.Reset()
}

// sseChunk is the minimal union of the OpenAI and Anthropic streaming shapes we
// need. OpenAI: per-delta text under choices[].delta.content plus the optional
// terminal usage object. Anthropic: message_start carries usage.input_tokens
// under "message", content_block_delta carries text under a top-level "delta",
// and message_delta carries the cumulative usage.output_tokens at the top
// level. The field sets do not collide, so one struct decodes both dialects.
type sseChunk struct {
	Type    string `json:"type"` // Anthropic event type (message_start … message_stop)
	Choices []struct {
		Delta struct {
			Content domain.Text `json:"content"`
		} `json:"delta"`
		// Pointer: intermediate chunks carry "finish_reason": null, which must
		// not count as a terminal marker.
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int  `json:"prompt_tokens"`
		CompletionTokens int  `json:"completion_tokens"`
		InputTokens      *int `json:"input_tokens"`                // Anthropic message_delta (excludes cache)
		OutputTokens     int  `json:"output_tokens"`               // Anthropic message_delta (cumulative)
		CacheRead        *int `json:"cache_read_input_tokens"`     // Anthropic message_delta
		CacheCreation    *int `json:"cache_creation_input_tokens"` // Anthropic message_delta
		Details          *struct {
			CachedTokens *int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
	Message *struct { // Anthropic message_start
		Usage struct {
			InputTokens   *int `json:"input_tokens"`
			OutputTokens  int  `json:"output_tokens"`
			CacheRead     *int `json:"cache_read_input_tokens"`
			CacheCreation *int `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	} `json:"message"`
	Delta *struct { // Anthropic content_block_delta
		Text domain.Text `json:"text"`
	} `json:"delta"`
}

func (m *SSETokenMeter) parseLine(line []byte) {
	line = bytes.TrimSpace(line)
	if !bytes.HasPrefix(line, []byte("data:")) {
		return
	}
	payload := bytes.TrimSpace(line[len("data:"):])
	if len(payload) == 0 {
		return
	}
	if bytes.Equal(payload, []byte("[DONE]")) {
		m.sawEvents = true
		m.sawTerminal = true
		return
	}
	var c sseChunk
	if err := json.Unmarshal(payload, &c); err != nil {
		return // non-JSON comment/keepalive — ignore
	}
	if len(c.Choices) > 0 {
		m.sawEvents = true
		for _, ch := range c.Choices {
			if ch.FinishReason != nil && *ch.FinishReason != "" {
				m.sawTerminal = true
			}
		}
	} else if c.Type != "" {
		m.sawEvents = true
		if c.Type == "message_stop" || c.Type == "error" {
			m.sawTerminal = true
		}
	}
	if c.Usage != nil && (c.Usage.PromptTokens > 0 || c.Usage.CompletionTokens > 0) {
		m.haveUsage = true
		m.finalUsage = true
		m.usagePrompt = c.Usage.PromptTokens
		m.usageCompletion = c.Usage.CompletionTokens
		if c.Usage.Details != nil && c.Usage.Details.CachedTokens != nil {
			m.usageCached, m.cachedKnown = *c.Usage.Details.CachedTokens, true
		}
	}
	// Anthropic message_start: the exact prompt count arrives before any output.
	// Usage is exact from this point; output_tokens is refined by message_delta.
	// input_tokens excludes cache reads and writes (Anthropic convention, vLLM
	// /v1/messages): the whole prompt is the sum of the three.
	if c.Message != nil {
		mu := c.Message.Usage
		if p, ok := domain.AnthropicPromptTokens(mu.InputTokens, mu.CacheRead, mu.CacheCreation); ok && p > 0 {
			m.haveUsage = true
			m.usagePrompt = p
			if mu.OutputTokens > m.usageCompletion {
				m.usageCompletion = mu.OutputTokens
			}
		}
	}
	// Anthropic cached prompt tokens: in message_start, and in message_delta
	// for engines that only know them at the end. The counts are cumulative:
	// a later event that omits or zeroes a field never lowers what an earlier
	// one reported.
	if c.Message != nil && c.Message.Usage.CacheRead != nil {
		m.raiseCached(*c.Message.Usage.CacheRead)
	}
	if c.Usage != nil && c.Usage.CacheRead != nil {
		m.raiseCached(*c.Usage.CacheRead)
	}
	// Anthropic message_delta: cumulative output count; the last one wins.
	if c.Usage != nil && c.Usage.OutputTokens > 0 {
		m.finalUsage = true
	}
	if c.Usage != nil && c.Usage.OutputTokens > m.usageCompletion {
		m.usageCompletion = c.Usage.OutputTokens
	}
	if c.Usage != nil && c.Usage.PromptTokens == 0 {
		if p, ok := domain.AnthropicPromptTokens(c.Usage.InputTokens, c.Usage.CacheRead, c.Usage.CacheCreation); ok && p > m.usagePrompt {
			m.usagePrompt = p
			m.haveUsage = true
		}
	}
	deliver := func(text string) {
		m.content.WriteString(text)
		if m.onContent != nil {
			m.onContent(text)
		}
	}
	for _, ch := range c.Choices {
		if ch.Delta.Content.Len() > 0 {
			deliver(ch.Delta.Content.Reveal())
		}
	}
	if c.Delta != nil && c.Delta.Text.Len() > 0 {
		deliver(c.Delta.Text.Reveal())
	}
}

// HaveUsage reports whether the stream carried an exact backend usage object
// (OpenAI stream_options.include_usage, or Anthropic message_start/
// message_delta). When false, Tokens returns an estimate, which the caller must
// not feed back into the learned estimator.
func (m *SSETokenMeter) HaveUsage() bool { return m.haveUsage }

// CompletionExact reports whether the completion count is the backend's final
// one. It is false for a stream cut before the closing usage, even when the
// prompt count is exact (Anthropic message_start).
func (m *SSETokenMeter) CompletionExact() bool {
	return m.haveUsage && (m.finalUsage || m.sawTerminal)
}

// Empty reports whether the stream delivered no bytes at all.
func (m *SSETokenMeter) Empty() bool { return m.bytesSeen == 0 }

// Cached returns the prompt tokens the engine reported serving from its
// prefix cache, and whether it reported them.
func (m *SSETokenMeter) Cached() (int, bool) { return m.usageCached, m.cachedKnown }

// SawEvents reports whether the stream carried any recognised event (OpenAI
// choices chunk or [DONE], or an Anthropic typed event).
func (m *SSETokenMeter) SawEvents() bool { return m.sawEvents }

// SawTerminal reports whether the stream's terminal marker was seen (OpenAI:
// a non-null finish_reason or [DONE]; Anthropic: message_stop or error). A
// stream that ended with SawEvents() && !SawTerminal() was truncated.
func (m *SSETokenMeter) SawTerminal() bool { return m.sawTerminal }

// Tokens returns the prompt and completion token counts for the stream. It
// prefers the backend-reported usage (exact) and otherwise estimates: prompt
// from the original request messages, completion from the accumulated deltas.
// Until the closing usage arrives the completion is the larger of the
// backend's running count and the estimate from the text delivered, so a
// stream cut early is billed for what the client received.
func (m *SSETokenMeter) Tokens(req *domain.ChatRequest) (prompt, completion int) {
	if m.haveUsage {
		if m.finalUsage {
			return m.usagePrompt, m.usageCompletion
		}
		if !m.sawTerminal {
			return m.usagePrompt, max(m.usageCompletion, domain.EstimateTokens([]string{m.content.String()}))
		}
		return m.usagePrompt, m.usageCompletion
	}
	if req != nil {
		prompt = domain.EstimateTokens(domain.GetMessageSlice(req.Messages))
	}
	completion = domain.EstimateTokens([]string{m.content.String()})
	return prompt, completion
}

// raiseCached records an Anthropic cache_read_input_tokens value. The count is
// cumulative, so a later event never lowers it.
func (m *SSETokenMeter) raiseCached(v int) {
	if !m.cachedKnown || v > m.usageCached {
		m.usageCached = v
	}
	m.cachedKnown = true
}

// The meter holds the streamed completion (buf, content): printed with fmt,
// it shows its type name only (domain.FormatRedacted), as a value or a
// pointer.
func (SSETokenMeter) Format(f fmt.State, _ rune) { domain.FormatRedacted(f, "SSETokenMeter") }
func (SSETokenMeter) String() string             { return domain.RedactedStruct("SSETokenMeter") }
