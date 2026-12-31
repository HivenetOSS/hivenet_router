// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"bytes"
	"encoding/json"
	"io"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/jsonbody"
)

// forwardPathFor returns the path an attempt of pending forwards to:
// embeddings and rerank by capability, otherwise the handler's path (e.g.
// "/v1/messages" for the Anthropic passthrough), defaulting to chat
// completions.
func forwardPathFor(pending *domain.PendingRequest) string {
	switch {
	case pending.Capability == domain.CapabilityEmbedding:
		return "/v1/embeddings"
	case pending.Capability == domain.CapabilityReranker:
		return "/v1/rerank"
	case pending.Path == "":
		return chatCompletionsPath
	}
	return pending.Path
}

// upstreamBody returns the body an attempt of pending sends to the engine.
// It is salted per attempt, for the engine this attempt lands on: a retry or
// a fallback step may reach a different engine. A streaming chat request also
// asks the backend for exact usage (stream_options.include_usage), so its
// tokens are billed from the engine's count rather than estimated. Only chat
// completions are asked: /v1/messages reports usage on its own.
// RawBytes is shared by every attempt and is never modified.
func (p *RequestProcessor) upstreamBody(pending *domain.PendingRequest, engine, forwardPath string) ([]byte, error) {
	body := pending.Request.RawBytes
	if p.salter != nil {
		salted, err := p.salter.Apply(body, engine, forwardPath, pending.TenantID)
		if err != nil {
			return nil, err
		}
		body = salted
	}
	if injectsUsage(pending, forwardPath) {
		withUsage, _, err := withIncludeUsage(body)
		if err != nil {
			return nil, err
		}
		body = withUsage
	}
	return body, nil
}

// injectsUsage reports whether the router asks the backend for streamed usage
// on pending's attempts to forwardPath.
func injectsUsage(pending *domain.PendingRequest, forwardPath string) bool {
	return pending.Capability == domain.CapabilityLLM &&
		pending.Request != nil && pending.Request.Stream &&
		forwardPath == chatCompletionsPath
}

// hideInjectedUsage reports whether the usage-only chunk of pending's stream
// was asked for by the router alone, so the client must not see it.
func hideInjectedUsage(pending *domain.PendingRequest) bool {
	if pending.Request == nil || !injectsUsage(pending, forwardPathFor(pending)) {
		return false
	}
	_, asked, err := withIncludeUsage(pending.Request.RawBytes)
	return err == nil && !asked
}

// withIncludeUsage returns body with stream_options.include_usage set to true,
// keeping every other member, and whether the client had asked for it already
// (then body is returned unchanged). A stream_options that is neither an
// object nor null is left as sent: the backend rejects it as it does today.
func withIncludeUsage(body []byte) (out []byte, clientAsked bool, err error) {
	raw, found, err := jsonbody.GetTopLevel(body, "stream_options")
	if err != nil {
		return nil, false, err
	}
	raw = bytes.TrimSpace(raw)
	if !found || bytes.Equal(raw, []byte("null")) {
		out, err = jsonbody.SetTopLevel(body, "stream_options", []byte(`{"include_usage":true}`))
		return out, false, err
	}
	if len(raw) == 0 || raw[0] != '{' {
		return body, false, nil
	}
	var opts map[string]json.RawMessage
	if err := json.Unmarshal(raw, &opts); err != nil {
		return body, false, nil
	}
	var asked bool
	if v, ok := opts["include_usage"]; ok && json.Unmarshal(v, &asked) == nil && asked {
		return body, true, nil
	}
	opts["include_usage"] = json.RawMessage("true")
	enc, err := json.Marshal(opts)
	if err != nil {
		return nil, false, err
	}
	out, err = jsonbody.ReplaceTopLevel(body, "stream_options", enc)
	return out, false, err
}

// usageChunkFilter drops the usage-only chunks of an OpenAI stream (a "data:"
// line whose JSON has an empty choices array and a usage object) and forwards
// every other line unchanged. drainStream's lineWriter feeds it whole lines.
// A chunk carrying choices is never dropped, whatever else it carries, and
// the blank line after a dropped line is kept: an empty SSE event dispatches
// nothing, so the client's event framing stays valid.
type usageChunkFilter struct {
	w io.Writer
}

func (f *usageChunkFilter) Write(p []byte) (int, error) {
	kept := p[:0:0]
	dropped := false
	for rest := p; len(rest) > 0; {
		line := rest
		if i := bytes.IndexByte(rest, '\n'); i >= 0 {
			line = rest[:i+1]
		}
		rest = rest[len(line):]
		if isUsageOnlyChunk(line) {
			dropped = true
			continue
		}
		kept = append(kept, line...)
	}
	if !dropped {
		kept = p
	}
	if len(kept) > 0 {
		if _, err := f.w.Write(kept); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

// isUsageOnlyChunk reports whether line is an OpenAI usage-only chunk.
func isUsageOnlyChunk(line []byte) bool {
	line = bytes.TrimSpace(line)
	if !bytes.HasPrefix(line, []byte("data:")) {
		return false
	}
	payload := bytes.TrimSpace(line[len("data:"):])
	if len(payload) == 0 || payload[0] != '{' {
		return false
	}
	var c struct {
		Choices *[]json.RawMessage `json:"choices"`
		Usage   json.RawMessage    `json:"usage"`
	}
	if json.Unmarshal(payload, &c) != nil {
		return false
	}
	return c.Choices != nil && len(*c.Choices) == 0 &&
		len(c.Usage) > 0 && !bytes.Equal(bytes.TrimSpace(c.Usage), []byte("null"))
}
