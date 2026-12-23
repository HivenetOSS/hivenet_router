// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"hivenet_router/internal/domain"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const marker = "canary-g7-content-5d1f"

// holder keeps content in unexported fields, which fmt prints by reflection
// without calling a method: Content and Text keep their bytes in a function,
// printed as an address under every verb. (A carrier in an unexported
// field, by value or by pointer, would print raw: TestContentGuard rejects
// it.)
type holder struct {
	body  domain.Content
	msg   domain.Text
	parts []domain.Content
	byKey map[string]domain.Text
	err   *domain.RouterError
}

// carriers are values holding the marker in every content field: the
// content types themselves and the structs that carry content.
func carriers() map[string]any {
	req := domain.ChatRequest{
		Model:    "m",
		Messages: []domain.ChatCompletionMessage{{Role: "user", Content: marker}, {Role: "user", Content: []domain.ContentPart{{Type: "text", Text: marker}}}},
		System:   json.RawMessage(`"` + marker + `"`),
		Tools:    json.RawMessage(`[{"name":"` + marker + `"}]`),
		RawBytes: domain.NewContent([]byte(`{"prompt":"` + marker + `"}`)),
	}
	resp := domain.ChatResponse{
		ID:       "r",
		Choices:  []domain.Choice{{Message: &domain.Message{Role: "assistant", Content: marker, Refusal: marker}}},
		RawBytes: domain.NewContent([]byte(marker)),
	}
	return map[string]any{
		"Content":                 domain.NewContent([]byte(marker)),
		"Text":                    domain.NewText(marker),
		"ChatRequest":             req,
		"*ChatRequest":            &req,
		"ChatResponse":            resp,
		"*ChatResponse":           &resp,
		"ChatCompletionMessage":   req.Messages[0],
		"ContentPart":             domain.ContentPart{Type: "text", Text: marker},
		"Message":                 domain.Message{Content: marker},
		"ImageSource":             domain.ImageSource{Type: "base64", Data: marker},
		"ImageURLConfig":          domain.ImageURLConfig{URL: "data:image/png;base64," + marker},
		"InputAudioConfig":        domain.InputAudioConfig{Data: marker, AudioFormat: "wav"},
		"[]ChatCompletionMessage": req.Messages,
		"backend RouterError":     domain.NewRouterError(domain.ErrCodeBackendError, "bad input: "+marker, domain.SourceBackend),
		"RouterError message":     domain.NewRouterError(domain.ErrCodeBackendError, marker, domain.SourceBackend).Message,
		"wrapped RouterError":     fmt.Errorf("forward: %w", domain.NewRouterError(domain.ErrCodeInvalidParameter, marker, domain.SourceBackend)),
		"RouterError (by value)":  *domain.NewRouterError(domain.ErrCodeBackendError, marker, domain.SourceBackend),
		"*Content":                ptr(domain.NewContent([]byte(marker))),
		"*Text":                   ptr(domain.NewText(marker)),
		"holder (unexported fields)": holder{
			body: domain.NewContent([]byte(marker)), msg: domain.NewText(marker),
			err:   domain.NewRouterError(domain.ErrCodeBackendError, marker, domain.SourceBackend),
			parts: []domain.Content{domain.NewContent([]byte(marker))}, byKey: map[string]domain.Text{"k": domain.NewText(marker)},
		},
		"*holder":                              &holder{body: domain.NewContent([]byte(marker)), msg: domain.NewText(marker)},
		"anonymous struct, unexported Content": struct{ c domain.Content }{domain.NewContent([]byte(marker))},
		"[]Content":                            []domain.Content{domain.NewContent([]byte(marker))},
	}
}

// plainCarrier are the carrier structs by value: fmt applies %p before any
// Format method, so %p of one prints its fields (TestContentGuard_LogArgs
// rejects %p in a log call). Content, Text, pointers and the structs that
// hold content only in Content and Text print no content even then.
var plainCarrier = map[string]bool{
	"ChatRequest": true, "ChatResponse": true, "ChatCompletionMessage": true, "ContentPart": true,
	"Message": true, "ImageSource": true, "ImageURLConfig": true, "InputAudioConfig": true,
}

// wireJSON are values whose JSON is the wire format: a RouterError by
// value encodes as the client's error envelope, message included (a
// *RouterError is an error, encoded with Error()).
var wireJSON = map[string]bool{"RouterError (by value)": true}

// TestContent_NeverPrinted: no fmt verb, no Stringer, no slog handler and no
// zap field (the router's logger) prints the content a carrier holds.
func TestContent_NeverPrinted(t *testing.T) {
	for name, v := range carriers() {
		var outs []string
		verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%T %v", "%10.3s", "%-v"}
		if !plainCarrier[name] {
			verbs = append(verbs, "%p")
		}
		for _, verb := range verbs {
			outs = append(outs, fmt.Sprintf(verb, v))
		}
		outs = append(outs, fmt.Sprint(v), fmt.Sprintln(v), fmt.Sprintf("%v", []any{v}), fmt.Sprintf("%+v", map[string]any{"k": v}))
		if err, ok := v.(error); ok {
			outs = append(outs, err.Error(), fmt.Errorf("wrap: %w", err).Error())
		}

		var sb bytes.Buffer
		if !strings.HasPrefix(name, "[]") && !wireJSON[name] {
			// slog's JSON handler encodes a slice with encoding/json, the
			// wire format, which keeps content. The router logs through
			// go-log (zap), checked below for slices too; slog is not used.
			slog.New(slog.NewJSONHandler(&sb, nil)).Info("msg", "v", v)
		}
		slog.New(slog.NewTextHandler(&sb, nil)).Info("msg", "v", v, slog.Any("any", v))
		outs = append(outs, sb.String())

		var zb bytes.Buffer
		zl := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&zb), zapcore.DebugLevel))
		zl.Sugar().Infof("v=%v", v)
		zl.Sugar().Infof("v=%+v %s", v, v)
		if !strings.HasPrefix(name, "[]") && !wireJSON[name] {
			// Structured fields encode a slice with reflection (JSON); the
			// router never logs with them (TestContentGuard_PrintfLogsOnly).
			zl.Info("msg", zap.Any("v", v))
			zl.Sugar().Infow("msg", "v", v)
		}
		_ = zl.Sync()
		outs = append(outs, zb.String())

		for _, out := range outs {
			if strings.Contains(out, marker) {
				t.Errorf("%s printed its content: %s", name, out)
				break
			}
		}
	}
}

// TestContent_Redaction: the redacted form tells the size, nothing more.
func TestContent_Redaction(t *testing.T) {
	if got := fmt.Sprint(domain.NewContent([]byte("12345"))); got != "[redacted 5 bytes]" {
		t.Errorf("Content prints %q", got)
	}
	if got := fmt.Sprintf("%q", domain.NewText("abc")); got != "[redacted 3 bytes]" {
		t.Errorf("Text prints %q", got)
	}
	if got := fmt.Sprintf("%+v", domain.ChatRequest{Model: "m"}); got != "ChatRequest{[redacted]}" {
		t.Errorf("ChatRequest prints %q", got)
	}
}

func ptr[T any](v T) *T { return &v }

// TestContent_WireUnchanged: JSON is the wire format of the carriers and of
// Text: a forwarded request, a provider-shaped response and the client's
// error envelope keep their content, and Text reads back what it wrote.
// Content is never on the wire (bodies are forwarded with Bytes): its JSON
// is the redacted form, and it reads a raw JSON value as is.
func TestContent_WireUnchanged(t *testing.T) {
	req := carriers()["ChatRequest"].(domain.ChatRequest)
	b, err := json.Marshal(req)
	if err != nil || !bytes.Contains(b, []byte(`"content":"`+marker+`"`)) || !bytes.Contains(b, []byte(`"system":"`+marker+`"`)) {
		t.Fatalf("marshalled request lost its content: %s %v", b, err)
	}
	var back domain.ChatRequest
	if err := json.Unmarshal(b, &back); err != nil || len(back.Messages) != 2 {
		t.Fatalf("round-trip: %v %+v", err, back.Messages)
	}

	env, _ := json.Marshal(domain.RouterErrorResponse{Error: domain.NewRouterError(domain.ErrCodeBackendError, "bad input: "+marker, domain.SourceBackend)})
	if !bytes.Contains(env, []byte(`"message":"bad input: `+marker+`"`)) {
		t.Fatalf("the client's error envelope lost the backend message: %s", env)
	}
	var decoded domain.RouterErrorResponse
	if err := json.Unmarshal(env, &decoded); err != nil || decoded.Error.Message.Reveal() != "bad input: "+marker {
		t.Fatalf("envelope round-trip: %v %q", err, decoded.Error.Message.Reveal())
	}

	var c domain.Content
	if err := json.Unmarshal([]byte(`{"a":1}`), &c); err != nil || string(c.Bytes()) != `{"a":1}` {
		t.Fatalf("Content reads a raw value: %v %s", err, c.Bytes())
	}
	// Never encoded, whatever the bytes: see TestContent_MarshalFails.
	for _, in := range []string{marker, `not json "` + marker, ""} {
		b, err := json.Marshal(struct {
			C domain.Content `json:"c"`
		}{domain.NewContent([]byte(in))})
		if err == nil || strings.Contains(err.Error(), marker) {
			t.Errorf("Content %q marshals to %s %v, want an error without the content", in, b, err)
		}
	}
}

// TestContent_NullAndZero: JSON null is empty content and an empty text;
// omitzero leaves an empty Content or Text out (omitempty cannot: they are
// structs).
func TestContent_NullAndZero(t *testing.T) {
	var w struct {
		C domain.Content `json:"c"`
		T domain.Text    `json:"t"`
	}
	if err := json.Unmarshal([]byte(`{"c":null,"t":null}`), &w); err != nil || w.C.Len() != 0 || w.C.Bytes() != nil || w.T.Len() != 0 {
		t.Fatalf("null: %v len %d / %d", err, w.C.Len(), w.T.Len())
	}
	b, _ := json.Marshal(struct {
		C domain.Content `json:"c,omitzero"`
		T domain.Text    `json:"t,omitzero"`
		N int            `json:"n"`
	}{})
	if string(b) != `{"n":0}` {
		t.Errorf("omitzero: %s", b)
	}
	if !(domain.Content{}).IsZero() || domain.NewContent([]byte("x")).IsZero() || !(domain.Text{}).IsZero() || domain.NewText("x").IsZero() {
		t.Error("IsZero")
	}
	var bad domain.RouterErrorResponse
	if err := json.Unmarshal([]byte(`{"error":{"code":"backend_error","message":{"x":"`+marker+`"}}}`), &bad); err == nil || strings.Contains(err.Error(), marker) {
		t.Errorf("a non-string message: %v", err)
	}
}

// TestContent_NotOnTheWire: no struct that the router or the agent sends as
// JSON has a Content field it would encode: the request and response
// bodies are forwarded with Bytes (their RawBytes fields are json:"-").
func TestContent_NotOnTheWire(t *testing.T) {
	for _, v := range []any{domain.ChatRequest{RawBytes: domain.NewContent([]byte(marker))}, domain.ChatResponse{RawBytes: domain.NewContent([]byte(marker))}} {
		b, err := json.Marshal(v)
		if err != nil || bytes.Contains(b, []byte("redacted")) || bytes.Contains(b, []byte(marker)) {
			t.Errorf("%T marshals its body: %s %v", v, b, err)
		}
	}
}

// TestContent_MarshalFails: a Content that a struct would encode as JSON is
// an error, not a silent placeholder sent in place of the content; the
// error holds no content.
func TestContent_MarshalFails(t *testing.T) {
	v := struct {
		Model  string         `json:"model"`
		Prompt domain.Content `json:"prompt"`
	}{"m", domain.NewContent([]byte(marker))}
	b, err := json.Marshal(v)
	if err == nil {
		t.Fatalf("a struct with a Content was encoded: %s", b)
	}
	if strings.Contains(err.Error(), marker) {
		t.Fatalf("the error carries the content: %v", err)
	}
}

// TestDescribeDecodeError_FieldPath: the field path of a decode error is
// shown only when it is made of the router's own field names; a path through
// a map carries the client's key and is left out.
func TestDescribeDecodeError_FieldPath(t *testing.T) {
	var v struct {
		Extra map[string]int `json:"extra"`
		N     int            `json:"n"`
	}
	err := json.Unmarshal([]byte(`{"extra":{"`+marker+` With Spaces":"x"}}`), &v)
	if got := domain.DescribeDecodeError(err); strings.Contains(got, marker) || !strings.Contains(got, "expected an integer, got a string") {
		t.Errorf("map key in the path: %q", got)
	}
	err = json.Unmarshal([]byte(`{"n":"x"}`), &v)
	if got := domain.DescribeDecodeError(err); got != "field n: expected an integer, got a string" {
		t.Errorf("own field: %q", got)
	}
}

// TestDescribeDecodeError: a request that does not decode gets a
// description that names the field and the JSON types, or the offset, and
// never quotes the input (encoding/json's own messages do).
func TestDescribeDecodeError(t *testing.T) {
	cases := []struct{ body, want string }{
		{`{"model":"m","max_tokens":3.14159}`, "field max_tokens: expected an integer, got a number"},
		{`{"model":"m","max_tokens":"` + marker + `"}`, "field max_tokens: expected an integer, got a string"},
		{`{"model":"m","temperature":"` + marker + `"}`, "field temperature: expected a number, got a string"},
		{`{"model":"m","stream":"` + marker + `"}`, "field stream: expected a boolean, got a string"},
		{`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":31415926}]}]}`, "unsupported content type in message (33 bytes)"},
		{`{"model":"m","messages":"` + marker + `"}`, "field messages: expected an array, got a string"},
		{`{"model": ` + marker + `}`, "malformed JSON at byte 11"},
		{`{"model":"m"`, "malformed JSON at byte 12"},
		{`{"model":"m","messages":[{"role":"user","content":31415926}]}`, "unsupported content type in message (8 bytes)"},
	}
	for _, c := range cases {
		var req domain.ChatRequest
		err := json.Unmarshal([]byte(c.body), &req)
		if err == nil {
			t.Fatalf("%s decoded", c.body)
		}
		got := domain.DescribeDecodeError(err)
		if got != c.want {
			t.Errorf("%s: %q, want %q (from %v)", c.body, got, c.want, err)
		}
		if strings.Contains(got, marker) || strings.Contains(got, "3.14159") || strings.Contains(got, "31415926") {
			t.Errorf("%s: the description quotes the input: %q", c.body, got)
		}
	}
	if got := domain.DescribeDecodeError(json.NewDecoder(strings.NewReader("")).Decode(&struct{}{})); got != "empty body" {
		t.Errorf("empty body: %q", got)
	}
}

// TestContent_RouterErrorShowsRouterMessages: the router's own messages
// (no request content) stay readable in logs; a backend's never.
func TestContent_RouterErrorShowsRouterMessages(t *testing.T) {
	own := domain.NewRouterError(domain.ErrCodeNoCapacity, "no capacity for model m", domain.SourceRouter)
	if own.Error() != "no capacity for model m" {
		t.Errorf("router message in logs: %q", own.Error())
	}
	var re *domain.RouterError
	if !errors.As(fmt.Errorf("x: %w", own), &re) || re.Message.Reveal() != "no capacity for model m" {
		t.Error("the router message must stay available to the client")
	}
}
