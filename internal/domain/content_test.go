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
	}
}

// TestContent_NeverPrinted: no fmt verb, no Stringer, no slog handler and no
// zap field (the router's logger) prints the content a carrier holds.
func TestContent_NeverPrinted(t *testing.T) {
	for name, v := range carriers() {
		var outs []string
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%T %v"} {
			outs = append(outs, fmt.Sprintf(verb, v))
		}
		outs = append(outs, fmt.Sprint(v), fmt.Sprintln(v), fmt.Sprintf("%v", []any{v}), fmt.Sprintf("%+v", map[string]any{"k": v}))
		if err, ok := v.(error); ok {
			outs = append(outs, err.Error(), fmt.Errorf("wrap: %w", err).Error())
		}

		var sb bytes.Buffer
		if !strings.HasPrefix(name, "[]") {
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
		if !strings.HasPrefix(name, "[]") {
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

// TestContent_WireUnchanged: JSON is the wire format: a forwarded request, a
// provider-shaped response and the client's error envelope keep their
// content, and Content / Text read back what they wrote.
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
		t.Fatalf("Content round-trip: %v %s", err, c.Bytes())
	}
	if b, _ := json.Marshal(domain.Content{}); string(b) != "null" {
		t.Errorf("empty Content marshals to %s, want null", b)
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
