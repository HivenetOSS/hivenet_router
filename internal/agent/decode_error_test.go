// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"hivenet_router/internal/config"
	"hivenet_router/internal/contenttest"
	"hivenet_router/internal/domain"
)

// TestChatHandler_DecodeErrorQuotesNothing: a chat body the agent cannot
// decode gets a router-sourced 400 that names the field and the JSON types,
// and neither it nor the span quotes the client's value (encoding/json's
// own message would: "cannot unmarshal number 2718.281828459 into ...").
func TestChatHandler_DecodeErrorQuotesNothing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		tp.Shutdown(context.Background()) //nolint:errcheck
	})
	a := &Agent{cfg: &config.AgentConfig{Model: "m"}, engine: &VLLMEngine{}, stopCh: make(chan struct{})}
	cases := map[string]string{
		`{"model":"m","max_tokens":2718.281828459,"messages":[{"role":"user","content":"hi"}]}`: "field max_tokens: expected an integer, got a number",
		`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":2718.281828459}`:     "field stream: expected a boolean, got a number",
	}
	for body, want := range cases {
		w := httptest.NewRecorder()
		a.chatHandler(w, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), want) || strings.Contains(w.Body.String(), "2718") {
			t.Errorf("%s: HTTP %d %s, want 400 with %q and no value", body, w.Code, w.Body, want)
		}
	}
	for _, s := range rec.Ended() {
		texts := []string{s.Status().Description}
		for _, ev := range s.Events() {
			for _, kv := range ev.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}
		for _, x := range texts {
			if strings.Contains(x, "2718") {
				t.Errorf("span %q carries the client's value: %s", s.Name(), x)
			}
		}
	}
	if len(rec.Ended()) == 0 {
		t.Fatal("no span; the check would prove nothing")
	}
}

// TestInfinity_ChatRefusalQuotesNothing: the Infinity engine refuses a chat
// with a router-sourced error, which logs and spans show: it names the
// engine, never the request it refused.
func TestInfinity_ChatRefusalQuotesNothing(t *testing.T) {
	const marker = "canary-infinity-3c8e"
	req := domain.ChatRequest{Model: "m", Messages: []domain.ChatCompletionMessage{{Role: "user", Content: marker}},
		RawBytes: domain.NewContent([]byte(`{"messages":[{"role":"user","content":"` + marker + `"}]}`))}
	_, _, err := (&InfinityEngine{}).ForwardChat(context.Background(), "http://unused", http.DefaultClient, "m", req)
	re, ok := err.(*domain.RouterError)
	if !ok || re.Source != domain.SourceRouter || re.Code != domain.ErrCodeRequestInvalid {
		t.Fatalf("err %v, want a router-sourced request_invalid", err)
	}
	contenttest.NeverPrinted(t, marker, map[string]any{"error": err})
	if strings.Contains(re.Message.Reveal(), marker) {
		t.Errorf("the refusal quotes the request: %s", re.Message.Reveal())
	}
}
