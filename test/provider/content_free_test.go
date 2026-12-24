// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package provider_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/provider"
	"hivenet_router/test/contenttest"
)

const promptMarker = "canary-provider-prompt-6b1f"

// echoProvider answers like a provider that repeats the prompt: in an error
// body (status), in its completion (200), or in a malformed answer.
func echoProvider(t *testing.T, status int, anthropic bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), promptMarker) {
			t.Errorf("the provider did not get the prompt: %s", body)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		quoted, _ := json.Marshal("echo: " + promptMarker)
		switch {
		case status != http.StatusOK:
			fmt.Fprintf(w, `{"error":{"type":"invalid_request_error","message":%s}}`, quoted)
		case strings.Contains(string(body), "malformed"):
			fmt.Fprint(w, `{"id":"r","created":3.14159,"usage":{"input_tokens":3.14159}}`) // encoding/json would quote the number
		case anthropic:
			fmt.Fprintf(w, `{"id":"r","model":"m","content":[{"type":"text","text":%s}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}}`, quoted)
		default:
			fmt.Fprintf(w, `{"id":"r","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":%s},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`, quoted)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func chatRequest(extra string) *domain.ChatRequest {
	return &domain.ChatRequest{Model: "m", Messages: []domain.ChatCompletionMessage{
		{Role: "system", Content: "be brief " + promptMarker},
		{Role: "user", Content: "hello " + promptMarker + extra},
	}}
}

// TestProvider_ErrorEchoStaysOutOfLogs: a provider's error body that echoes
// the prompt (the BYOK and the external fallback path) reaches the client
// through ClientMessage only: the error itself, wrapped or printed, shows
// the status, never the body.
func TestProvider_ErrorEchoStaysOutOfLogs(t *testing.T) {
	for _, name := range []string{"openai", "anthropic"} {
		t.Run(name, func(t *testing.T) {
			srv := echoProvider(t, http.StatusBadRequest, name == "anthropic")
			p, err := provider.New(provider.Config{Name: name, APIKey: "k", BaseURL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.Complete(context.Background(), chatRequest(""), "m")
			var he *provider.HTTPError
			if !errors.As(err, &he) || he.Status != http.StatusBadRequest {
				t.Fatalf("err %v, want an HTTPError 400", err)
			}
			if !strings.Contains(he.ClientMessage(), promptMarker) {
				t.Errorf("the client must get the provider's message: %q", he.ClientMessage())
			}
			wrapped := fmt.Errorf("fallback: %w", err)
			contenttest.NeverPrinted(t, promptMarker, map[string]any{"error": err, "wrapped": wrapped, "HTTPError": *he})
			if strings.Contains(wrapped.Error(), promptMarker) {
				t.Errorf("Error() carries the echo: %s", wrapped)
			}
		})
	}
}

// TestProvider_ResponsesRedacted: a provider's answer (translated from
// Anthropic's format, or OpenAI's as is) keeps the completion for the
// client and prints none of it; a malformed answer gives an error that
// quotes nothing of it.
func TestProvider_ResponsesRedacted(t *testing.T) {
	for _, name := range []string{"openai", "anthropic"} {
		t.Run(name, func(t *testing.T) {
			srv := echoProvider(t, http.StatusOK, name == "anthropic")
			p, err := provider.New(provider.Config{Name: name, APIKey: "k", BaseURL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			resp, err := p.Complete(context.Background(), chatRequest(""), "m")
			if err != nil {
				t.Fatal(err)
			}
			if got := resp.Choices[0].Message.Content; got != "echo: "+promptMarker {
				t.Errorf("completion %q", got)
			}
			contenttest.NeverPrinted(t, promptMarker, map[string]any{"ChatResponse": resp, "value": *resp})

			_, err = p.Complete(context.Background(), chatRequest(" malformed"), "m")
			if err == nil || strings.Contains(err.Error(), "3.14159") {
				t.Errorf("malformed answer: %v", err)
			}
		})
	}
}

// TestAnthropic_WireRequest: the request translated to Anthropic's format
// carries the system prompt and the messages on the wire.
func TestAnthropic_WireRequest(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = string(b)
		fmt.Fprint(w, `{"id":"r","model":"m","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}}`)
	}))
	t.Cleanup(srv.Close)
	p, err := provider.New(provider.Config{Name: "anthropic", APIKey: "k", BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Complete(context.Background(), chatRequest(""), "m"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, `"system":"be brief `+promptMarker+`"`) || !strings.Contains(got, `"content":"hello `+promptMarker+`"`) {
		t.Errorf("wire request lost its content: %s", got)
	}
}

// TestHTTPError_Message: a provider's HTTP error names the provider and the
// status only.
func TestHTTPError_Message(t *testing.T) {
	herr := &provider.HTTPError{Provider: "anthropic", Status: 400, Body: domain.NewText("bad input: " + promptMarker)}
	if herr.Error() != "anthropic: HTTP 400" {
		t.Errorf("Error() = %q", herr.Error())
	}
}
