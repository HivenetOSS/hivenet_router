// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package guardfixture

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog" // want logs "imports log/slog"
	"os"
	"strings"

	logging "github.com/ipfs/go-log/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	z "go.uber.org/zap"

	"hivenet_router/internal/domain"
)

var log = logging.Logger("fixture")

var _ = slog.Default

// notALogger has methods named like the SugaredLogger's: not a log call.
type notALogger struct{}

func (notALogger) Infow(string, ...any)   {}
func (notALogger) With(...any) notALogger { return notALogger{} }

// A function literal at package level is checked too.
var logBody = func(body []byte) {
	log.Debugf("%s", body) // want args "body, customer content"
}

// structured: zap fields encoded with reflection under an import alias, the
// sugared key-value calls on a logger of any name.
func structured(v any) {
	l := z.NewNop().Sugar()
	l.Infow("m", "k", v)                         // want logs "SugaredLogger.Infow"
	_ = l.With("k", v)                           // want logs "SugaredLogger.With"
	log.Debugw("m", "k", v)                      // want logs "SugaredLogger.Debugw"
	z.NewNop().Info("m", z.Any("k", v))          // want logs "zap.Any"
	z.NewNop().Info("m", z.Reflect("k", v))      // want logs "zap.Reflect"
	z.NewNop().Info("m", z.String("model", "m")) // a typed field: fine
	notALogger{}.Infow("m", "k", v)              // not a logger: fine
	_ = notALogger{}.With("k", v)                // not a logger: fine
	l.Infof("%v", v)                             // printf-style: fine
}

// args: content handed to a log call, an error, a span or a panic.
func args(req domain.ChatRequest, m domain.ChatCompletionMessage, src domain.ImageSource,
	body []byte, errBody, prompt string, c domain.Content, t domain.Text, span trace.Span, w io.Writer) error {
	log.Debugf("system=%s", req.System)         // want args "System, a plain field of the carrier"
	log.Debugf("%v", m.Content)                 // want args "Content, a plain field of the carrier"
	log.Debugf("%s", src.Data)                  // want args "Data, a plain field of the carrier"
	log.Errorf("%s", body)                      // want args "body, customer content"
	log.Debugf("%s", string(body[:10]))         // want args "body, customer content"
	log.Debugf("%s", strings.TrimSpace(prompt)) // want args "prompt, customer content"
	log.Debugf("%s", c.Bytes())                 // want args "Content.Bytes"
	log.Debugf("%s", t.Reveal())                // want args "Text.Reveal"
	b, _ := json.Marshal(req)
	log.Debugf("req=%s", b)                           // want args "b, a value encoded as JSON"
	log.Infof("%s", json.RawMessage(b))               // want args "b, a value encoded as JSON"
	span.SetStatus(codes.Error, "x: "+errBody)        // want args "errBody, customer content"
	span.SetAttributes(attribute.String("p", prompt)) // want args "prompt, customer content"
	z.NewNop().Sugar().Warnf("%s", prompt)            // want args "prompt, customer content"
	if len(body) > 1<<20 {
		panic(string(body)) // want args "body, customer content"
	}
	_ = errors.New(prompt) // want args "prompt, customer content"
	// Fine: sizes, the content types themselves, a carrier (it redacts),
	// metadata fields, a wire write.
	log.Debugf("%d bytes, model %s", len(body), req.Model)
	log.Debugf("%s %v %+v %v", c, t, req, m)
	log.Debugf("req at %p", req) // want args "%p, which skips"
	fmt.Fprintf(w, "data: %s\n\n", body)
	return fmt.Errorf("x: %s", errBody) // want args "errBody, customer content"
}

// copies: content moved to a variable under another name is followed
// through the function, also through a helper's result and a Sprintf; a
// write to a standard stream is a sink like a log call.
func copies(req domain.ChatRequest, respBytes []byte) {
	b := req.RawBytes.Bytes()
	log.Debugf("%s", b) // want args "b, assigned from customer content"
	s := string(b)
	log.Debugf("%x", s) // want args "s, assigned from customer content"
	detail := fmt.Sprintf("got %s", b)
	log.Warn(detail) // want args "detail, assigned from customer content"
	first := strings.TrimSpace(s)
	_ = errors.New(first)                         // want args "first, assigned from customer content"
	fmt.Fprintf(os.Stderr, "%s\n", b)             // want args "b, assigned from customer content"
	fmt.Fprintln(os.Stdout, req.RawBytes.Bytes()) // want args "Content.Bytes"
	// Fine: a size taken from the copy, and a copy that is a Content again.
	n := len(b)
	c := domain.NewContent(b)
	log.Debugf("%d bytes %v", n, c)
}

// tokens: prompt token IDs are the prompt in another encoding.
func tokens(promptTokens []int, ev tokenEvent) {
	log.Debugf("tokenized: %v", promptTokens) // want args "promptTokens, prompt token IDs"
	log.Debugf("%v", ev.TokenIDs)             // want args "TokenIDs, prompt token IDs"
	// Fine: a count.
	promptTokenCount := len(promptTokens)
	log.Debugf("%d tokens", promptTokenCount)
}

// routerErrors: a router-sourced error message is shown in logs and span
// status; a backend-sourced one is the engine's own text and is not.
func routerErrors(req domain.ChatRequest, text string) {
	_ = domain.NewRouterError(domain.ErrCodeRequestInvalid, "bad: "+text, domain.SourceRouter)                 // want args "text, customer content"
	_ = domain.NewRouterError(domain.ErrCodeRequestInvalid, string(req.RawBytes.Bytes()), domain.SourceRouter) // want args "Content.Bytes"
	// Fine: the router's own message, and a backend-sourced error.
	msg := "the request is not valid"
	_ = domain.NewRouterError(domain.ErrCodeRequestInvalid, msg, domain.SourceRouter)
	_ = domain.NewRouterError(domain.ErrCodeBackendError, text, domain.SourceBackend)
}
