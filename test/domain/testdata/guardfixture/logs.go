// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package guardfixture

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog" // want logs "imports log/slog"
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
