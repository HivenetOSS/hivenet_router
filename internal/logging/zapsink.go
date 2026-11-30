// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logging

import (
	"net/url"
	"sync"

	"go.uber.org/zap"
)

// zapSinkScheme is the zap sink scheme used to make go-log write through a
// BoundedWriter. go-log exposes no injectable writer, so the only hook is
// Config.URL, which zap.Open resolves through a registered sink.
const zapSinkScheme = "bounded"

// ZapSinkURL is the URL to set as go-log's Config.URL to route it through the
// registered writer (see RegisterZapSink).
const ZapSinkURL = zapSinkScheme + "://golog"

var (
	zapSinkMu     sync.Mutex
	zapSinkWriter *BoundedWriter
	zapSinkOnce   sync.Once
)

// goLogSink forwards go-log's output to the currently registered
// BoundedWriter. The writer is looked up per call so Setup can replace it
// (tests, reload) without re-registering the global zap scheme.
type goLogSink struct{}

func (goLogSink) Write(p []byte) (int, error) {
	zapSinkMu.Lock()
	w := zapSinkWriter
	zapSinkMu.Unlock()
	if w == nil {
		return len(p), nil
	}
	return w.Write(p)
}

func (goLogSink) Sync() error {
	zapSinkMu.Lock()
	w := zapSinkWriter
	zapSinkMu.Unlock()
	if w != nil {
		_ = w.Sync()
	}
	return nil
}

// Close is a no-op: the caller that created the BoundedWriter owns its
// lifetime and closes it through Close/Setup.
func (goLogSink) Close() error { return nil }

// RegisterZapSink makes the returned URL valid for go-log's Config.URL and
// routes every go-log write through w. Call it before logging.SetupLogging.
// The zap scheme is registered once; later calls replace the target writer.
func RegisterZapSink(w *BoundedWriter) string {
	zapSinkMu.Lock()
	zapSinkWriter = w
	zapSinkMu.Unlock()
	zapSinkOnce.Do(func() {
		// A duplicate registration means another package claimed the scheme;
		// go-log then keeps writing to the registered sink's current writer.
		_ = zap.RegisterSink(zapSinkScheme, func(*url.URL) (zap.Sink, error) {
			return goLogSink{}, nil
		})
	})
	return ZapSinkURL
}
