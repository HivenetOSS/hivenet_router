// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logger

import (
	"fmt"
	stdlog "log"
	"os"
	"sync"

	logging "github.com/ipfs/go-log/v2"
	"go.uber.org/zap"

	bounded "hivenet_router/internal/logging"
)

var (
	sinkMu     sync.Mutex
	goLogSink  *bounded.BoundedWriter
	goLogClose func()
	stdSink    *bounded.BoundedWriter
)

// Setup configures the default log level for all subsystems and optionally
// attaches labels to every emitted log entry. Call this once at program
// startup before any meaningful logging occurs.
//
// It preserves the format, output paths, and per-subsystem level overrides
// that go-log's package init() already parsed from GOLOG_* environment
// variables (GOLOG_LOG_FMT, GOLOG_LOG_LEVEL, ...), and layers an INFO
// baseline + the caller-supplied labels on top. A nil labels map is allowed.
//
// go-log writes through a bounded, non-blocking writer (internal/logging):
// a stalled container log drain drops and counts go-log lines instead of
// blocking the caller. go-log has no injectable writer, so Setup opens the
// configured outputs itself and points go-log's Config.URL at a zap sink that
// forwards to the bounded writer. The stdlib log (the otel exporter's error
// lines and any third-party log call) is bounded the same way.
//
// Labels are visible in JSON output (GOLOG_LOG_FMT=json) and are the
// mechanism by which a process tags every line with identifiers that
// downstream log pipelines (Loki, Alloy, ...) can filter on without
// per-line parsing.
//
// Supported GOLOG_LOG_LEVEL formats, parsed by go-log's init:
//
//	GOLOG_LOG_LEVEL=debug                        — all subsystems at debug
//	GOLOG_LOG_LEVEL=router=debug,policy=debug    — per-subsystem overrides
func Setup(labels map[string]string) {
	cfg := logging.GetConfig()
	cfg.Level = logging.LevelInfo

	if len(labels) > 0 && cfg.Labels == nil {
		cfg.Labels = make(map[string]string, len(labels))
	}
	for k, v := range labels {
		cfg.Labels[k] = v
	}

	cfg = boundedGoLog(cfg)
	logging.SetupLogging(cfg)

	// Bound stdlib log as well (otel exporter errors, third-party log calls):
	// a stalled drain must not block them either.
	w := bounded.NewBounded(os.Stderr, bounded.DefaultQueueSize)
	bounded.Register("stdlib", w)
	stdlog.SetOutput(w)
	sinkMu.Lock()
	if stdSink != nil {
		_ = stdSink.Close()
	}
	stdSink = w
	sinkMu.Unlock()
}

// boundedGoLog opens the outputs go-log is configured for, wraps them in a
// BoundedWriter, and rewrites cfg to write to that writer through the zap
// sink. On any open error it leaves cfg untouched (go-log then writes
// synchronously, as before) and reports why.
func boundedGoLog(cfg logging.Config) logging.Config {
	paths := make([]string, 0, 4)
	if cfg.Stderr {
		paths = append(paths, "stderr")
	}
	if cfg.Stdout {
		paths = append(paths, "stdout")
	}
	if cfg.File != "" {
		paths = append(paths, cfg.File)
	}
	if cfg.URL != "" && cfg.URL != bounded.ZapSinkURL {
		paths = append(paths, cfg.URL)
	}
	if len(paths) == 0 {
		paths = append(paths, "stderr")
	}
	ws, closeFn, err := zap.Open(paths...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "logger: cannot open go-log outputs %v (%v) — go-log stays unbounded\n", paths, err)
		return cfg
	}

	w := bounded.NewBounded(ws, bounded.DefaultQueueSize)
	bounded.RegisterZapSink(w)
	bounded.Register("golog", w)

	sinkMu.Lock()
	if goLogSink != nil {
		_ = goLogSink.Close()
	}
	if goLogClose != nil {
		goLogClose()
	}
	goLogSink = w
	goLogClose = closeFn
	sinkMu.Unlock()

	cfg.URL = bounded.ZapSinkURL
	cfg.Stderr = false
	cfg.Stdout = false
	cfg.File = ""
	return cfg
}

// Close flushes and stops the bounded log writers Setup installed. Call it at
// shutdown after the last log line; writes after Close drop (counted).
func Close() {
	sinkMu.Lock()
	goW, goC, stdW := goLogSink, goLogClose, stdSink
	goLogSink, goLogClose, stdSink = nil, nil, nil
	sinkMu.Unlock()

	// Close the two writers in parallel so shutdown waits one flush window,
	// not two. The underlying go-log outputs are closed only after their
	// writer has finished flushing.
	var wg sync.WaitGroup
	if goW != nil {
		wg.Add(1)
		go func() { defer wg.Done(); _ = goW.Close() }()
	}
	if stdW != nil {
		wg.Add(1)
		go func() { defer wg.Done(); _ = stdW.Close() }()
	}
	wg.Wait()
	if goC != nil {
		goC()
	}
}
