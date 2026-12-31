// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"io"
	"strings"
	"sync"
	"time"

	"hivenet_router/internal/domain"
)

// activeStreams holds the SSE responses being written, so a shutdown can end
// each one with a terminal frame before it force-closes the connections.
// Package-level, like forceClosedAt: one router per process.
var activeStreams = struct {
	mu   sync.Mutex
	next uint64
	all  map[uint64]*activeStream
}{all: make(map[uint64]*activeStream)}

type activeStream struct {
	stop         func()
	frameWritten chan struct{}
	once         sync.Once
}

// registerStream records an SSE response being written. stop makes its
// handler end the stream. The handler calls unregister once the terminal
// frame is written, or the stream ended without one, and on every return
// path: it is idempotent, and it is what stopStreams waits for.
func registerStream(stop func()) (unregister func()) {
	s := &activeStream{stop: stop, frameWritten: make(chan struct{})}
	activeStreams.mu.Lock()
	id := activeStreams.next
	activeStreams.next++
	activeStreams.all[id] = s
	activeStreams.mu.Unlock()
	return func() {
		activeStreams.mu.Lock()
		delete(activeStreams.all, id)
		activeStreams.mu.Unlock()
		s.done()
	}
}

// done closes frameWritten once.
func (s *activeStream) done() { s.once.Do(func() { close(s.frameWritten) }) }

// stopStreams asks every registered stream to end with its terminal frame and
// waits up to wait for the frames to be written.
func stopStreams(wait time.Duration) {
	activeStreams.mu.Lock()
	streams := make([]*activeStream, 0, len(activeStreams.all))
	for _, s := range activeStreams.all {
		streams = append(streams, s)
	}
	activeStreams.mu.Unlock()
	for _, s := range streams {
		s.stop()
	}
	deadline := time.After(wait)
	for _, s := range streams {
		select {
		case <-s.frameWritten:
		case <-deadline:
			return
		}
	}
}

// shutdownFrame is the terminal SSE frame of a stream the router stopped
// because it is shutting down, in the request's dialect: an Anthropic error
// event for /v1/messages, the OpenAI error chunk then [DONE] otherwise.
func shutdownFrame(path string) string {
	const msg = "router shutting down; retry the request"
	if strings.HasPrefix(path, "/v1/messages") {
		return "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"" + string(domain.ErrCodeServerShuttingDown) + ": " + msg + "\"}}\n\n"
	}
	return "data: {\"error\":{\"code\":\"" + string(domain.ErrCodeServerShuttingDown) + "\",\"message\":\"" + msg + "\",\"type\":\"server_error\"}}\n\n" +
		"data: [DONE]\n\n"
}

// sseTailWriter forwards writes and remembers the last two bytes written, so
// the shutdown frame can start a new SSE event wherever the copy stopped.
type sseTailWriter struct {
	w    io.Writer
	tail [2]byte
	n    int
}

func (t *sseTailWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if n >= 2 {
		t.tail = [2]byte{p[n-2], p[n-1]}
	} else if n == 1 {
		t.tail = [2]byte{t.tail[1], p[0]}
	}
	t.n += n
	return n, err
}

// eventBoundary returns what must precede a new SSE event so it is not merged
// into the one the client is reading: nothing at the start or after a blank
// line, a newline after a complete line, and two after a partial line (the
// copy can stop mid-line when a line spans reads), which ends that line and
// its event before the frame.
func (t *sseTailWriter) eventBoundary() string {
	switch {
	case t.n == 0 || t.tail == [2]byte{'\n', '\n'}:
		return ""
	case t.tail[1] == '\n':
		return "\n"
	default:
		return "\n\n"
	}
}
