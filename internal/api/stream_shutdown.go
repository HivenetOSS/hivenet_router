// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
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
