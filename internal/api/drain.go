// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"sync"
	"sync/atomic"
)

// drainState is a server's shutdown state, set on SIGTERM: /ready reports
// 503 so a load balancer stops routing here. The registration feed ends at
// once, so its client (a watcher of every router) does not hold this one
// open for the whole drain. The demand feed ends only once no inference
// request is left (EndDemandFeed): a request still held here waits for its
// model to wake, and the autoscaler that wakes it may follow this feed.
type drainState struct {
	init       sync.Once
	stop       sync.Once
	stopDemand sync.Once
	on         atomic.Bool
	started    chan struct{}
	demandEnd  chan struct{}
}

func (d *drainState) chans() (started, demandEnd chan struct{}) {
	d.init.Do(func() {
		d.started = make(chan struct{})
		d.demandEnd = make(chan struct{})
	})
	return d.started, d.demandEnd
}

// StartDrain marks the server as shutting down. Safe to call more than once.
func (h *Handlers) StartDrain() {
	h.drain.on.Store(true)
	started, _ := h.drain.chans()
	h.drain.stop.Do(func() { close(started) })
}

// EndDemandFeed ends the demand feeds, once no request held here needs
// them. Safe to call more than once.
func (h *Handlers) EndDemandFeed() {
	_, end := h.drain.chans()
	h.drain.stopDemand.Do(func() { close(end) })
}

// Draining reports whether StartDrain was called.
func (h *Handlers) Draining() bool { return h.drain.on.Load() }

// drainStarted returns a channel closed when the server starts draining.
func (h *Handlers) drainStarted() <-chan struct{} {
	started, _ := h.drain.chans()
	return started
}

// demandFeedEnded returns a channel closed by EndDemandFeed.
func (h *Handlers) demandFeedEnded() <-chan struct{} {
	_, end := h.drain.chans()
	return end
}
