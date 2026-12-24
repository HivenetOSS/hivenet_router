// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package wake holds requests for a model that is scaled to zero until an
// agent for it is healthy again.
//
// Holds are per pool: the poolKey the Holder and the Feed take is the pool
// key (domain.PoolKey), which is the model name itself for the shared pool
// and the model plus the reservation for a reserved one. Two owners serving
// a model of the same name in their own reservations never wake or fill
// each other.
//
// The router never starts or stops models. It holds the request, publishes
// how many distinct requests are waiting for each model (the pending demand),
// and releases them when an agent serving the model registers. A released
// request stays in the pending demand until the model starts answering it, so
// the demand also shows the requests still waiting for capacity right after
// the wake. An external autoscaler reads the pending demand and scales the
// model.
package wake

import (
	"context"
	"sync"
	"time"
)

// Outcome is how a hold ended.
type Outcome string

const (
	// Woken: an agent for the model is healthy; serve the request.
	Woken Outcome = "woken"
	// Expired: the hold budget ran out before the model woke.
	Expired Outcome = "expired"
	// Full: a hold limit is reached (the owner's share of the model, per
	// caller or in total).
	Full Outcome = "full"
	// Gone: the client went away during the hold.
	Gone Outcome = "gone"
)

// Options configure one hold.
type Options struct {
	// Budget is the longest the request is held. Required (> 0).
	Budget time.Duration
	// KeepAlive, when > 0, calls OnKeepAlive after the request has been held
	// that long, and again at the same interval, so the connection carries
	// bytes while the model wakes. An error from OnKeepAlive ends the hold
	// as Gone.
	KeepAlive   time.Duration
	OnKeepAlive func() error
	// Owner is the tenant the request belongs to (the owner of its API
	// key). The model's PerModel slots are shared fairly among the owners
	// holding requests for it (see Limits). Requests with no owner ("")
	// count as one owner.
	Owner string
}

// Limits bound how many requests a Holder holds at once. Each must be > 0.
//
// PerModel is shared fairly among owners: while n owners hold requests for a
// model, an owner may hold at most PerModel / n of them (at least 1), counting
// the owner that asks. An owner alone may use all of them. A request already
// held is never pushed out when another owner arrives: the owner over its new
// share is refused new holds until it is back within it.
type Limits struct {
	PerModel  int // per model (per pool key), shared fairly among owners
	PerCaller int // per caller (API key) and model, so one caller cannot fill a model's share; not applied to caller ""
	Total     int // across all models, which bounds the memory held requests use
}

// Holder holds requests per model. It is safe for concurrent use.
type Holder struct {
	limits   Limits
	healthy  func(poolKey string) int
	poll     time.Duration
	onDone   func(poolKey string, outcome Outcome, held time.Duration)
	onChange func(poolKey string)

	mu     sync.Mutex
	total  int // requests held now, all models
	models map[string]*modelHold
}

type modelHold struct {
	holds   int               // requests held now, duplicates included
	callers map[string]int    // caller → requests held now
	owners  map[string]int    // owner → requests held now
	demand  map[[2]string]int // distinct (caller, request ID) → requests held or released and not yet answered
	wake    chan struct{}     // closed by Wake, then replaced
	stop    chan struct{}     // closes the health poll; nil while no request is held
}

// NewHolder returns a Holder bounded by limits. healthy reports how many
// healthy agents serve a model; a hold ends as Woken as soon as it is above
// zero. onDone, if not nil, is called when a hold ends, with how long the
// request was held (0 for Full).
func NewHolder(limits Limits, healthy func(poolKey string) int, onDone func(poolKey string, outcome Outcome, held time.Duration)) *Holder {
	return &Holder{
		limits:  limits,
		healthy: healthy,
		poll:    time.Second,
		onDone:  onDone,
		models:  make(map[string]*modelHold),
	}
}

// SetPollInterval sets how often the model's health is rechecked between
// wake-ups. Wake releases holds at once; the poll covers an agent becoming
// healthy without registering again. There is one poll per model while it
// has held requests, not one per request. Call it before the first Hold. For tests.
func (h *Holder) SetPollInterval(d time.Duration) { h.poll = d }

// SetOnChange sets fn to be called, outside the Holder's lock, each time a
// model's pending demand may have changed: a request entered it or left it.
// Call it before the first Hold.
func (h *Holder) SetOnChange(fn func(poolKey string)) { h.onChange = fn }

func (h *Holder) changed(poolKey string) {
	if h.onChange != nil {
		h.onChange(poolKey)
	}
}

// Hold holds the calling request until the model has a healthy agent
// (Woken), the budget runs out (Expired), ctx ends (Gone), or OnKeepAlive
// fails (Gone). It returns Full at once when a limit is reached.
//
// caller identifies the client (its API key; "" when unknown, which has no
// per-caller limit) and requestID the request: the
// client's own ID when it sent one, else the router's. In the pending
// demand, holds with the same caller and request ID (a client retrying the
// same request) count once; another caller's request with the same ID
// counts separately.
//
// The hold limits count a request only while it is held. The pending demand
// counts a Woken request until the caller calls the returned release, which
// it does when the model starts answering the request or the request ends.
// For any other outcome the request has already left the demand, and
// release does nothing. release may be called more than once.
func (h *Holder) Hold(ctx context.Context, poolKey, caller, requestID string, opts Options) (Outcome, func()) {
	start := time.Now()
	key := [2]string{caller, requestID}
	wake, ok := h.enter(poolKey, caller, opts.Owner, key)
	if !ok {
		h.done(poolKey, Full, 0)
		return Full, func() {}
	}
	h.changed(poolKey)
	outcome := h.wait(ctx, poolKey, wake, opts)
	h.leave(poolKey, caller, opts.Owner)
	h.done(poolKey, outcome, time.Since(start))
	if outcome != Woken {
		h.leaveDemand(poolKey, key)
		h.changed(poolKey)
		return outcome, func() {}
	}
	var once sync.Once
	return Woken, func() {
		once.Do(func() {
			h.leaveDemand(poolKey, key)
			h.changed(poolKey)
		})
	}
}

func (h *Holder) wait(ctx context.Context, poolKey string, wake <-chan struct{}, opts Options) Outcome {
	budget := time.NewTimer(opts.Budget)
	defer budget.Stop()
	var keepAlive <-chan time.Time
	if opts.KeepAlive > 0 && opts.OnKeepAlive != nil {
		t := time.NewTicker(opts.KeepAlive)
		defer t.Stop()
		keepAlive = t.C
	}
	for {
		// Checked after entering the hold, so an agent that registered
		// between the caller's check and now is never missed.
		if h.healthy(poolKey) > 0 {
			return Woken
		}
		select {
		case <-wake:
			wake = h.wakeChan(poolKey)
		case <-keepAlive:
			if err := opts.OnKeepAlive(); err != nil {
				return Gone
			}
		case <-budget.C:
			if h.healthy(poolKey) > 0 {
				return Woken
			}
			return Expired
		case <-ctx.Done():
			return Gone
		}
	}
}

// Wake releases every request held for poolKey so it rechecks the pool's
// health now. Call it when an agent of the pool registers.
func (h *Holder) Wake(poolKey string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m, ok := h.models[poolKey]; ok {
		close(m.wake)
		m.wake = make(chan struct{})
	}
}

// Held returns how many requests are held now, all pools, each request
// counted on its own (a client's retries of one request count each, unlike
// the pending demand).
func (h *Holder) Held() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.total
}

// Demand returns the pending demand, keyed by pool key: for every pool with
// requests held, or released and not yet answered, how many distinct
// requests there are.
func (h *Holder) Demand() map[string]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]int, len(h.models))
	for poolKey, m := range h.models {
		out[poolKey] = len(m.demand)
	}
	return out
}

// Pending reports whether this router holds requests for poolKey, or has
// released ones still in its pending demand: a wake of the pool is under
// way here.
func (h *Holder) Pending(poolKey string) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	m, ok := h.models[poolKey]
	return ok && (m.holds > 0 || len(m.demand) > 0)
}

// overShare reports whether owner already holds its fair share of m:
// PerModel divided among the owners holding requests for it. An owner that
// holds nothing is never over its share (each owner gets at least one slot
// while the model has room). Called with h.mu held.
func (h *Holder) overShare(m *modelHold, owner string) bool {
	held := m.owners[owner]
	return held > 0 && held >= h.limits.PerModel/len(m.owners)
}

// full reports whether a request of caller and owner for poolKey would be
// refused by a hold limit (Full). Called with h.mu held.
func (h *Holder) full(poolKey, caller, owner string) bool {
	m, ok := h.models[poolKey]
	return h.total >= h.limits.Total || (ok && (m.holds >= h.limits.PerModel ||
		h.overShare(m, owner) ||
		(caller != "" && m.callers[caller] >= h.limits.PerCaller)))
}

// RefuseIfFull reports whether Hold would refuse a request of caller and
// owner for poolKey now (Full), holding nothing. A refusal is counted like
// Hold's. It lets a caller check the hold limits before a step that must
// not run for a request that is not held (the wake limits); a slot can
// still be taken in between, and Hold then answers Full.
func (h *Holder) RefuseIfFull(poolKey, caller, owner string) bool {
	h.mu.Lock()
	full := h.full(poolKey, caller, owner)
	h.mu.Unlock()
	if full {
		h.done(poolKey, Full, 0)
	}
	return full
}

func (h *Holder) enter(poolKey, caller, owner string, key [2]string) (<-chan struct{}, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.full(poolKey, caller, owner) {
		return nil, false
	}
	m, ok := h.models[poolKey]
	if !ok {
		m = &modelHold{
			callers: make(map[string]int),
			owners:  make(map[string]int),
			demand:  make(map[[2]string]int),
			wake:    make(chan struct{}),
		}
		h.models[poolKey] = m
	}
	if m.stop == nil {
		// The first request held: poll the model's health until none is.
		m.stop = make(chan struct{})
		go h.pollHealth(poolKey, m.stop)
	}
	h.total++
	m.holds++
	m.callers[caller]++
	m.owners[owner]++
	m.demand[key]++
	return m.wake, true
}

// leave ends a hold: the request no longer counts against the hold limits.
func (h *Holder) leave(poolKey, caller, owner string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := h.models[poolKey]
	h.total--
	m.holds--
	if m.callers[caller]--; m.callers[caller] == 0 {
		delete(m.callers, caller)
	}
	if m.owners[owner]--; m.owners[owner] == 0 {
		delete(m.owners, owner)
	}
	if m.holds == 0 {
		// Released requests still in the demand need no health poll.
		close(m.stop)
		m.stop = nil
	}
	h.removeIfIdle(poolKey, m)
}

// leaveDemand removes the request from the pending demand.
func (h *Holder) leaveDemand(poolKey string, key [2]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := h.models[poolKey]
	if m.demand[key]--; m.demand[key] == 0 {
		delete(m.demand, key)
	}
	h.removeIfIdle(poolKey, m)
}

// removeIfIdle removes the model's entry once no request is held or counted
// in its demand, so the state never grows with the number of models ever
// held. Called with h.mu held.
func (h *Holder) removeIfIdle(poolKey string, m *modelHold) {
	if m.holds == 0 && len(m.demand) == 0 {
		delete(h.models, poolKey)
	}
}

// pollHealth wakes the model's held requests when an agent for it is
// healthy, until stop is closed (when no request is held any more). It covers an agent that becomes healthy
// without registering again, which calls Wake.
func (h *Holder) pollHealth(poolKey string, stop <-chan struct{}) {
	t := time.NewTicker(h.poll)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if h.healthy(poolKey) > 0 {
				h.Wake(poolKey)
			}
		}
	}
}

func (h *Holder) wakeChan(poolKey string) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.models[poolKey].wake
}

func (h *Holder) done(poolKey string, outcome Outcome, held time.Duration) {
	if h.onDone != nil {
		h.onDone(poolKey, outcome, held)
	}
}
