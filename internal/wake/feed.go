// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package wake

import (
	"context"
	"sort"
	"sync"
	"time"

	"hivenet_router/internal/domain"
)

// DemandEntry is one pool's demand on this router: how many distinct
// requests wait for the model in that pool (the pending demand) and how many
// healthy agents of the pool serve it.
type DemandEntry struct {
	Model string `json:"model"`
	// Pool is the reservation the replicas are reserved for, "" (omitted)
	// for the shared pool. A consumer that ignores it adds the pools of a
	// model together, as before pools were reported.
	Pool    string `json:"pool,omitempty"`
	Pending int    `json:"pending"`
	Active  int    `json:"active"`
	// Removed is set on the last event of a model this router no longer
	// holds requests for (it left the sibling map). Its counts are 0.
	Removed bool `json:"removed,omitempty"`
	// LastRouted is the time of the first request for the model routed to
	// an agent at least RoutedGranularity after the previous mark, so a busy
	// model sends at most one event per interval. It may be up to
	// RoutedGranularity older than the latest routed request: an idle
	// timeout built on it must be well above RoutedGranularity. Zero when no
	// request was routed since the router started.
	LastRouted time.Time `json:"last_routed,omitzero"`
	// RoutedSinceWake is how many requests this router sent to an agent of
	// the pool since the pool was last seen at zero here, up to
	// RoutedSinceWakeCap: the signal of a lone wake (a model woken by one
	// or two requests that nothing else uses). Summed over the routers of a
	// site in the first minutes after a wake, few requests mean an
	// autoscaler may put the model back to zero sooner than its usual idle
	// window. Requests only, not tokens. A pool this router has not seen at
	// zero since it started reports the cap (its history is unknown, so it
	// never reads as a lone wake). 0 while the pool is at zero. Always
	// sent, 0 included: an entry without it comes from a router older than
	// the field.
	RoutedSinceWake int       `json:"routed_since_wake"`
	TS              time.Time `json:"ts"`
}

func (e DemandEntry) same(o DemandEntry) bool {
	return e.Pending == o.Pending && e.Active == o.Active && e.LastRouted.Equal(o.LastRouted) &&
		e.RoutedSinceWake == o.RoutedSinceWake
}

// RoutedSinceWakeCap is the most DemandEntry.RoutedSinceWake counts: past
// it a wake is not lone, and the feed sends no more events for it.
const RoutedSinceWakeCap = 10

// RoutedGranularity is how often LastRouted may move: an autoscaler that
// keeps a model up while it serves traffic needs to know it is used, not
// every request.
const RoutedGranularity = 30 * time.Second

// routedForget is how long the last routed time of a pool the feed does not
// report (a reserved pool with no request waiting, a model that is not
// wakeable here) is kept, so the times of pools that stopped serving do not
// pile up.
const routedForget = 10 * time.Minute

// subscriberBuffer is how many events a subscriber may lag behind. A
// subscriber that falls further behind is dropped: its channel closes, and it
// reconnects to get a fresh snapshot instead of a stale backlog.
const subscriberBuffer = 256

// Feed publishes every change of the per-model demand to its subscribers, so
// an external autoscaler hears a wake request at once instead of at its next
// poll. It never decides anything: it reports numbers.
//
// A change is noticed when Notify is called (a request entered or left the
// demand, an agent registered) and, as a safety net, at every tick of Run's
// interval (an agent turning unhealthy, a model entering or leaving the
// sibling map).
type Feed struct {
	source   func() map[string]DemandEntry // keyed by pool key (domain.PoolKey)
	interval time.Duration
	now      func() time.Time
	signal   chan struct{}

	mu   sync.Mutex
	last map[string]DemandEntry
	subs map[chan DemandEntry]bool // channel → it also receives reserved pools
	// stopped is set once Run has returned: a later Subscribe gets a
	// closed channel, so its client reconnects to the next router process.
	stopped bool

	routedMu sync.Mutex
	routed   map[string]time.Time
	// sinceWake counts, per pool seen at zero since the router started,
	// the requests sent to its agents since (MarkSent, capped); guarded by
	// routedMu.
	sinceWake map[string]int
	// routedN counts every request sent per pool (MarkSent), so publish can tell
	// which ones came after it read the pool at zero (routedSinceWake);
	// guarded by routedMu.
	routedN map[string]uint64

	// onWoken, when set, is told each pool this router sees go from no
	// healthy agent to at least one (SetOnWoken); guarded by mu.
	onWoken func(poolKey string)
}

// NewFeed returns a Feed that reads the current demand from source: every
// model that may be held here, with its pending demand and healthy agents.
// interval is the safety-net recheck; it must be > 0.
func NewFeed(source func() map[string]DemandEntry, interval time.Duration) *Feed {
	return &Feed{
		source:   source,
		interval: interval,
		now:      time.Now,
		signal:   make(chan struct{}, 1),
		last:     make(map[string]DemandEntry),
		subs:     make(map[chan DemandEntry]bool),
		routed:   make(map[string]time.Time),

		sinceWake: make(map[string]int),
		routedN:   make(map[string]uint64),
	}
}

// SetOnWoken sets fn to be told, from the feed's goroutine, each pool key it
// sees go from no healthy agent to at least one: the pool woke here. The
// feed rechecks every interval, so fn hears of it within one. fn must not
// block. Safe to call while the feed runs.
func (f *Feed) SetOnWoken(fn func(poolKey string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onWoken = fn
}

// SetClock replaces the feed's clock. Call it before Run. For tests.
func (f *Feed) SetClock(now func() time.Time) { f.now = now }

// MarkRouted records that a request for the pool key (domain.PoolKey: the
// model for the shared pool) was sent to an agent. Called
// on every routed request, so it only takes a lock and compares a time; the
// recorded time moves (and an event is sent) only when at least
// RoutedGranularity passed since the previous mark. A nil Feed does nothing.
func (f *Feed) MarkRouted(poolKey string) {
	if f == nil {
		return
	}
	now := f.now().UTC()
	f.routedMu.Lock()
	prev, ok := f.routed[poolKey]
	moved := !ok || now.Sub(prev) >= RoutedGranularity
	if moved {
		f.routed[poolKey] = now
	}
	f.routedMu.Unlock()
	if moved {
		f.Notify()
	}
}

// MarkSent records that a request for the pool key was sent to an agent of
// the pool, whatever its outcome: the count behind RoutedSinceWake. It is
// called when the request leaves for the agent, not when the response
// ends, so a long request, or one that fails, counts at once. Each attempt
// sent counts: a request retried on another agent of the pool counts
// twice. A nil Feed does nothing.
func (f *Feed) MarkSent(poolKey string) {
	if f == nil {
		return
	}
	f.routedMu.Lock()
	f.routedN[poolKey]++
	// Counted only for a pool seen at zero, and only up to the cap: each
	// count under it is an event, none after.
	moved := false
	if n, known := f.sinceWake[poolKey]; known && n < RoutedSinceWakeCap {
		f.sinceWake[poolKey] = n + 1
		moved = true
	}
	f.routedMu.Unlock()
	if moved {
		f.Notify()
	}
}

// routedSinceWake returns the pool's DemandEntry.RoutedSinceWake, after
// restarting its count when the pool is at zero (active is 0): no agent
// serves it, so the next request routed to it comes after a wake. Holding a
// request notifies the feed, so the pool is seen at zero before the wake
// that request causes. before is the pool's routedN when publish read
// active: requests sent since then, after a wake that publish did not
// see yet, still count.
func (f *Feed) routedSinceWake(poolKey string, active int, before uint64) int {
	f.routedMu.Lock()
	defer f.routedMu.Unlock()
	if active == 0 {
		f.sinceWake[poolKey] = int(min(f.routedN[poolKey]-before, RoutedSinceWakeCap))
	}
	n, known := f.sinceWake[poolKey]
	if !known {
		return RoutedSinceWakeCap
	}
	return n
}

// routedCounts returns a copy of routedN.
func (f *Feed) routedCounts() map[string]uint64 {
	f.routedMu.Lock()
	defer f.routedMu.Unlock()
	out := make(map[string]uint64, len(f.routedN))
	for k, v := range f.routedN {
		out[k] = v
	}
	return out
}

func (f *Feed) lastRouted(poolKey string) time.Time {
	f.routedMu.Lock()
	defer f.routedMu.Unlock()
	return f.routed[poolKey]
}

// Notify asks the feed to recheck the demand now. It never blocks. A nil
// Feed does nothing.
func (f *Feed) Notify() {
	if f == nil {
		return
	}
	select {
	case f.signal <- struct{}{}:
	default:
	}
}

// Run publishes changes until ctx ends.
func (f *Feed) Run(ctx context.Context) {
	t := time.NewTicker(f.interval)
	defer t.Stop()
	f.publish()
	for {
		select {
		case <-ctx.Done():
			f.closeAll()
			return
		case <-f.signal:
			f.publish()
		case <-t.C:
			f.publish()
		}
	}
}

// Subscribe returns the current demand of the shared pool of every model,
// sorted by model, and a channel that receives each later change of it. The
// channel closes when the subscriber falls behind or the feed stops; after
// the feed stopped it is returned already closed. cancel must be called.
//
// Reserved pools are left out: a subscriber written before pools existed
// keys its state by model, and a reserved pool's entries would overwrite the
// shared pool's. SubscribePools includes them.
func (f *Feed) Subscribe() ([]DemandEntry, <-chan DemandEntry, func()) {
	return f.subscribe(false)
}

// SubscribePools is Subscribe with the reserved pools too: one entry per
// model and pool, the pool in DemandEntry.Pool. A reserved pool's entry is
// present while requests wait for it, and is sent as Removed when none is
// left.
func (f *Feed) SubscribePools() ([]DemandEntry, <-chan DemandEntry, func()) {
	return f.subscribe(true)
}

func (f *Feed) subscribe(pools bool) ([]DemandEntry, <-chan DemandEntry, func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan DemandEntry, subscriberBuffer)
	if f.stopped {
		close(ch)
	} else {
		f.subs[ch] = pools
	}
	snapshot := make([]DemandEntry, 0, len(f.last))
	for _, e := range f.last {
		if pools || e.Pool == "" {
			snapshot = append(snapshot, e)
		}
	}
	sortEntries(snapshot)
	return snapshot, ch, func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if _, ok := f.subs[ch]; ok {
			delete(f.subs, ch)
			close(ch)
		}
	}
}

// publish reads the demand and sends every change to every subscriber.
func (f *Feed) publish() {
	before := f.routedCounts() // read before the demand, see routedSinceWake
	cur := f.source()
	now := f.now().UTC()
	f.mu.Lock()
	defer f.mu.Unlock()
	var changes []DemandEntry
	for key, e := range cur {
		e.Model, e.Pool = domain.SplitPoolKey(key)
		e.TS = now
		e.LastRouted = f.lastRouted(key)
		e.RoutedSinceWake = f.routedSinceWake(key, e.Active, before[key])
		old, seen := f.last[key]
		if seen && old.Active == 0 && e.Active > 0 && f.onWoken != nil {
			f.onWoken(key)
		}
		if seen && old.same(e) {
			continue
		}
		f.last[key] = e
		changes = append(changes, e)
	}
	for key := range f.last {
		if _, ok := cur[key]; !ok {
			delete(f.last, key)
			model, pool := domain.SplitPoolKey(key)
			changes = append(changes, DemandEntry{Model: model, Pool: pool, Removed: true, TS: now})
		}
	}
	f.forgetRouted(cur, now)
	if len(changes) == 0 {
		return
	}
	sortEntries(changes)
	for ch, pools := range f.subs {
		for _, e := range changes {
			if !pools && e.Pool != "" {
				continue
			}
			select {
			case ch <- e:
			default:
				// Too far behind: drop it, it resubscribes for a fresh
				// snapshot.
				delete(f.subs, ch)
				close(ch)
			}
			if _, ok := f.subs[ch]; !ok {
				break
			}
		}
	}
}

func (f *Feed) closeAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = true
	for ch := range f.subs {
		delete(f.subs, ch)
		close(ch)
	}
}

// sortEntries sorts entries by model, then by pool (the shared pool first).
func sortEntries(es []DemandEntry) {
	sort.Slice(es, func(i, j int) bool {
		if es[i].Model != es[j].Model {
			return es[i].Model < es[j].Model
		}
		return es[i].Pool < es[j].Pool
	})
}

// forgetRouted drops the last routed time of every pool cur does not report
// that has routed nothing for routedForget, and the count since its wake
// with it (or at once for a pool that routed nothing since it left cur).
func (f *Feed) forgetRouted(cur map[string]DemandEntry, now time.Time) {
	f.routedMu.Lock()
	defer f.routedMu.Unlock()
	for key, t := range f.routed {
		if _, ok := cur[key]; !ok && now.Sub(t) > routedForget {
			delete(f.routed, key)
		}
	}
	gone := func(key string) bool {
		_, reported := cur[key]
		_, routed := f.routed[key]
		return !reported && !routed
	}
	for key := range f.sinceWake {
		if gone(key) {
			delete(f.sinceWake, key)
		}
	}
	for key := range f.routedN {
		if gone(key) {
			delete(f.routedN, key)
		}
	}
}
