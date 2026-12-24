// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package slots bounds the requests a router forwards at once, so one pool's
// backlog never takes the slots another pool needs.
//
// A forward slot is held from the moment a request leaves the worker queue
// until its answer starts (the first byte of a stream, the whole body
// otherwise), including the time it waits for a free slot on one of its
// pool's agents. Each pool (domain.PoolKey: a model and its reservation, the
// shared pool for keys with none) has a share: the requests its healthy
// replicas take at once (see Share). A request within its pool's share takes
// a slot at once, whatever the other pools use. The global limit bounds only
// the slots taken above the shares (the overflow): a request above its
// pool's share takes a slot while the overflow is under the limit, and waits
// otherwise, in arrival order. A pool with no healthy replica keeps the
// share of one replica: its requests are about to fail, or go to the
// client's own provider, and must not wait behind the other pools for that.
//
// The shares add up, so the slots also have a ceiling on all of them
// together (WithCeiling): it protects the router process, whose memory grows
// with every request in flight. At the ceiling a new request is refused at
// once (Ticket.Full), whatever its pool, and nothing waits for it. So that
// one pool cannot bring the router there alone, a pool holds at most half of
// the ceiling within its share, however large the share is.
//
// The share follows the replicas: it is read at every attempt, and a waiting
// request rechecks it every second, so replicas that join raise it and
// replicas that leave lower it for later requests. A request already holding
// a slot keeps it.
package slots

import (
	"container/list"
	"context"
	"math"
	"strings"
	"sync"
	"time"
)

// Unbounded is the share of a pool that something else already bounds (the
// admission gate's token budget): its requests are never stopped here.
const Unbounded = math.MaxInt

// exemptSep marks the requests of a pool that the admission gate did not
// bound (it does not apply to their endpoint, or the pool has no occupancy
// budget): not printable, so it never appears in a model or reservation.
const exemptSep = "\x1e"

// Exempt is the slots key of pool's requests that took no admission
// reservation. They are counted apart, with a share that a token budget
// does not lift (see Share), since no budget bounds them.
func Exempt(pool string) string { return pool + exemptSep }

// SplitExempt returns the pool of a slots key and whether it is Exempt.
func SplitExempt(key string) (pool string, exempt bool) {
	if p, ok := strings.CutSuffix(key, exemptSep); ok {
		return p, true
	}
	return key, false
}

// Share is a pool's share of the forward slots, from what bounds the pool's
// requests in flight at the admission gate:
//   - maxInflight × replicas when the model's policy sets max_inflight;
//   - Unbounded when it does not but a token budget bounds the pool
//     (admitBudgetTokens from the policy, or the KV-cache size the engines
//     report, kvTokens) and the requests went through that budget
//     (admitted): it decides how many of them run;
//   - otherwise defaultPerReplica × replicas, the admission gate's own
//     fallback (0 when it is disabled). Requests the budget did not bound
//     (Exempt) get this too.
//
// A pool with no healthy replica has the share of one replica, never
// Unbounded: nothing of it reaches an agent, and what goes to the client's
// own provider is bounded here alone.
func Share(replicas, maxInflight, admitBudgetTokens, kvTokens, defaultPerReplica int, admitted bool) int {
	switch {
	case replicas <= 0 && maxInflight > 0:
		return maxInflight
	case replicas <= 0:
		return max(defaultPerReplica, 0)
	case maxInflight > 0:
		return maxInflight * replicas
	case admitted && (admitBudgetTokens > 0 || kvTokens > 0):
		return Unbounded
	default:
		return max(defaultPerReplica, 0) * replicas
	}
}

// recheck is how often a waiting request rechecks its pool's share: replicas
// that join raise the share and release nothing.
const recheck = time.Second

// Slots is safe for concurrent use.
type Slots struct {
	limit   int
	ceiling int // on all slots together; 0 = none
	share   func(pool string) int

	mu       sync.Mutex
	total    int              // slots held, all pools
	overflow int              // slots held above a share, all pools
	pools    map[string]*held // pool → slots it holds
	// The requests waiting, in arrival order: all of them, and by pool.
	// Each waiter is in both, so the first of all and the first of a pool
	// are found, and a waiter is removed, without walking the queue.
	waiters *list.List
	byPool  map[string]*list.List
}

type held struct {
	n        int // slots held
	overflow int // of which above the share
}

type waiter struct {
	pool string
	wake chan struct{} // buffered 1: a wake is never lost and never blocks
	// Its places in the queue of all waiters and in its pool's; nil once
	// it has left them.
	all, inPool *list.Element
}

// New returns Slots with the global limit on the overflow (> 0) and share,
// which returns a pool's share (0 or less: none). A nil share gives every
// pool none: the limit then bounds every request, as before pools had
// shares.
func New(limit int, share func(pool string) int) *Slots {
	if share == nil {
		share = func(string) int { return 0 }
	}
	return &Slots{limit: limit, share: share, pools: make(map[string]*held), waiters: list.New(), byPool: make(map[string]*list.List)}
}

// WithCeiling sets the ceiling on all slots together (0 or less: none) and
// returns s. Call it before the slots are used.
func (s *Slots) WithCeiling(n int) *Slots {
	s.ceiling = max(n, 0)
	return s
}

// Ceiling returns the ceiling on all slots together, 0 when there is none.
func (s *Slots) Ceiling() int { return s.ceiling }

// Ticket is a request's place at the slots, taken in arrival order by Join.
type Ticket struct {
	s    *Slots
	pool string
	me   *waiter // nil once a slot is held, or when it never waited
	held bool
	full bool
}

// Full reports that the slots were at their ceiling when the request joined:
// it has no slot and no place in the queue, and Wait returns false at once.
// The caller refuses the request so that the client retries, on another
// router when there is one.
func (t *Ticket) Full() bool { return t.full }

// Join takes the request's place at the slots without waiting: a slot at
// once when its pool is within its share, or when no one waits and the
// overflow has room; otherwise a place at the end of the queue. Call it in
// arrival order (the processor's dequeue loop), then Wait for the slot.
func (s *Slots) Join(pool string) *Ticket {
	share := s.share(pool)
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &Ticket{s: s, pool: pool}
	if s.ceiling > 0 && s.total >= s.ceiling {
		t.full = true
		return t
	}
	if s.take(pool, share, nil) {
		t.held = true
		return t
	}
	t.me = &waiter{pool: pool, wake: make(chan struct{}, 1)}
	t.me.all = s.waiters.PushBack(t.me)
	q := s.byPool[pool]
	if q == nil {
		q = list.New()
		s.byPool[pool] = q
	}
	t.me.inPool = q.PushBack(t.me)
	return t
}

// Acquire is Join then Wait.
func (s *Slots) Acquire(ctx context.Context, deadline time.Time, pool string) (release func(), ok bool) {
	return s.Join(pool).Wait(ctx, deadline)
}

// Wait waits for the ticket's slot. Above its pool's share, the request
// waits behind the ones that joined before it, until the overflow is under
// the limit. It gives up, and returns false, when ctx ends or deadline
// passes, also when a slot is free at that moment: a request that is
// already over is never given one. On true, release must be called when
// the slot is no longer needed; it may be called more than once. Call Wait
// once per ticket.
func (t *Ticket) Wait(ctx context.Context, deadline time.Time) (release func(), ok bool) {
	s := t.s
	if t.full {
		return nil, false
	}
	over := func() bool { return ctx.Err() != nil || !time.Now().Before(deadline) }
	if t.held {
		if over() {
			s.release(t.pool)
			return nil, false
		}
		var once sync.Once
		return func() { once.Do(func() { s.release(t.pool) }) }, true
	}
	var expire *time.Timer
	var tick *time.Ticker
	defer func() {
		if expire != nil {
			expire.Stop()
		}
		if tick != nil {
			tick.Stop()
		}
	}()
	for {
		if over() {
			s.giveUp(t.me)
			return nil, false
		}
		share := s.share(t.pool)
		s.mu.Lock()
		if s.take(t.pool, share, t.me) {
			s.remove(t.me)
			// Pass the turn: slots of the share freed together signal the
			// pool's first waiter once each, and until it has run it is
			// still the first. The next one rechecks, and sleeps again
			// when there is no room for it.
			s.wakeFirst(t.pool)
			s.mu.Unlock()
			var once sync.Once
			return func() { once.Do(func() { s.release(t.pool) }) }, true
		}
		s.mu.Unlock()

		if expire == nil {
			expire = time.NewTimer(time.Until(deadline))
			tick = time.NewTicker(recheck)
		}
		select {
		case <-t.me.wake:
		case <-tick.C:
		case <-expire.C:
		case <-ctx.Done():
		}
	}
}

// take takes a slot for pool if it may, with s.mu held. me is the caller's
// place in the queue (nil when it has not waited): above the share, only the
// first waiter, or a caller when no one waits, may take an overflow slot.
func (s *Slots) take(pool string, share int, me *waiter) bool {
	if s.ceiling > 0 {
		if s.total >= s.ceiling {
			return false
		}
		// One pool never holds more than half of the ceiling within its
		// share: the rest is for the other pools.
		share = min(share, max(s.ceiling/2, 1))
	}
	h := s.pools[pool]
	if h == nil {
		h = &held{}
	}
	switch {
	case h.n-h.overflow < share:
	case s.overflow < s.limit && (s.waiters.Len() == 0 || (me != nil && s.waiters.Front() == me.all)):
		h.overflow++
		s.overflow++
	default:
		return false
	}
	h.n++
	s.total++
	s.pools[pool] = h
	return true
}

func (s *Slots) release(pool string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.pools[pool]
	if h == nil || h.n == 0 {
		return
	}
	h.n--
	s.total--
	// A pool's slots are alike: whichever of its requests ends, it gives back
	// an overflow slot first, if it holds one.
	if h.overflow > 0 {
		h.overflow--
		s.overflow--
		s.wakeFirst("")
	} else {
		// A slot within the share: the pool's first waiter may now be within it.
		s.wakeFirst(pool)
		if s.ceiling > 0 && s.total == s.ceiling-1 {
			// The slots were at their ceiling: the first waiter may have
			// been stopped by that alone.
			s.wakeFirst("")
		}
	}
	if h.n == 0 {
		delete(s.pools, pool)
	}
}

// wakeFirst wakes the first waiter, or the first of pool when pool is not "".
// Called with s.mu held.
func (s *Slots) wakeFirst(pool string) {
	q := s.waiters
	if pool != "" {
		q = s.byPool[pool]
	}
	if q == nil || q.Len() == 0 {
		return
	}
	select {
	case q.Front().Value.(*waiter).wake <- struct{}{}:
	default:
	}
}

// giveUp removes w from the queue.
func (s *Slots) giveUp(w *waiter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(w)
}

// remove takes w out of the queue, with s.mu held. When w was first and an
// overflow slot is free, the next waiter gets its turn.
func (s *Slots) remove(w *waiter) {
	if w == nil || w.all == nil {
		return
	}
	first := s.waiters.Front() == w.all
	s.waiters.Remove(w.all)
	if q := s.byPool[w.pool]; q != nil {
		q.Remove(w.inPool)
		if q.Len() == 0 {
			delete(s.byPool, w.pool)
		}
	}
	w.all, w.inPool = nil, nil
	if first && s.overflow < s.limit {
		s.wakeFirst("")
	}
}

// InUse returns the slots held in total, above the shares (the overflow),
// and by pool.
func (s *Slots) InUse(pool string) (total, overflow, held int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h := s.pools[pool]; h != nil {
		held = h.n
	}
	return s.total, s.overflow, held
}

// Limit returns the global limit on the overflow.
func (s *Slots) Limit() int { return s.limit }

// Waiting returns how many requests wait for a slot.
func (s *Slots) Waiting() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiters.Len()
}
