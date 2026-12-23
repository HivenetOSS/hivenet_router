// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package wake

import (
	"context"
	"math"
	"sync"
	"time"

	"hivenet_router/internal/shared"
)

// SiteWakes decides wakes for every router of the site together
// (*shared.Store). Size is the routers of the site, never fewer than the
// configured minimum: the share of each limit a router enforces alone
// while the store does not answer is the limit divided by it.
type SiteWakes interface {
	StartWake(ctx context.Context, pool, owner string, perOwner, total int, markTTL time.Duration) (shared.WakeCheck, error)
	EndWake(ctx context.Context, pool string) error
	Size() int
}

// Scopes of a wake refusal: the owner's own limit, or the limit for all
// owners together.
const (
	ScopeOwner = "owner"
	ScopeTotal = "total"
)

// Retry-After bounds of a wake refusal: a wake rarely frees up within half
// a minute, and never later than an hour (the window).
const (
	minWakeRetry = 30 * time.Second
	maxWakeRetry = time.Hour
)

// Decision is the Gate's answer for a request that would wake a model.
type Decision struct {
	Verdict shared.WakeVerdict
	// Scope is the limit that refused the request (ScopeOwner or
	// ScopeTotal, the owner's when both did); "" unless refused.
	Scope string
	// RetryAfter is when a wake is expected to free up; 0 unless refused.
	RetryAfter time.Duration
}

// Gate limits how many models are woken from zero per sliding hour: per
// owner (the tenant of the API key) and for all owners together. Only the
// request that starts a wake counts; requests that join a wake in progress
// are free, whoever owns them. A sliding hour is approximated with two fixed
// hours: the current one plus the previous one weighted by the part of it
// still inside the window.
//
// With a shared store the site decides as one (SiteWakes.StartWake). When
// the store does not answer, or without one, the router decides alone: it
// counts locally, against its share of each limit while a store is
// configured (limit ÷ routers, at least 1) and the whole limit without one,
// and a wake is in progress while this router started it or holds requests
// for the pool. It is safe for concurrent use.
type Gate struct {
	perOwner, total int
	site            SiteWakes                 // nil: this router alone
	pending         func(poolKey string) bool // this router holds requests for the pool
	now             func() time.Time

	mu     sync.Mutex
	owners map[string]*hourCount
	all    hourCount
	waking map[string]time.Time // pool key → until when this router's wake mark holds
	ended  map[string]time.Time // pool key → when Woken last told the site
}

// endEvery bounds how often Woken removes a pool's site mark: the requests
// a wake releases all report it at once, and one removal is enough.
const endEvery = time.Second

// hourCount is one scope's local counts for the current and previous fixed
// hours.
type hourCount struct {
	hour      int64
	cur, prev int
}

// roll moves the counts to hour.
func (h *hourCount) roll(hour int64) {
	switch hour {
	case h.hour:
	case h.hour + 1:
		h.hour, h.prev, h.cur = hour, h.cur, 0
	default:
		h.hour, h.prev, h.cur = hour, 0, 0
	}
}

// NewGate returns a Gate allowing perOwner wakes per owner and total wakes
// in all per sliding hour (0 = no limit), site-wide through site when it is
// not nil. pending reports whether this router holds requests for a pool
// (Holder.Pending); it may be nil.
func NewGate(perOwner, total int, site SiteWakes, pending func(poolKey string) bool) *Gate {
	return &Gate{
		perOwner: perOwner,
		total:    total,
		site:     site,
		pending:  pending,
		now:      time.Now,
		owners:   make(map[string]*hourCount),
		waking:   make(map[string]time.Time),
		ended:    make(map[string]time.Time),
	}
}

// SetClock replaces the clock of the local decision. For tests.
func (g *Gate) SetClock(now func() time.Time) { g.now = now }

// Enabled reports whether any limit is set. A nil Gate is disabled.
func (g *Gate) Enabled() bool { return g != nil && (g.perOwner > 0 || g.total > 0) }

// Start decides for a request of owner that finds poolKey at zero. markTTL
// is how long a started wake counts as in progress without news of it (the
// hold budget plus a margin): long enough to cover the wake, short enough
// that a wake that failed is not joined forever.
//
// A wake this router is already part of is joined before the site is
// asked: while it holds requests for the pool (or started the wake itself
// on its own), the pool is waking here, even if another router saw it up
// first and removed the site's mark.
func (g *Gate) Start(ctx context.Context, poolKey, owner string, markTTL time.Duration) Decision {
	if !g.Enabled() {
		return Decision{Verdict: shared.WakeStarted}
	}
	if g.wakingHere(poolKey) {
		return Decision{Verdict: shared.WakeJoined}
	}
	if g.site != nil {
		// A call that times out after the script ran falls back to the
		// local decision below, which may count the same wake once more
		// (on this router's share only). Accepted: it errs on the side of
		// refusing, and only while the store is slow.
		if c, err := g.site.StartWake(ctx, poolKey, owner, g.perOwner, g.total, markTTL); err == nil {
			return g.decision(c)
		}
	}
	return g.startLocal(poolKey, owner, markTTL)
}

// wakingHere reports whether this router is part of a wake of poolKey in
// progress: its own unexpired mark, or requests it holds for the pool.
func (g *Gate) wakingHere(poolKey string) bool {
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if until, ok := g.waking[poolKey]; ok && now.Before(until) {
		return true
	}
	return g.pending != nil && g.pending(poolKey)
}

// Woken tells the Gate that poolKey has a healthy agent: its wake is over,
// so the next time it is at zero the wake counts again. Best effort.
func (g *Gate) Woken(ctx context.Context, poolKey string) {
	if !g.Enabled() {
		return
	}
	now := g.now()
	g.mu.Lock()
	delete(g.waking, poolKey)
	last, seen := g.ended[poolKey]
	tell := g.site != nil && (!seen || now.Sub(last) >= endEvery)
	if tell {
		g.ended[poolKey] = now
	}
	for pool, t := range g.ended {
		if now.Sub(t) >= endEvery {
			delete(g.ended, pool)
		}
	}
	g.mu.Unlock()
	if tell {
		_ = g.site.EndWake(ctx, poolKey)
	}
}

// decision turns the site's answer into a Decision.
func (g *Gate) decision(c shared.WakeCheck) Decision {
	if c.Verdict != shared.WakeRefused {
		return Decision{Verdict: c.Verdict}
	}
	return refusal(c.Owner, c.Total, c.Elapsed, g.perOwner, g.total)
}

// startLocal is Start without the store.
func (g *Gate) startLocal(poolKey, owner string, markTTL time.Duration) Decision {
	now := g.now()
	perOwner, total := g.perOwner, g.total
	if g.site != nil {
		perOwner, total = share(perOwner, g.site.Size()), share(total, g.site.Size())
	}
	hour := now.UnixMilli() / time.Hour.Milliseconds()
	elapsed := float64(now.UnixMilli()-hour*time.Hour.Milliseconds()) / float64(time.Hour.Milliseconds())

	g.mu.Lock()
	defer g.mu.Unlock()
	// Checked again under the lock that counts: two requests racing past
	// Start's check must not both start the wake.
	if until, ok := g.waking[poolKey]; ok && now.Before(until) {
		return Decision{Verdict: shared.WakeJoined}
	}
	if g.pending != nil && g.pending(poolKey) {
		return Decision{Verdict: shared.WakeJoined}
	}
	o := g.owners[owner]
	if o == nil {
		o = &hourCount{hour: hour}
	}
	o.roll(hour)
	g.all.roll(hour)
	oc := shared.HourCounts{Current: o.cur, Previous: o.prev}
	tc := shared.HourCounts{Current: g.all.cur, Previous: g.all.prev}
	if over(oc, elapsed, perOwner) || over(tc, elapsed, total) {
		return refusal(oc, tc, elapsed, perOwner, total)
	}
	o.cur++
	g.all.cur++
	g.owners[owner] = o
	g.waking[poolKey] = now.Add(markTTL)
	g.forget(hour, now)
	return Decision{Verdict: shared.WakeStarted}
}

// forget drops the owners whose counts no longer weigh on the window, and
// the expired marks. Called with g.mu held.
func (g *Gate) forget(hour int64, now time.Time) {
	for owner, o := range g.owners {
		if o.hour < hour-1 || (o.hour == hour-1 && o.cur == 0) {
			delete(g.owners, owner)
		}
	}
	for pool, until := range g.waking {
		if !now.Before(until) {
			delete(g.waking, pool)
		}
	}
}

// share is one router's share of a limit across n routers: at least 1, so
// a router alone with a small limit can still wake a model.
func share(limit, n int) int {
	if limit <= 0 {
		return 0
	}
	return max(1, int(math.Ceil(float64(limit)/float64(max(n, 1)))))
}

// over reports whether one more wake would take the sliding estimate past
// limit (0 = no limit).
func over(c shared.HourCounts, elapsed float64, limit int) bool {
	return limit > 0 && estimate(c, elapsed)+1 > float64(limit)
}

func estimate(c shared.HourCounts, elapsed float64) float64 {
	return float64(c.Current) + float64(c.Previous)*(1-elapsed)
}

// refusal builds the Decision for a request refused on the given counts.
func refusal(owner, total shared.HourCounts, elapsed float64, perOwner, totalLimit int) Decision {
	d := Decision{Verdict: shared.WakeRefused, Scope: ScopeTotal}
	if over(owner, elapsed, perOwner) {
		d.Scope = ScopeOwner
	}
	wait := max(untilFree(owner, elapsed, perOwner), untilFree(total, elapsed, totalLimit))
	d.RetryAfter = min(max(wait, minWakeRetry), maxWakeRetry)
	return d
}

// untilFree is how long until one more wake fits under limit, if nothing
// else is counted meanwhile: the previous hour's weight fades as the window
// slides, and at the next hour the current hour becomes the previous one.
func untilFree(c shared.HourCounts, elapsed float64, limit int) time.Duration {
	if !over(c, elapsed, limit) {
		return 0
	}
	room := float64(limit) - 1 // the estimate must fall to this
	// Within the current hour, only the previous hour's weight falls.
	if c.Previous > 0 {
		need := (estimate(c, elapsed) - room) / float64(c.Previous) // fraction of an hour
		if elapsed+need <= 1 {
			return time.Duration(need * float64(time.Hour))
		}
	}
	// In the next hour: Current becomes the previous hour.
	rest := time.Duration((1 - elapsed) * float64(time.Hour))
	if c.Current <= 0 || float64(c.Current) <= room {
		return rest
	}
	return rest + time.Duration((1-room/float64(c.Current))*float64(time.Hour))
}
