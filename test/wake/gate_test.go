// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package wake_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/shared"
	"hivenet_router/internal/wake"
)

// clock is a settable time source.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// startOfHour is a time exactly on an hour boundary.
var startOfHour = time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)

func localGate(perOwner, total int, pending func(string) bool) (*wake.Gate, *clock) {
	c := &clock{t: startOfHour}
	g := wake.NewGate(perOwner, total, nil, pending)
	g.SetClock(c.now)
	return g, c
}

const ttl = time.Minute

func TestGate_DisabledAlwaysStarts(t *testing.T) {
	var nilGate *wake.Gate
	if nilGate.Enabled() || wake.NewGate(0, 0, nil, nil).Enabled() {
		t.Fatal("a gate with no limit must be disabled")
	}
	g := wake.NewGate(0, 0, nil, nil)
	for i := 0; i < 10; i++ {
		if d := g.Start(context.Background(), "m", "o", ttl); d.Verdict != shared.WakeStarted {
			t.Fatalf("start %d: %v", i, d.Verdict)
		}
	}
}

// A wake in progress here is joined for free: the mark this router set, or
// requests it already holds for the pool.
func TestGate_LocalJoin(t *testing.T) {
	held := map[string]bool{"held": true}
	g, c := localGate(1, 0, func(p string) bool { return held[p] })
	ctx := context.Background()
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("first: %v", d.Verdict)
	}
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("same pool while waking: %v, want joined", d.Verdict)
	}
	if d := g.Start(ctx, "held", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("a pool with held requests: %v, want joined", d.Verdict)
	}
	if d := g.Start(ctx, "m2", "o", ttl); d.Verdict != shared.WakeRefused || d.Scope != wake.ScopeOwner {
		t.Fatalf("second wake over a limit of 1: %+v", d)
	}
	// The mark expires: a failed wake is not joined forever, and it counts.
	c.add(2 * ttl)
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeRefused {
		t.Fatalf("after the mark expired: %v, want refused (the owner's one wake is used)", d.Verdict)
	}
	// Woken ends the wake at once.
	g2, _ := localGate(5, 0, nil)
	g2.Start(ctx, "m", "o", ttl)
	g2.Woken(ctx, "m")
	if d := g2.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("after Woken: %v, want a new wake", d.Verdict)
	}
}

// The sliding hour: two wakes at 10:00 with a limit of 2. In the next hour
// they weigh 2 × (1 − elapsed): at 11:15 1.5 (one more would make 2.5, over
// the limit), at 11:30 1, when one more fits; Retry-After says when.
func TestGate_SlidingHour(t *testing.T) {
	g, c := localGate(2, 0, nil)
	ctx := context.Background()
	g.Start(ctx, "a", "o", ttl)
	g.Start(ctx, "b", "o", ttl)
	d := g.Start(ctx, "c", "o", ttl)
	if d.Verdict != shared.WakeRefused {
		t.Fatalf("third wake: %v", d.Verdict)
	}
	// At 10:00 with 2 in the current hour a wake frees up at 11:30
	// (2 × (1 − 0.5) + 1 = 2): 90 minutes, capped at an hour.
	if d.RetryAfter != time.Hour {
		t.Errorf("Retry-After %v, want the 1h cap", d.RetryAfter)
	}
	c.add(time.Hour + 15*time.Minute) // 11:15: estimate 2 × 0.75 = 1.5
	d = g.Start(ctx, "c", "o", ttl)
	if d.Verdict != shared.WakeRefused {
		t.Fatalf("at 11:15: %v, want refused (1.5 + 1 > 2)", d.Verdict)
	}
	if d.RetryAfter != 15*time.Minute {
		t.Errorf("Retry-After at 11:15 = %v, want 15m (free at 11:30)", d.RetryAfter)
	}
	c.add(15 * time.Minute) // 11:30: estimate 1
	if d := g.Start(ctx, "c", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("at 11:30: %v, want started", d.Verdict)
	}
	c.add(2 * time.Hour) // the counts are gone
	for _, p := range []string{"x", "y"} {
		if d := g.Start(ctx, p, "o", ttl); d.Verdict != shared.WakeStarted {
			t.Fatalf("two hours later: %v", d.Verdict)
		}
	}
}

// Retry-After is at least 30 seconds.
func TestGate_RetryAfterFloor(t *testing.T) {
	g, c := localGate(1, 0, nil)
	ctx := context.Background()
	g.Start(ctx, "a", "o", ttl)
	c.add(time.Hour + 59*time.Minute + 50*time.Second) // 10 s before the wake fades out
	d := g.Start(ctx, "b", "o", ttl)
	if d.Verdict != shared.WakeRefused || d.RetryAfter != 30*time.Second {
		t.Fatalf("%+v, want refused with the 30 s floor", d)
	}
}

// Each owner has its own count; the total counts every owner.
func TestGate_OwnersAndTotal(t *testing.T) {
	g, _ := localGate(1, 3, nil)
	ctx := context.Background()
	for i, o := range []string{"a", "b", "c"} {
		if d := g.Start(ctx, "m"+o, o, ttl); d.Verdict != shared.WakeStarted {
			t.Fatalf("owner %d: %v", i, d.Verdict)
		}
	}
	if d := g.Start(ctx, "md", "d", ttl); d.Verdict != shared.WakeRefused || d.Scope != wake.ScopeTotal {
		t.Fatalf("fourth owner over the total of 3: %+v", d)
	}
	if d := g.Start(ctx, "ma2", "a", ttl); d.Scope != wake.ScopeOwner {
		t.Fatalf("owner a over both limits: scope %q, want owner", d.Scope)
	}
}

// fakeSite is a SiteWakes that answers with check, or fails.
type fakeSite struct {
	mu     sync.Mutex
	fail   bool
	check  shared.WakeCheck
	size   int
	starts int
	ends   int
	renews int
}

func (f *fakeSite) StartWake(context.Context, string, string, int, int, time.Duration) (shared.WakeCheck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts++
	if f.fail {
		return shared.WakeCheck{}, errors.New("store down")
	}
	return f.check, nil
}

func (f *fakeSite) RenewWake(context.Context, string, time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews++
	return nil
}

func (f *fakeSite) EndWake(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ends++
	return nil
}

func (f *fakeSite) Size() int { return f.size }

func TestGate_SiteDecides(t *testing.T) {
	site := &fakeSite{check: shared.WakeCheck{Verdict: shared.WakeRefused, Owner: shared.HourCounts{Current: 4}, Elapsed: 0.5}, size: 2}
	g := wake.NewGate(4, 0, site, nil)
	d := g.Start(context.Background(), "m", "o", ttl)
	if d.Verdict != shared.WakeRefused || d.Scope != wake.ScopeOwner {
		t.Fatalf("%+v, want the site's refusal", d)
	}
	// 4 in the current hour at :30, limit 4: free once the estimate is 3
	// in the next hour, at 4 × (1 − f) = 3 → f = 0.25: 30 + 15 minutes.
	if d.RetryAfter != 45*time.Minute {
		t.Errorf("Retry-After %v, want 45m", d.RetryAfter)
	}
	site.check = shared.WakeCheck{Verdict: shared.WakeJoined}
	if d := g.Start(context.Background(), "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("%v, want joined", d.Verdict)
	}
	// Woken tells the site once, however many released requests report it.
	for range 5 {
		g.Woken(context.Background(), "m")
	}
	if site.ends != 1 {
		t.Errorf("EndWake called %d times, want 1", site.ends)
	}
}

// With the store down, each router enforces its share of each limit: a limit
// of 3 across 2 routers is ceil(3/2) = 2 here.
func TestGate_StoreDownUsesShare(t *testing.T) {
	site := &fakeSite{fail: true, size: 2}
	g := wake.NewGate(3, 0, site, nil)
	g.SetClock(func() time.Time { return startOfHour })
	ctx := context.Background()
	for _, p := range []string{"a", "b"} {
		if d := g.Start(ctx, p, "o", ttl); d.Verdict != shared.WakeStarted {
			t.Fatalf("%s: %v", p, d.Verdict)
		}
	}
	if d := g.Start(ctx, "c", "o", ttl); d.Verdict != shared.WakeRefused {
		t.Fatalf("third wake over the share of 2: %v", d.Verdict)
	}
	// A limit of 1 is never shared below 1.
	g1 := wake.NewGate(1, 0, &fakeSite{fail: true, size: 5}, nil)
	if d := g1.Start(ctx, "a", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("a limit of 1 across 5 routers: %v, want one wake", d.Verdict)
	}
}

// A join renews this router's mark: a retry after the first request's mark
// expired, but within a mark TTL of the last join, still joins for free.
// Without the renewal, it would start (and pay for) a second wake.
func TestGate_JoinRenewsLocalMark(t *testing.T) {
	g, c := localGate(2, 0, nil)
	ctx := context.Background()
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("first: %v", d.Verdict)
	}
	c.add(ttl - time.Second)
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("join before the mark expired: %v", d.Verdict)
	}
	c.add(30 * time.Second) // past the first mark, within ttl of the join
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("retry within ttl of the last join: %v, want joined (no second wake)", d.Verdict)
	}
	c.add(ttl + time.Second) // past every renewal
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeStarted {
		t.Fatalf("after the last mark expired: %v, want a new wake", d.Verdict)
	}
}

// A join through requests this router holds renews the site's mark too,
// without counting, at most once every few seconds per pool.
func TestGate_LocalJoinRenewsSiteMark(t *testing.T) {
	site := &fakeSite{check: shared.WakeCheck{Verdict: shared.WakeStarted}, size: 2}
	c := &clock{t: startOfHour}
	g := wake.NewGate(2, 0, site, func(string) bool { return true })
	g.SetClock(c.now)
	ctx := context.Background()
	for range 5 {
		if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
			t.Fatalf("held here: %v, want joined", d.Verdict)
		}
	}
	if site.starts != 0 || site.renews != 1 {
		t.Fatalf("starts %d renews %d, want 0 and 1 (throttled)", site.starts, site.renews)
	}
	c.add(6 * time.Second)
	g.Start(ctx, "m", "o", ttl)
	if site.renews != 2 {
		t.Errorf("renews %d after the throttle window, want 2", site.renews)
	}
}

// The join found by the locked recheck (the store down, a request of this
// router held for the pool between Start's first check and the count)
// renews this router's mark like any join: once that request is no longer
// held, a retry within the mark TTL still joins.
func TestGate_LockedRecheckJoinRenewsMark(t *testing.T) {
	site := &fakeSite{fail: true, size: 1}
	var calls int
	var mu sync.Mutex
	pending := func(string) bool {
		mu.Lock()
		defer mu.Unlock()
		calls++
		return calls == 2 // held only when the locked recheck looks
	}
	c := &clock{t: startOfHour}
	g := wake.NewGate(1, 0, site, pending)
	g.SetClock(c.now)
	ctx := context.Background()
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("held at the recheck: %v, want joined", d.Verdict)
	}
	c.add(ttl / 2)
	if d := g.Start(ctx, "m", "o", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("retry within the mark TTL of the join: %v, want joined", d.Verdict)
	}
}
