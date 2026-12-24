// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"hivenet_router/internal/shared"
	"hivenet_router/internal/wake"
)

const markTTL = time.Minute

// The site decides together: a wake started on one router is joined, free,
// on the other; the owner's limit holds across routers; EndWake lets the
// next wake count again.
func TestWakeAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	ctx := context.Background()
	start := func(r int, pool, owner string) shared.WakeVerdict {
		t.Helper()
		c, err := rs[r].store.StartWake(ctx, pool, owner, 2, 0, markTTL)
		if err != nil {
			t.Fatalf("StartWake: %v", err)
		}
		return c.Verdict
	}
	if v := start(0, "m", "acme"); v != shared.WakeStarted {
		t.Fatalf("first: %v", v)
	}
	if v := start(1, "m", "globex"); v != shared.WakeJoined {
		t.Fatalf("other router, other owner, same pool: %v, want joined", v)
	}
	if v := start(1, "m2", "acme"); v != shared.WakeStarted {
		t.Fatalf("second wake of acme: %v", v)
	}
	if v := start(0, "m3", "acme"); v != shared.WakeRefused {
		t.Fatalf("third wake of acme across routers: %v, want refused", v)
	}
	if v := start(0, "m3", "globex"); v != shared.WakeStarted {
		t.Fatalf("globex joined for free and still has its wakes: %v", v)
	}
	if err := rs[1].store.EndWake(ctx, "m3"); err != nil {
		t.Fatal(err)
	}
	if v := start(0, "m3", "globex"); v != shared.WakeStarted {
		t.Fatalf("after EndWake the next wake counts again: %v", v)
	}
	if v := start(0, "m4", "globex"); v != shared.WakeRefused {
		t.Fatalf("globex's third wake: %v, want refused", v)
	}
	// A refusal and a join write no count of their own.
	if mr.Exists("hivenet:{pc}:wake:owner:nobody") {
		t.Error("a refusal created an owner count")
	}
}

// The refusal carries the counts and the store's position in the hour, and
// the counts slide with the store's clock: the previous hour fades out.
func TestWakeSlidingHourOnTheStoreClock(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 1)
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	mr.SetTime(base.Add(30 * time.Minute))
	for _, p := range []string{"a", "b"} {
		if c, err := rs[0].store.StartWake(ctx, p, "o", 2, 0, markTTL); err != nil || c.Verdict != shared.WakeStarted {
			t.Fatalf("%s: %+v %v", p, c, err)
		}
	}
	c, err := rs[0].store.StartWake(ctx, "c", "o", 2, 0, markTTL)
	if err != nil || c.Verdict != shared.WakeRefused {
		t.Fatalf("third: %+v %v", c, err)
	}
	if c.Owner.Current != 2 || c.Owner.Previous != 0 || c.Elapsed < 0.49 || c.Elapsed > 0.51 {
		t.Errorf("refusal %+v, want 2 in the current hour at half past", c)
	}
	mr.SetTime(base.Add(time.Hour + 15*time.Minute)) // 2 × 0.75 + 1 > 2
	if c, _ := rs[0].store.StartWake(ctx, "c", "o", 2, 0, markTTL); c.Verdict != shared.WakeRefused || c.Owner.Previous != 2 {
		t.Fatalf("at 11:15: %+v, want refused with 2 in the previous hour", c)
	}
	mr.SetTime(base.Add(time.Hour + 30*time.Minute)) // 2 × 0.5 + 1 = 2
	if c, _ := rs[0].store.StartWake(ctx, "c", "o", 2, 0, markTTL); c.Verdict != shared.WakeStarted {
		t.Fatalf("at 11:30: %+v, want started", c)
	}
	// The total counts every owner.
	if c, _ := rs[0].store.StartWake(ctx, "d", "other", 0, 1, markTTL); c.Verdict != shared.WakeRefused || c.Total.Current != 1 {
		t.Fatalf("total limit 1 with one wake this hour: %+v, want refused", c)
	}
}

// N requests on each of two routers for the same cold pool, and for other
// pools of the same owner over its limit: exactly one starts each pool's
// wake, the rest join for free, and exactly the limit's worth of pools start.
func TestWakeConcurrentRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	ctx := context.Background()
	const limit, pools, perPool = 3, 6, 10
	var started, joined, refused atomic.Int64
	startedPool := make([]atomic.Int64, pools)
	var wg sync.WaitGroup
	for p := 0; p < pools; p++ {
		for i := 0; i < perPool; i++ {
			wg.Add(1)
			go func(p, i int) {
				defer wg.Done()
				c, err := rs[i%2].store.StartWake(ctx, fmt.Sprintf("pool-%d", p), "acme", limit, 0, markTTL)
				if err != nil {
					t.Errorf("StartWake: %v", err)
					return
				}
				switch c.Verdict {
				case shared.WakeStarted:
					started.Add(1)
					startedPool[p].Add(1)
				case shared.WakeJoined:
					joined.Add(1)
				default:
					refused.Add(1)
				}
			}(p, i)
		}
	}
	wg.Wait()
	if started.Load() != limit {
		t.Fatalf("%d wakes started, want exactly %d", started.Load(), limit)
	}
	for p := range startedPool {
		if n := startedPool[p].Load(); n > 1 {
			t.Errorf("pool-%d started %d times", p, n)
		}
	}
	// Every request for a started pool other than the starter joined.
	if joined.Load() != limit*(perPool-1) {
		t.Errorf("%d joined, want %d", joined.Load(), limit*(perPool-1))
	}
}

// With Valkey gone the gate decides locally, with this router's share of
// the limit (the last known site size); the site's counts are not seen.
func TestWakeGateFallsBackWhenTheStoreFails(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	ctx := context.Background()
	g := wake.NewGate(4, 0, rs[0].store, nil)
	if d := g.Start(ctx, "a", "o", markTTL); d.Verdict != shared.WakeStarted {
		t.Fatalf("with the store: %v", d.Verdict)
	}
	if !mr.Exists("hivenet:{pc}:wake:mark:a") {
		t.Fatal("the site mark was not set")
	}
	mr.Close()
	waitFor(t, 5*time.Second, "the store to be seen down", func() bool {
		_, err := rs[0].store.StartWake(ctx, "probe", "o", 4, 0, markTTL)
		return err != nil
	})
	// Share: ceil(4 / 2) = 2 local wakes.
	for _, p := range []string{"b", "c"} {
		if d := g.Start(ctx, p, "o", markTTL); d.Verdict != shared.WakeStarted {
			t.Fatalf("local %s: %v", p, d.Verdict)
		}
	}
	if d := g.Start(ctx, "d", "o", markTTL); d.Verdict != shared.WakeRefused {
		t.Fatalf("third local wake over the share of 2: %v", d.Verdict)
	}
}

// Router B still holds requests for m when router A, released first, ends
// the wake and removes the site mark. A new request on B, from the owner
// that started the wake and is at its limit, joins: B is still waiting on
// that very wake.
func TestWakeJoinedWhileHeldElsewhere(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	ctx := context.Background()
	ga := wake.NewGate(1, 0, rs[0].store, func(string) bool { return false })
	gb := wake.NewGate(1, 0, rs[1].store, func(p string) bool { return p == "m" })
	if d := ga.Start(ctx, "m", "acme", markTTL); d.Verdict != shared.WakeStarted {
		t.Fatalf("A starts: %v", d.Verdict)
	}
	if d := gb.Start(ctx, "m", "acme", markTTL); d.Verdict != shared.WakeJoined {
		t.Fatalf("B joins: %v", d.Verdict)
	}
	ga.Woken(ctx, "m")
	if mr.Exists("hivenet:{pc}:wake:mark:m") {
		t.Fatal("A's release did not remove the mark")
	}
	if d := gb.Start(ctx, "m", "acme", markTTL); d.Verdict != shared.WakeJoined {
		t.Fatalf("B, still holding requests for m: %+v, want joined", d)
	}
}

// A request that joins a wake renews its mark, so a client retrying after
// its hold expired (a cold start slower than the hold budget) still joins.
func TestWakeJoinRenewsTheMark(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 1)
	ctx := context.Background()
	start := func(pool, owner string) shared.WakeVerdict {
		t.Helper()
		c, err := rs[0].store.StartWake(ctx, pool, owner, 1, 0, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return c.Verdict
	}
	if v := start("m", "acme"); v != shared.WakeStarted {
		t.Fatalf("start: %v", v)
	}
	mr.FastForward(8 * time.Second)
	if v := start("m", "acme"); v != shared.WakeJoined {
		t.Fatalf("at 8 s: %v, want joined", v)
	}
	mr.FastForward(8 * time.Second) // 16 s after the start, 8 s after the join
	if v := start("m", "acme"); v != shared.WakeJoined {
		t.Fatalf("at 16 s, after a join at 8 s: %v, want joined (the join renewed the mark)", v)
	}
	mr.FastForward(11 * time.Second)
	if v := start("m", "acme"); v != shared.WakeRefused {
		t.Fatalf("after the mark expired: %v, want refused (acme's one wake is used)", v)
	}
}

// A router that joins a wake through the requests it holds, without asking
// the site, still renews the site's mark: past the starting request's mark,
// a request on another router joins the wake instead of being counted again
// (here, refused: the owner's one wake is used).
func TestWakeLocalJoinRenewsTheSiteMark(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	ctx := context.Background()
	const ttl = 10 * time.Second
	ga := wake.NewGate(1, 0, rs[0].store, func(p string) bool { return p == "m" })
	gb := wake.NewGate(1, 0, rs[1].store, func(string) bool { return false })
	if c, err := rs[0].store.StartWake(ctx, "m", "acme", 1, 0, ttl); err != nil || c.Verdict != shared.WakeStarted {
		t.Fatalf("A starts: %v %v", c.Verdict, err)
	}
	mr.FastForward(8 * time.Second)
	if d := ga.Start(ctx, "m", "acme", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("A, holding requests for m: %v, want joined", d.Verdict)
	}
	if pttl := mr.TTL("hivenet:{pc}:wake:mark:m"); pttl <= 2*time.Second {
		t.Fatalf("site mark TTL %v after A's local join, want renewed to about %v", pttl, ttl)
	}
	mr.FastForward(8 * time.Second) // 16 s after the start, 8 s after A's join
	if d := gb.Start(ctx, "m", "acme", ttl); d.Verdict != shared.WakeJoined {
		t.Fatalf("B at 16 s: %+v, want joined (A's join renewed the site mark)", d)
	}
}
