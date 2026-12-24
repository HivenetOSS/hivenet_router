// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package wake_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/wake"
)

// demandSource is a fake demand the feed reads.
type demandSource struct {
	mu sync.Mutex
	m  map[string]wake.DemandEntry
}

func (d *demandSource) set(model string, pending, active int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.m[model] = wake.DemandEntry{Pending: pending, Active: active}
}

func (d *demandSource) drop(model string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.m, model)
}

func (d *demandSource) read() map[string]wake.DemandEntry {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[string]wake.DemandEntry, len(d.m))
	for k, v := range d.m {
		out[k] = v
	}
	return out
}

// startFeed runs a feed whose safety-net tick is too slow to matter, so
// only Notify publishes, and waits for its first publication.
func startFeed(t *testing.T, src *demandSource) *wake.Feed {
	t.Helper()
	f := wake.NewFeed(src.read, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go f.Run(ctx)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		snap, _, unsub := f.SubscribePools() // every pool, so it counts them all
		unsub()
		if len(snap) == len(src.read()) {
			return f
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("feed did not publish its first snapshot")
	return nil
}

func next(t *testing.T, ch <-chan wake.DemandEntry) wake.DemandEntry {
	t.Helper()
	select {
	case e, ok := <-ch:
		if !ok {
			t.Fatal("channel closed")
		}
		return e
	case <-time.After(time.Second):
		t.Fatal("no event within 1s")
		return wake.DemandEntry{}
	}
}

func quiet(t *testing.T, ch <-chan wake.DemandEntry) {
	t.Helper()
	select {
	case e := <-ch:
		t.Fatalf("unexpected event %+v", e)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestFeed_SnapshotThenChanges checks the subscriber's view: every model
// at once, then one event per change, and nothing when nothing changed.
func TestFeed_SnapshotThenChanges(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("b", 0, 0)
	src.set("a", 0, 1)
	f := startFeed(t, src)

	snap, ch, cancel := f.Subscribe()
	defer cancel()
	if len(snap) != 2 || snap[0].Model != "a" || snap[1].Model != "b" || snap[0].Active != 1 {
		t.Fatalf("snapshot = %+v, want a (active 1) then b", snap)
	}

	src.set("b", 1, 0)
	f.Notify()
	if e := next(t, ch); e.Model != "b" || e.Pending != 1 || e.Active != 0 || e.TS.IsZero() {
		t.Errorf("event = %+v, want b pending 1 with a timestamp", e)
	}

	f.Notify() // nothing changed
	quiet(t, ch)

	src.set("b", 0, 1) // woke: the request got its agent
	f.Notify()
	if e := next(t, ch); e.Model != "b" || e.Pending != 0 || e.Active != 1 {
		t.Errorf("event = %+v, want b pending 0 active 1", e)
	}
}

// TestFeed_RemovedModel checks that a model leaving the sibling map is
// announced once, then forgotten.
func TestFeed_RemovedModel(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 0, 0)
	f := startFeed(t, src)
	_, ch, cancel := f.Subscribe()
	defer cancel()

	src.drop("a")
	f.Notify()
	if e := next(t, ch); e.Model != "a" || !e.Removed || e.Pending != 0 {
		t.Errorf("event = %+v, want a removed", e)
	}
	if snap, _, c := f.Subscribe(); len(snap) != 0 {
		c()
		t.Errorf("snapshot after removal = %+v, want empty", snap)
	} else {
		c()
	}
}

// TestFeed_SlowSubscriberIsDropped checks that a subscriber that stops
// reading is cut off instead of blocking the feed, and that the others keep
// receiving.
func TestFeed_SlowSubscriberIsDropped(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 0, 0)
	f := startFeed(t, src)
	_, slow, cancelSlow := f.Subscribe()
	defer cancelSlow()
	_, fast, cancelFast := f.Subscribe()
	defer cancelFast()

	for i := 1; i <= 300; i++ {
		src.set("a", i, 0)
		f.Notify()
		if e := next(t, fast); e.Pending != i {
			t.Fatalf("fast subscriber got %+v, want pending %d", e, i)
		}
	}
	closed := false
	for !closed {
		select {
		case _, ok := <-slow:
			closed = !ok
		case <-time.After(time.Second):
			t.Fatal("slow subscriber was not dropped")
		}
	}
	cancelSlow() // safe after the drop
}

// TestFeed_TickCatchesUnnotifiedChange checks the safety net: a change
// nothing notified (an agent turning unhealthy) still reaches subscribers.
func TestFeed_TickCatchesUnnotifiedChange(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 0, 1)
	f := wake.NewFeed(src.read, 10*time.Millisecond)
	// Subscribe before Run, so Run's first publication is the first event
	// whenever it runs, instead of racing with the change below.
	_, ch, unsub := f.Subscribe()
	defer unsub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	if e := next(t, ch); e.Active != 1 {
		t.Fatalf("first event = %+v, want active 1", e)
	}

	src.set("a", 0, 0) // nothing notifies: only the tick can see it
	if e := next(t, ch); e.Active != 0 {
		t.Errorf("event = %+v, want active 0", e)
	}
}

// TestFeed_StopClosesSubscribers checks that stopping the feed ends every
// stream, so clients reconnect to the next router process.
func TestFeed_StopClosesSubscribers(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	f := wake.NewFeed(src.read, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	_, ch, unsub := f.Subscribe()
	defer unsub()
	cancel()
	<-done
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("got an event, want a closed channel")
		}
	case <-time.After(time.Second):
		t.Fatal("channel not closed after stop")
	}
}

// TestHold_OnChangeFollowsDemand checks the holder's hook: it fires when a
// request enters the demand and again when it leaves it, so the feed is told
// at once.
func TestHold_OnChangeFollowsDemand(t *testing.T) {
	h, f, _ := newHolder(t, 10)
	var mu sync.Mutex
	var calls []string
	h.SetOnChange(func(model string) {
		mu.Lock()
		calls = append(calls, model)
		mu.Unlock()
	})
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(calls)
	}

	out := hold(t, h, context.Background(), "m", "r1", long)
	if n := count(); n != 1 {
		t.Fatalf("calls after entering = %d, want 1", n)
	}
	f.set("m", 1)
	h.Wake("m")
	outcome(t, out, time.Second)
	deadline := time.Now().Add(time.Second)
	for count() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := count(); n != 2 {
		t.Errorf("calls after release = %d, want 2", n)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, m := range calls {
		if m != "m" {
			t.Errorf("call for %q, want m", m)
		}
	}
}

// TestFeed_MarkRoutedThrottled checks the traffic signal: the first routed
// request of a model sends an event with last_routed, and more requests
// within RoutedGranularity send nothing, so a busy model does not flood the
// stream.
func TestFeed_MarkRoutedThrottled(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 0, 1)
	f := startFeed(t, src)
	_, ch, cancel := f.Subscribe()
	defer cancel()

	before := time.Now().UTC()
	f.MarkRouted("a")
	e := next(t, ch)
	if e.Model != "a" || e.LastRouted.Before(before.Add(-time.Second)) {
		t.Fatalf("event = %+v, want a with last_routed set", e)
	}
	for range 100 {
		f.MarkRouted("a")
	}
	quiet(t, ch)

	f.MarkRouted("not-wakeable") // a model the feed does not report
	quiet(t, ch)
}

// TestFeed_SubscribeAfterStopIsClosed checks that a client subscribing after
// the feed stopped (the router is shutting down, the HTTP server still
// serves) gets a closed channel, so its stream ends and it reconnects to the
// next router process instead of hanging on a frozen snapshot.
func TestFeed_SubscribeAfterStopIsClosed(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	f := wake.NewFeed(src.read, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	cancel()
	<-done

	_, ch, unsub := f.Subscribe()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("got an event, want a closed channel")
		}
	case <-time.After(time.Second):
		t.Fatal("channel not closed when subscribing after stop")
	}
	unsub()
	unsub() // safe to call again
}

// TestFeed_NilIsNoop checks that a nil feed (hold at zero disabled) can be
// notified and marked without a guard at every call site.
func TestFeed_NilIsNoop(t *testing.T) {
	var f *wake.Feed
	f.Notify()
	f.MarkRouted("m")
}

// TestFeed_ReportsThePool checks that SubscribePools keys the demand by
// pool: a reserved pool's entry carries the model and its pool, the shared
// pool's omits the pool, and removing one pool sends a removal for that pool
// only.
func TestFeed_ReportsThePool(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set(domain.PoolKey("m", domain.SharedPool), 1, 0)
	src.set(domain.PoolKey("m", "acme"), 2, 0)
	f := startFeed(t, src)
	snap, changes, unsub := f.SubscribePools()
	defer unsub()
	if len(snap) != 2 {
		t.Fatalf("snapshot %+v, want two entries", snap)
	}
	if snap[0].Model != "m" || snap[0].Pool != "" || snap[0].Pending != 1 {
		t.Errorf("first entry %+v, want the shared pool of m with 1 pending", snap[0])
	}
	if snap[1].Model != "m" || snap[1].Pool != "acme" || snap[1].Pending != 2 {
		t.Errorf("second entry %+v, want acme's pool of m with 2 pending", snap[1])
	}
	b, _ := json.Marshal(snap)
	if !strings.Contains(string(b), `"pool":"acme"`) || strings.Count(string(b), `"pool"`) != 1 {
		t.Errorf("JSON %s: want the pool field on acme's entry only", b)
	}

	src.drop(domain.PoolKey("m", "acme"))
	f.Notify()
	select {
	case e := <-changes:
		if !e.Removed || e.Model != "m" || e.Pool != "acme" {
			t.Fatalf("event %+v, want the removal of acme's pool", e)
		}
	case <-time.After(time.Second):
		t.Fatal("no removal event")
	}
}

// TestFeed_SubscribeSeesTheSharedPoolOnly checks the default subscription,
// the one a consumer written before pools uses: it never sees a reserved
// pool, neither in the snapshot nor in the changes, so a reserved pool's
// demand never overwrites or removes the model's shared entry.
func TestFeed_SubscribeSeesTheSharedPoolOnly(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("m", 0, 0)
	src.set(domain.PoolKey("m", "acme"), 2, 0)
	f := startFeed(t, src)
	snap, changes, unsub := f.Subscribe()
	defer unsub()
	if len(snap) != 1 || snap[0].Model != "m" || snap[0].Pool != "" || snap[0].Pending != 0 {
		t.Fatalf("snapshot %+v, want only m's shared pool", snap)
	}
	// acme's demand changes, then goes away: nothing reaches this subscriber.
	src.set(domain.PoolKey("m", "acme"), 3, 0)
	f.Notify()
	src.drop(domain.PoolKey("m", "acme"))
	f.Notify()
	// A shared change still does.
	src.set("m", 1, 0)
	f.Notify()
	select {
	case e := <-changes:
		if e.Model != "m" || e.Pool != "" || e.Pending != 1 || e.Removed {
			t.Fatalf("event %+v, want m's shared pool with 1 pending", e)
		}
	case <-time.After(time.Second):
		t.Fatal("no shared event")
	}
}

// TestFeed_ForgetsOldRoutedTimes checks that the last routed time of a pool
// the feed no longer reports is dropped after a while, and kept before.
func TestFeed_ForgetsOldRoutedTimes(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	var mu sync.Mutex
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	f := wake.NewFeed(src.read, time.Hour)
	f.SetClock(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)

	acme := domain.PoolKey("m", "acme")
	beta := domain.PoolKey("m", "beta")
	src.set("m", 0, 1) // the shared pool is reported all along
	f.MarkRouted("m")
	f.MarkRouted(acme)
	f.MarkRouted(beta)
	routedAt := clock()
	advance(5 * time.Minute)
	f.MarkRouted(beta) // beta keeps serving; acme stops
	advance(6 * time.Minute)
	f.Notify() // a publish forgets acme's time (11 min old), not beta's (6) nor m's (reported)

	_, changes, unsub := f.SubscribePools()
	defer unsub()
	time.Sleep(50 * time.Millisecond) // let the publish run
	src.set(acme, 1, 0)
	src.set(beta, 1, 0)
	f.Notify()
	got := map[string]wake.DemandEntry{}
	for got["acme"].Model == "" || got["beta"].Model == "" {
		select {
		case e := <-changes:
			got[e.Pool] = e
		case <-time.After(time.Second):
			t.Fatalf("events %+v, want acme and beta", got)
		}
	}
	if !got["acme"].LastRouted.IsZero() {
		t.Errorf("acme last_routed %v, want forgotten", got["acme"].LastRouted)
	}
	snap, _, unsubSnap := f.SubscribePools()
	unsubSnap()
	for _, e := range snap {
		if e.Pool == "" && !e.LastRouted.Equal(routedAt) {
			t.Errorf("shared m last_routed %v, want %v: a reported pool is never forgotten", e.LastRouted, routedAt)
		}
	}
	if want := routedAt.Add(5 * time.Minute); !got["beta"].LastRouted.Equal(want) {
		t.Errorf("beta last_routed %v, want %v", got["beta"].LastRouted, want)
	}
}
