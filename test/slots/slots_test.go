// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package slots_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/slots"
)

// shares is a fake share per pool that a test can change; it counts calls.
type shares struct {
	mu    sync.Mutex
	m     map[string]int
	calls atomic.Int64
}

func (s *shares) get(pool string) int {
	s.calls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[pool]
}

func (s *shares) set(pool string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[pool] = n
}

var far = time.Now().Add(time.Hour)

// take acquires a slot at once or fails the test.
func take(t *testing.T, s *slots.Slots, pool string) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	release, ok := s.Acquire(ctx, far, pool)
	if !ok {
		total, over, held := s.InUse(pool)
		t.Fatalf("pool %s: no slot (total %d, overflow %d, pool %d)", pool, total, over, held)
	}
	return release
}

// blocked checks that pool gets no slot within 100 ms.
func blocked(t *testing.T, s *slots.Slots, pool string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if release, ok := s.Acquire(ctx, far, pool); ok {
		release()
		t.Fatalf("pool %s got a slot, want it to wait", pool)
	}
}

// waiting starts an Acquire in the background and waits until it is queued;
// the channel gets its release (nil when it gave up).
func waiting(t *testing.T, s *slots.Slots, pool string, deadline time.Time) <-chan func() {
	t.Helper()
	before := s.Waiting()
	out := make(chan func(), 1)
	go func() {
		release, ok := s.Acquire(context.Background(), deadline, pool)
		if !ok {
			release = nil
		}
		out <- release
	}()
	end := time.Now().Add(time.Second)
	for s.Waiting() == before && time.Now().Before(end) {
		time.Sleep(time.Millisecond)
	}
	return out
}

func got(t *testing.T, w <-chan func(), within time.Duration, what string) func() {
	t.Helper()
	select {
	case r := <-w:
		if r == nil {
			t.Fatalf("%s: gave up", what)
		}
		return r
	case <-time.After(within):
		t.Fatalf("%s: no slot within %v", what, within)
		return nil
	}
}

func notYet(t *testing.T, w <-chan func(), what string) {
	t.Helper()
	select {
	case <-w:
		t.Fatalf("%s: ended early", what)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestShare checks how a pool's share follows what bounds it at admission.
func TestShare(t *testing.T) {
	for _, c := range []struct {
		name                                     string
		replicas, maxInflight, budget, kv, deflt int
		admitted                                 bool
		want                                     int
	}{
		{"no replica", 0, 37, 0, 0, 8, true, 0},
		{"max_inflight", 2, 37, 0, 0, 8, true, 74},
		{"max_inflight wins over a budget", 2, 37, 400000, 900000, 8, true, 74},
		{"policy token budget", 2, 0, 400000, 0, 8, true, slots.Unbounded},
		{"engine KV size", 3, 0, 0, 900000, 8, true, slots.Unbounded},
		{"a token budget does not bound exempt requests", 3, 0, 400000, 900000, 8, false, 24},
		{"max_inflight for exempt requests too", 2, 37, 400000, 0, 8, false, 74},
		{"nothing: the default", 3, 0, 0, 0, 8, true, 24},
		{"default disabled", 3, 0, 0, 0, 0, true, 0},
	} {
		if got := slots.Share(c.replicas, c.maxInflight, c.budget, c.kv, c.deflt, c.admitted); got != c.want {
			t.Errorf("%s: share %d, want %d", c.name, got, c.want)
		}
	}
}

// TestExemptKey checks that the requests the admission gate did not bound
// are counted apart from their pool's admitted ones.
func TestExemptKey(t *testing.T) {
	pool, exempt := slots.SplitExempt(slots.Exempt("m\x1facme"))
	if pool != "m\x1facme" || !exempt {
		t.Fatalf("SplitExempt(Exempt) = %q %v", pool, exempt)
	}
	if pool, exempt := slots.SplitExempt("m"); pool != "m" || exempt {
		t.Fatalf("SplitExempt(m) = %q %v", pool, exempt)
	}
	sh := &shares{m: map[string]int{"m": 2, slots.Exempt("m"): 1}}
	s := slots.New(1, sh.get)
	take(t, s, "m")
	take(t, s, "m")
	take(t, s, slots.Exempt("m"))
	if _, _, held := s.InUse("m"); held != 2 {
		t.Fatalf("admitted held %d, want 2: exempt requests are counted apart", held)
	}
}

// TestSlots_GlobalLimitAloneWithoutShares checks the behaviour without
// shares: the global limit bounds every pool together, as before pools.
func TestSlots_GlobalLimitAloneWithoutShares(t *testing.T) {
	s := slots.New(2, nil)
	r1 := take(t, s, "a")
	take(t, s, "b")
	blocked(t, s, "a")
	r1()
	take(t, s, "a")
}

// TestSlots_WithinShareNeverWaits is the noisy-neighbour case: pool a has
// used its share and the whole limit, and pool b still gets every slot of
// its share at once.
func TestSlots_WithinShareNeverWaits(t *testing.T) {
	sh := &shares{m: map[string]int{"a": 4, "b": 3}}
	s := slots.New(2, sh.get)
	for range 6 { // a: 4 within its share, 2 above it (the limit)
		take(t, s, "a")
	}
	blocked(t, s, "a") // above its share, the overflow at the limit
	for range 3 {
		take(t, s, "b") // within its share: at once
	}
	if total, over, held := s.InUse("b"); total != 9 || over != 2 || held != 3 {
		t.Fatalf("in use %d, overflow %d, b %d; want 9, 2 and 3", total, over, held)
	}
	blocked(t, s, "b") // b at its share, the overflow at the limit
}

// TestSlots_InShareLoadLeavesTheLimitFree checks that slots taken within a
// share do not count against the limit: a pool with no share (a request
// served by an external provider) still gets the limit's slots while another
// pool uses more than the limit within its own share.
func TestSlots_InShareLoadLeavesTheLimitFree(t *testing.T) {
	sh := &shares{m: map[string]int{"busy": 10}}
	s := slots.New(2, sh.get)
	for range 10 {
		take(t, s, "busy")
	}
	take(t, s, "byok")
	take(t, s, "byok")
	blocked(t, s, "byok")
}

// TestSlots_ReleaseWakesTheFirstWaiter checks that an overflow slot freed by
// any pool goes to the first waiter, at once (well under the 1 s recheck).
func TestSlots_ReleaseWakesTheFirstWaiter(t *testing.T) {
	sh := &shares{m: map[string]int{"a": 0}}
	s := slots.New(1, sh.get)
	ra := take(t, s, "a")
	w := waiting(t, s, "b", far)
	notYet(t, w, "b")
	ra()
	got(t, w, 400*time.Millisecond, "b after a's release")
}

// TestSlots_FIFO checks that waiters get the overflow in arrival order, and
// that a newcomer does not pass the queue.
func TestSlots_FIFO(t *testing.T) {
	s := slots.New(1, nil)
	r := take(t, s, "x")
	w1 := waiting(t, s, "p1", far)
	w2 := waiting(t, s, "p2", far)
	w3 := waiting(t, s, "p3", far)
	r()
	r1 := got(t, w1, 400*time.Millisecond, "first waiter")
	notYet(t, w2, "second waiter")
	blocked(t, s, "late") // a newcomer queues behind w2 and w3, then gives up
	r1()
	r2 := got(t, w2, 400*time.Millisecond, "second waiter")
	notYet(t, w3, "third waiter")
	r2()
	got(t, w3, 400*time.Millisecond, "third waiter")
}

// TestSlots_GiveUpPassesTheTurn checks that when the first waiter leaves,
// the next one gets the free slot.
func TestSlots_GiveUpPassesTheTurn(t *testing.T) {
	s := slots.New(1, nil)
	r := take(t, s, "x")
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan bool, 1)
	go func() { _, ok := s.Acquire(ctx, far, "p1"); first <- ok }()
	for s.Waiting() != 1 {
		time.Sleep(time.Millisecond)
	}
	w2 := waiting(t, s, "p2", far)
	r() // the slot is free, the turn is p1's
	cancel()
	if ok := <-first; ok {
		// p1 took the slot before it saw the cancel: release it.
		t.Log("p1 took the slot before leaving")
		return
	}
	got(t, w2, 400*time.Millisecond, "second waiter after the first left")
}

// TestSlots_OwnReleaseBringsBackWithinShare checks that a pool at its share
// gets the slot its own request frees, without the overflow.
func TestSlots_OwnReleaseBringsBackWithinShare(t *testing.T) {
	sh := &shares{m: map[string]int{"a": 1}}
	s := slots.New(1, sh.get)
	take(t, s, "x") // the overflow at the limit
	ra := take(t, s, "a")
	w := waiting(t, s, "a", far)
	notYet(t, w, "a's second request")
	ra()
	got(t, w, 400*time.Millisecond, "a's second request after its own release")
}

// TestSlots_ShareGrowsWithReplicas checks that a waiter notices a share that
// grew (a replica joined) without any slot being released.
func TestSlots_ShareGrowsWithReplicas(t *testing.T) {
	sh := &shares{m: map[string]int{"a": 1}}
	s := slots.New(1, sh.get)
	take(t, s, "x")
	take(t, s, "a")
	w := waiting(t, s, "a", far)
	sh.set("a", 2)
	got(t, w, 3*time.Second, "the waiter after its share grew")
}

// TestSlots_ReleaseWakesOneWaiter checks that a release does not wake every
// waiter: with many waiters, the share is read about once per handover, not
// once per waiter per release.
func TestSlots_ReleaseWakesOneWaiter(t *testing.T) {
	sh := &shares{m: map[string]int{}}
	s := slots.New(1, sh.get)
	r := take(t, s, "x")
	const n = 200
	outs := make([]<-chan func(), n)
	for i := range outs {
		outs[i] = waiting(t, s, "p", far)
	}
	sh.calls.Store(0)
	r()
	for i := range outs { // each served in turn hands its slot on
		got(t, outs[i], 900*time.Millisecond, "waiter")()
	}
	// One read per handover, plus a few from the 1 s recheck at most.
	if c := sh.calls.Load(); c > 3*n {
		t.Fatalf("%d share reads for %d handovers: waiters are woken all together", c, n)
	}
}

// TestSlots_DeadlineAndCancel checks that a waiter gives up at its deadline
// or when its client leaves, and that giving up holds no slot.
func TestSlots_DeadlineAndCancel(t *testing.T) {
	s := slots.New(1, nil)
	take(t, s, "a")
	start := time.Now()
	if _, ok := s.Acquire(context.Background(), time.Now().Add(100*time.Millisecond), "a"); ok {
		t.Fatal("got a slot past the limit")
	}
	if d := time.Since(start); d < 90*time.Millisecond || d > time.Second {
		t.Errorf("gave up after %v, want about the 100 ms deadline", d)
	}
	if _, ok := s.Acquire(context.Background(), time.Now().Add(-time.Second), "a"); ok {
		t.Fatal("got a slot with a past deadline")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() { _, ok := s.Acquire(ctx, far, "a"); done <- ok }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("got a slot after the cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("the cancel did not end the wait")
	}
	if total, _, _ := s.InUse("a"); total != 1 || s.Waiting() != 0 {
		t.Fatalf("in use %d, waiting %d; want 1 and 0: failed waits hold nothing", total, s.Waiting())
	}
}

// TestSlots_ReleaseTwice checks that a second release does nothing.
func TestSlots_ReleaseTwice(t *testing.T) {
	s := slots.New(2, nil)
	r := take(t, s, "a")
	take(t, s, "a")
	r()
	r()
	if total, over, held := s.InUse("a"); total != 1 || over != 1 || held != 1 {
		t.Fatalf("in use %d, overflow %d, a %d; want 1, 1 and 1", total, over, held)
	}
}

// TestSlots_NewcomerWaitsBehindTheQueue checks the arrival order at the
// moment it matters: an overflow slot is free, the first waiter has been
// woken but has not taken it yet, and a newcomer arrives. The newcomer must
// not take the first waiter's slot.
func TestSlots_NewcomerWaitsBehindTheQueue(t *testing.T) {
	gate := make(chan struct{})
	var queued atomic.Bool
	share := func(pool string) int {
		if pool == "first" && queued.Load() {
			<-gate // the woken first waiter is held before it takes the slot
		}
		return 0
	}
	s := slots.New(1, share)
	r := take(t, s, "x")
	w := waiting(t, s, "first", far)
	queued.Store(true)
	r() // wakes "first", which stops in share()
	time.Sleep(20 * time.Millisecond)
	blocked(t, s, "newcomer") // the free slot is first's turn
	close(gate)
	got(t, w, 400*time.Millisecond, "first waiter")
}

// TestSlots_JoinOrderIsTheQueueOrder checks that the order of Join, not the
// order in which the waits start, decides who gets the overflow first: the
// processor joins in dequeue order and waits in goroutines it does not
// order.
func TestSlots_JoinOrderIsTheQueueOrder(t *testing.T) {
	s := slots.New(1, nil)
	r := take(t, s, "x")
	first := s.Join("p1")
	second := s.Join("p2")
	// The second request starts waiting first.
	w2 := make(chan func(), 1)
	go func() { rel, _ := second.Wait(context.Background(), far); w2 <- rel }()
	time.Sleep(20 * time.Millisecond)
	w1 := make(chan func(), 1)
	go func() { rel, _ := first.Wait(context.Background(), far); w1 <- rel }()
	time.Sleep(20 * time.Millisecond)
	r()
	r1 := got(t, w1, 400*time.Millisecond, "the request that joined first")
	notYet(t, w2, "the request that joined second")
	r1()
	got(t, w2, 400*time.Millisecond, "the request that joined second")
}

// TestSlots_OverRequestGetsNoFreeSlot checks that a request whose client
// left, or whose deadline passed, is not given a slot even when one is free,
// and holds nothing afterwards.
func TestSlots_OverRequestGetsNoFreeSlot(t *testing.T) {
	s := slots.New(2, nil)
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := s.Acquire(gone, far, "a"); ok {
		t.Fatal("a request whose client left got a free slot")
	}
	if _, ok := s.Acquire(context.Background(), time.Now().Add(-time.Second), "a"); ok {
		t.Fatal("a request past its deadline got a free slot")
	}
	// A waiter that wakes after its deadline gets nothing either.
	r1 := take(t, s, "x")
	r2 := take(t, s, "x")
	tk := s.Join("a")
	short := time.Now().Add(30 * time.Millisecond)
	time.Sleep(60 * time.Millisecond) // the deadline passes before it waits
	r1()
	if _, ok := tk.Wait(context.Background(), short); ok {
		t.Fatal("a request past its deadline got the freed slot")
	}
	r2()
	if total, _, _ := s.InUse("a"); total != 0 || s.Waiting() != 0 {
		t.Fatalf("in use %d, waiting %d; want 0 and 0", total, s.Waiting())
	}
}
