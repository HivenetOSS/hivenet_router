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

	"hivenet_router/internal/wake"
)

// The lone-wake signal: after the pool was seen at zero, each request sent
// to it counts, with one event per count up to the cap and none after.
func TestFeed_RoutedSinceWake(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 1, 0) // at zero, one request held
	f := startFeed(t, src)
	snap, ch, cancel := f.Subscribe()
	defer cancel()
	if len(snap) != 1 || snap[0].RoutedSinceWake != 0 {
		t.Fatalf("snapshot %+v, want routed_since_wake 0 at zero", snap)
	}

	// The wake: the request is routed before the feed hears the pool is up.
	src.set("a", 0, 1)
	f.MarkSent("a")
	if e := next(t, ch); e.Active != 1 || e.RoutedSinceWake != 1 {
		t.Fatalf("after the waking request: %+v, want active 1, routed_since_wake 1", e)
	}
	f.MarkSent("a")
	if e := next(t, ch); e.RoutedSinceWake != 2 {
		t.Fatalf("second request: %+v, want 2", e)
	}
	for want := 3; want <= wake.RoutedSinceWakeCap; want++ {
		f.MarkSent("a")
		if e := next(t, ch); e.RoutedSinceWake != want {
			t.Fatalf("request %d: %+v", want, e)
		}
	}
	for range 5 {
		f.MarkSent("a")
	}
	quiet(t, ch) // capped: no more events

	// Back at zero: the count starts again.
	src.set("a", 1, 0)
	f.Notify()
	if e := next(t, ch); e.Active != 0 || e.RoutedSinceWake != 0 {
		t.Fatalf("back at zero: %+v, want routed_since_wake 0", e)
	}
	src.set("a", 0, 1)
	f.MarkSent("a")
	if e := next(t, ch); e.RoutedSinceWake != 1 {
		t.Fatalf("after the second wake: %+v, want 1", e)
	}
}

// A pool this router never saw at zero reports the cap: its history is
// unknown, so it never reads as a lone wake.
func TestFeed_RoutedSinceWakeUnknownHistory(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("up", 0, 2)
	f := startFeed(t, src)
	snap, _, cancel := f.Subscribe()
	defer cancel()
	if len(snap) != 1 || snap[0].RoutedSinceWake != wake.RoutedSinceWakeCap {
		t.Fatalf("snapshot %+v, want routed_since_wake %d", snap, wake.RoutedSinceWakeCap)
	}
	b, _ := json.Marshal(snap[0])
	if !strings.Contains(string(b), `"routed_since_wake":10`) {
		t.Errorf("JSON %s, want routed_since_wake", b)
	}
}

// The field is always sent, 0 included, so a missing one means a router
// older than the field.
func TestFeed_RoutedSinceWakeAlwaysSent(t *testing.T) {
	b, _ := json.Marshal(wake.DemandEntry{Model: "a"})
	if !strings.Contains(string(b), `"routed_since_wake":0`) {
		t.Errorf("JSON %s, want routed_since_wake 0", b)
	}
}

// A request routed after the feed read the pool at zero, but before it
// restarted the count (the wake happened in between), still counts.
func TestFeed_RoutedSinceWakeRaceWithTheRead(t *testing.T) {
	var f *wake.Feed
	var mu sync.Mutex
	routeDuringRead := false
	f = wake.NewFeed(func() map[string]wake.DemandEntry {
		mu.Lock()
		route := routeDuringRead
		routeDuringRead = false
		mu.Unlock()
		if route {
			f.MarkSent("a") // routed right after Active was read as 0
		}
		return map[string]wake.DemandEntry{"a": {Active: 0}}
	}, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	_, ch, unsub := f.SubscribePools()
	defer unsub()
	mu.Lock()
	routeDuringRead = true
	mu.Unlock()
	f.Notify()
	deadline := time.After(time.Second)
	for {
		select {
		case e := <-ch:
			if e.RoutedSinceWake == 1 {
				return
			}
		case <-deadline:
			t.Fatal("the request routed during the read was lost by the reset")
		}
	}
}

// The feed tells SetOnWoken each pool it sees go from no healthy agent to
// at least one, and only then.
func TestFeed_OnWoken(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 1, 0)
	src.set("up", 0, 1)
	f := startFeed(t, src)
	woken := make(chan string, 4)
	f.SetOnWoken(func(k string) { woken <- k })
	src.set("a", 0, 1)
	f.Notify()
	select {
	case k := <-woken:
		if k != "a" {
			t.Fatalf("woken %q, want a", k)
		}
	case <-time.After(time.Second):
		t.Fatal("no woken pool")
	}
	src.set("a", 0, 2) // already up: not a wake
	f.Notify()
	select {
	case k := <-woken:
		t.Fatalf("unexpected woken %q", k)
	case <-time.After(50 * time.Millisecond):
	}
}

// The count is of requests sent (MarkSent), whatever their outcome: a
// request still running, or one that failed, counts at once; a successful
// answer (MarkRouted) moves only last_routed.
func TestFeed_RoutedSinceWakeCountsSends(t *testing.T) {
	src := &demandSource{m: map[string]wake.DemandEntry{}}
	src.set("a", 1, 0)
	f := startFeed(t, src)
	_, ch, cancel := f.Subscribe()
	defer cancel()
	src.set("a", 0, 1)
	f.MarkSent("a") // sent, no answer yet
	if e := next(t, ch); e.RoutedSinceWake != 1 || !e.LastRouted.IsZero() {
		t.Fatalf("after a send: %+v, want routed_since_wake 1 and no last_routed yet", e)
	}
	f.MarkRouted("a") // its answer
	if e := next(t, ch); e.RoutedSinceWake != 1 || e.LastRouted.IsZero() {
		t.Fatalf("after the answer: %+v, want routed_since_wake still 1 and last_routed set", e)
	}
	f.MarkSent("a") // a second request that will fail: no MarkRouted
	if e := next(t, ch); e.RoutedSinceWake != 2 {
		t.Fatalf("after a failed send: %+v, want 2", e)
	}
}
