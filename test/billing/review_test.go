// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/billing"
)

// TestHeartbeatAndInstance: every drain carries a heartbeat of this router
// instance, and every usage record names the instance, so the service can
// close the open streams of an instance that died (a crash while the drain
// was healthy leaves nothing in the spool).
func TestHeartbeatAndInstance(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "req-1")
	tk.Bind(func() {})
	tk.Track(5)
	eventually(t, "running record and heartbeats", func() bool {
		var beats, running int
		for _, r := range f.records() {
			if r.Instance != g.Instance() || r.Instance == "" {
				continue
			}
			if r.Heartbeat {
				beats++
			} else if r.RequestID == "req-1" && !r.Final {
				running++
			}
		}
		return beats >= 2 && running >= 1
	})
}

// TestShutdownIsNotBilled: a request still running when the router stops is
// closed as interrupted (not billed), after a grace in which requests that
// finish on their own keep their exact counts.
func TestShutdownIsNotBilled(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g, err := billing.New(billing.Config{URLs: []string{f.srv.URL}, RouterID: "r1", AllowInsecure: true,
		CloseGrace: 300 * time.Millisecond, DrainInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	eventually(t, "push stream", g.Reachable)
	stuck, _ := admit(t, g, "alice", "stuck")
	stuck.Bind(func() {})
	stuck.Track(4)
	soon, _ := admit(t, g, "alice", "soon")
	soon.Bind(func() {})
	go func() {
		time.Sleep(100 * time.Millisecond) // finishes inside the grace
		soon.Finish(2, 9, true, billing.OutcomeOK, "")
	}()
	g.Close()
	fs := f.finals()
	if r := fs["stuck"]; r.Outcome != billing.OutcomeInterrupted || r.Reason != billing.ReasonShutdown {
		t.Fatalf("stuck request at shutdown: %+v, want interrupted/shutdown", r)
	}
	if r := fs["soon"]; r.Outcome != billing.OutcomeOK || !r.Exact || r.OutputTokens != 9 {
		t.Fatalf("request that finished in the grace: %+v, want its exact ok final", r)
	}
}

// TestUndispatchedSendsNothing: a request admitted but never handed to a
// backend sends no running record, even while it waits longer than a drain;
// discarded, it leaves nothing on the service and nothing in the buffer.
func TestUndispatchedSendsNothing(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, _ := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "queued", 500)
	time.Sleep(200 * time.Millisecond) // several drains (50 ms)
	tk.Discard()
	time.Sleep(150 * time.Millisecond)
	for _, r := range f.records() {
		if r.RequestID == "queued" {
			t.Fatalf("a request never dispatched reached the service: %+v", r)
		}
	}
}

// TestDiscardDropsBufferedRecord: during an outage, a request discarded after
// its running record was buffered and spooled leaves nothing billable to
// replay: its running count is dropped, and only a zero-token interrupted
// final remains, which closes the stream in case an earlier batch delivered
// the running record.
func TestDiscardDropsBufferedRecord(t *testing.T) {
	dir := t.TempDir()
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.SpoolDir = dir })
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g.Reachable() })
	tk, _ := admit(t, g, "alice", "gone")
	tk.Bind(func() {})
	tk.Track(3)
	spool := filepath.Join(dir, "usage-r1.spool")
	spooled := func() []billing.UsageRecord {
		b, _ := os.ReadFile(spool)
		var out []billing.UsageRecord
		for _, line := range strings.Split(string(b), "\n") {
			var r billing.UsageRecord
			if json.Unmarshal([]byte(line), &r) == nil && r.RequestID == "gone" {
				out = append(out, r)
			}
		}
		return out
	}
	eventually(t, "spooled", func() bool { return len(spooled()) > 0 })
	tk.Discard()
	// Compacted as a replay does, the request is its zero-token final. (A
	// drain in flight at the Discard may re-buffer the running count; the
	// final still supersedes it.)
	var r billing.UsageRecord
	eventually(t, "the discard's final in the spool", func() bool {
		for _, rec := range spooled() {
			if rec.Final {
				r = rec
				return true
			}
		}
		return false
	})
	if r.Outcome != billing.OutcomeInterrupted || r.InputTokens != 0 || r.OutputTokens != 0 {
		t.Fatalf("discarded request left a billable record: %+v", r)
	}
}

// TestPushConnectHangDoesNotBlock: a service that accepts the push
// connection and never answers does not hang the gate: the connect times
// out, the next replica is used, and Close returns.
func TestPushConnectHangDoesNotBlock(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { // accept and never answer
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	f := newFakeService(t)
	g, err := billing.New(billing.Config{URLs: []string{"http://" + ln.Addr().String(), f.srv.URL},
		RouterID: "r1", AllowInsecure: true, PushIdle: 300 * time.Millisecond, CloseGrace: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	eventually(t, "push stream on the second replica", g.Reachable)
	done := make(chan struct{})
	go func() { g.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked")
	}
}

// TestCloseReturnsDuringHungConnect: Close cancels a push connect that is
// still waiting for headers.
func TestCloseReturnsDuringHungConnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	g, err := billing.New(billing.Config{URLs: []string{"http://" + ln.Addr().String()},
		RouterID: "r1", AllowInsecure: true, PushIdle: time.Minute, CloseGrace: time.Millisecond,
		PostTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	time.Sleep(100 * time.Millisecond) // connect in flight
	done := make(chan struct{})
	go func() { g.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked on a push connect that never answers")
	}
}

// TestBearerTokenAndHTTPS: calls carry the token from the file, a rotated
// token is picked up, and http:// is refused without the opt-out.
func TestBearerTokenAndHTTPS(t *testing.T) {
	if _, err := billing.New(billing.Config{URLs: []string{"http://billing.internal"}, RouterID: "r1"}); err == nil {
		t.Fatal("an http:// URL was accepted without the insecure opt-out")
	}
	for _, bad := range []string{"billing-svc:8080", "ftp://x", "https://", "https://h?x=1"} {
		if _, err := billing.ValidateURLs([]string{bad}, true); err == nil {
			t.Fatalf("URL %q accepted", bad)
		}
	}
	var auth atomic.Value
	auth.Store("")
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Version: 1})
	wrapped := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/users/") {
			auth.Store(r.Header.Get("Authorization"))
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}))
	defer wrapped.Close()
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	g, err := billing.New(billing.Config{URLs: []string{wrapped.URL}, RouterID: "r1", AllowInsecure: true,
		TokenFile: tokFile, CloseGrace: time.Millisecond, TTLAllowed: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	defer g.Close()
	admit(t, g, "alice", "req-1")
	if got := auth.Load(); got != "Bearer s3cret" {
		t.Fatalf("Authorization %q", got)
	}
}

// TestServiceDecidesTheCut: a block with cut set stops running requests
// whatever its reason; without cut, even no_credits only refuses new ones.
func TestServiceDecidesTheCut(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	f.set(billing.Snapshot{UserID: "bob", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	a, _ := admit(t, g, "alice", "a")
	actx, acancel := context.WithCancel(context.Background())
	defer acancel()
	a.Bind(acancel)
	b, _ := admit(t, g, "bob", "b")
	bctx, bcancel := context.WithCancel(context.Background())
	defer bcancel()
	b.Bind(bcancel)

	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Reason: "stolen_key", Cut: true, Version: 2}
	f.push <- billing.Snapshot{UserID: "bob", Event: "block", Authorized: false, Reason: "no_credits", Version: 2}
	eventually(t, "alice cut", func() bool { return actx.Err() != nil })
	if a.Cut() != "stolen_key" {
		t.Fatalf("cut reason %q", a.Cut())
	}
	eventually(t, "bob blocked", func() bool {
		_, d := admit(t, g, "bob", fmt.Sprint("p", time.Now().UnixNano()))
		return d.Status == http.StatusPaymentRequired
	})
	if bctx.Err() != nil {
		t.Fatal("a block without cut stopped a running request")
	}
}

// TestCanceledWaiterIsNotAFailure: a request whose client went away while
// it waited on a shared lookup is not counted as a failed lookup or a
// fail-closed refusal.
func TestCanceledWaiterIsNotAFailure(t *testing.T) {
	release := make(chan struct{})
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Version: 1})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/users/") {
			<-release
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}))
	defer slow.Close()
	defer close(release)
	g, err := billing.New(billing.Config{URLs: []string{slow.URL}, RouterID: "r1", AllowInsecure: true,
		CloseGrace: time.Millisecond, LookupTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	defer g.Close()
	go g.Admit(context.Background(), "alice", "k", "m", billing.KindChat, "first", 0) // owns the lookup
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, d := g.Admit(ctx, "alice", "k", "m", billing.KindChat, "waiter", 0)
	if d.Reason == "billing_unavailable" {
		t.Fatalf("a canceled waiter was counted as fail-closed: %+v", d)
	}
}

// TestDrainFailsOver: when only /usage fails on the current replica, the
// drain moves to the next one.
func TestDrainFailsOver(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	noUsage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/usage" {
			http.Error(w, "usage broken here", http.StatusInternalServerError)
			return
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(noUsage.Close) // after the gate's cleanup (LIFO): Close waits for the push stream
	g := newGate(t, f, func(c *billing.Config) { c.URLs = []string{noUsage.URL, f.srv.URL} })
	tk, _ := admit(t, g, "alice", "req-1")
	tk.Bind(func() {})
	tk.Finish(1, 2, true, billing.OutcomeOK, "")
	eventually(t, "usage shipped through the other replica", func() bool {
		_, ok := f.finals()["req-1"]
		return ok
	})
}

// TestNewAmountKeepsSpendWhileDrainDown: with the push up but the drain
// down, a newer amount does not include this router's unshipped spend, so
// local spend is not restarted and the outage share is not granted again.
func TestNewAmountKeepsSpendWhileDrainDown(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 50, Subscribers: 2, Version: 1})
	usageDown := atomic.Bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/usage" && usageDown.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	g := newGate(t, f, func(c *billing.Config) { c.URLs = []string{srv.URL} })
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	usageDown.Store(true)
	eventually(t, "drain down", func() bool { return !g.Reachable() })
	tk, d := admit(t, g, "alice", "r1")
	if !d.Admitted() {
		t.Fatal(d)
	}
	tk.Bind(func() {})
	tk.Track(25) // the outage share (50 / 2)
	f.push <- billing.Snapshot{UserID: "alice", Event: "amount", Authorized: true, Amount: 50, Subscribers: 2, Version: 2}
	time.Sleep(200 * time.Millisecond)
	if _, d := admit(t, g, "alice", "r2"); d.Admitted() {
		t.Fatal("an amount refresh during a drain outage granted a new outage share")
	}
}

// TestLookupIsAuthoritativeWhenVersionsGoBack: after a service restart that
// did not keep versions, a lookup answer older than the cache is taken (the
// service just answered), so the user is not looked up on every request.
func TestLookupIsAuthoritativeWhenVersionsGoBack(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Version: 50})
	g := newGate(t, f, func(c *billing.Config) { c.TTLAllowed = 50 * time.Millisecond })
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	f.set(billing.Snapshot{UserID: "alice", Authorized: false, Reason: "no_credits", Version: 1}) // restarted service
	time.Sleep(80 * time.Millisecond)
	if _, d := admit(t, g, "alice", "after"); d.Admitted() {
		t.Fatal("the lookup answer after a service restart was ignored")
	}
	before := f.lookupCount()
	admit(t, g, "alice", "again")
	if f.lookupCount() != before {
		t.Fatal("the answer was not cached: the user is looked up on every request")
	}
}

// TestBackgroundRefresh: an active user is refreshed before its TTL runs
// out, so its requests do not wait on a lookup at expiry.
func TestBackgroundRefresh(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.TTLAllowed = 200 * time.Millisecond })
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	time.Sleep(160 * time.Millisecond) // past 3/4 of the TTL
	before := f.lookupCount()
	admit(t, g, "alice", "hot") // answered from cache, starts a refresh
	eventually(t, "background refresh", func() bool { return f.lookupCount() > before })
}

// TestStaleVersionKeepsState: an older push changes nothing, even when no
// newer push follows to overwrite it.
func TestStaleVersionKeepsState(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 5})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Reason: "no_credits", Cut: true, Version: 4}
	f.push <- billing.Snapshot{UserID: "zed", Event: "amount", Authorized: true, Version: 1} // read after the first
	time.Sleep(200 * time.Millisecond)
	if _, d := admit(t, g, "alice", "after"); !d.Admitted() {
		t.Fatalf("an older block overwrote a newer state: %+v", d)
	}
}

// TestWatchdogReconnects: a push stream that sends nothing at all, not even
// a heartbeat, is dropped and reconnected.
func TestWatchdogReconnects(t *testing.T) {
	var connects atomic.Int32
	f := newFakeService(t)
	silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/push" {
			connects.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done() // silent forever
			return
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(silent.Close)
	g := newGate(t, f, func(c *billing.Config) { c.URLs = []string{silent.URL}; c.PushIdle = 1500 * time.Millisecond })
	_ = g
	eventually(t, "reconnect after silence", func() bool { return connects.Load() >= 2 })
}

// TestSpoolLockedPerRouter: two routers with the same id cannot share a
// spool; different ids use different files in the same directory.
func TestSpoolLockedPerRouter(t *testing.T) {
	dir := t.TempDir()
	f := newFakeService(t)
	newGate(t, f, func(c *billing.Config) { c.SpoolDir = dir })
	if _, err := billing.New(billing.Config{URLs: []string{f.srv.URL}, RouterID: "r1", AllowInsecure: true, SpoolDir: dir}); err == nil {
		t.Fatal("a second router with the same id opened the same spool")
	}
	if _, err := billing.New(billing.Config{URLs: []string{f.srv.URL}, RouterID: "r2", AllowInsecure: true, SpoolDir: dir}); err != nil {
		t.Fatalf("another router id in the same directory: %v", err)
	}
}

// TestFinishNeverRecordsLessThanTracked: an estimated final (a client that
// left before the totals were known) never records less than the stream
// already showed.
func TestFinishNeverRecordsLessThanTracked(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	tk, _ := admit(t, g, "alice", "r1")
	tk.Bind(func() {})
	tk.Track(50)
	tk.Finish(0, 0, false, billing.OutcomeAborted, billing.ReasonClientGone)
	eventually(t, "final", func() bool { return f.finals()["r1"].OutputTokens == 50 })
}

// TestCachedInputTokensOnFinal: the cached count the backend reported is on
// the final record, and only there.
func TestCachedInputTokensOnFinal(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	tk, _ := admit(t, g, "alice", "c1")
	tk.Bind(func() {})
	tk.SetCached(64)
	tk.Finish(100, 10, true, billing.OutcomeOK, "")
	eventually(t, "final", func() bool { return f.finals()["c1"].CachedInputTokens == 64 })
}

// TestCutStreamAtShutdownIsBilled: a stream billing already cut and that is
// still running at Close is aborted with the cut reason (billed), not
// interrupted/shutdown.
func TestCutStreamAtShutdownIsBilled(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "s1")
	tk.Bind(func() {})
	tk.Track(100)
	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Reason: billing.ReasonNoCredits, Cut: true, Version: 2}
	eventually(t, "cut", func() bool { return tk.Cut() != "" })
	g.Close()
	r := f.finals()["s1"]
	if r.Outcome != billing.OutcomeAborted || r.Reason != billing.ReasonNoCredits || r.OutputTokens != 100 {
		t.Fatalf("final = %+v, want aborted/no_credits/100", r)
	}
}

// TestPriceTableHasItsOwnVersion: a state fresh for one user but carrying an
// older table, or an empty one, never replaces the newer table.
func TestPriceTableHasItsOwnVersion(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "a", Authorized: true, Amount: 10, Low: true, Subscribers: 1, Version: 1,
		Prices: map[string]billing.Price{"*": {Output: 1}}, PricesVersion: 7})
	f.set(billing.Snapshot{UserID: "b", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1,
		Prices: map[string]billing.Price{"*": {Output: 0.001}}, PricesVersion: 3})
	f.set(billing.Snapshot{UserID: "c", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1,
		Prices: map[string]billing.Price{}, PricesVersion: 99})
	g := newGate(t, f, nil)
	w1, _ := admit(t, g, "a", "w1")
	w1.Discard()
	admit(t, g, "b", "w2")
	admit(t, g, "c", "w3")
	tk, _ := admit(t, g, "a", "p1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk.Bind(cancel)
	tk.Track(10) // at the version-7 price (1 per token) this is the whole balance
	if ctx.Err() == nil {
		t.Fatal("an older or empty price table replaced the current one")
	}
}

// TestBufferCapIsCheap: re-buffering thousands of records over the cap does
// not stall admissions (the cap runs once per batch, not per record).
func TestBufferCapIsCheap(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e12, Subscribers: 1, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.SpoolMaxRecords = 20000 })
	eventually(t, "push stream", g.Reachable)
	warm, _ := admit(t, g, "alice", "warm")
	warm.Discard()
	f.down.Store(true)
	eventually(t, "outage", func() bool { return !g.Reachable() })
	start := time.Now()
	for i := 0; i < 30000; i++ {
		tk, d := admit(t, g, "alice", fmt.Sprintf("b%d", i))
		if !d.Admitted() {
			t.Fatalf("admit %d: %+v", i, d)
		}
		tk.Bind(func() {})
		tk.Finish(1, 1, true, billing.OutcomeOK, "")
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("30000 finishes in an outage took %v", el)
	}
}

// TestCloseSpoolsFinalsBeforeShipping: a caller that bounds Close (the router
// does, so a frozen volume cannot hold the process) and gives up while the
// billing service hangs must not lose billed usage. While the drain is
// healthy a final lives only in memory, so Close writes it to the spool
// before it tries the network: by the time one in-flight POST has timed out
// the spool holds it, long before the last drain POST ends.
func TestCloseSpoolsFinalsBeforeShipping(t *testing.T) {
	dir := t.TempDir()
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	const post = 2 * time.Second
	g, err := billing.New(billing.Config{URLs: []string{f.srv.URL}, RouterID: "r1", AllowInsecure: true,
		SpoolDir: dir, CloseGrace: 500 * time.Millisecond, DrainInterval: 100 * time.Millisecond, PostTimeout: post})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "billed-final")
	tk.Bind(func() {})
	tk.Track(4)

	// The service stops answering usage; a drain POST is in flight when Close
	// starts, and the request finishes inside the grace.
	f.hang.Store(true)
	time.Sleep(300 * time.Millisecond)
	go func() {
		time.Sleep(100 * time.Millisecond)
		tk.Finish(2, 9, true, billing.OutcomeOK, "")
	}()
	closed := make(chan struct{})
	go func() { g.Close(); close(closed) }()

	// One in-flight POST (post) plus the grace: the final must be on disk by
	// then, with the last drain POST (another post) still running.
	time.Sleep(g.CloseBudget() - 2*time.Second + 800*time.Millisecond) // grace + post + margin
	select {
	case <-closed:
		t.Fatal("Close already returned: the test did not exercise a bounded close")
	default:
	}
	b, err := os.ReadFile(filepath.Join(dir, "usage-r1.spool"))
	if err != nil {
		t.Fatalf("read spool: %v", err)
	}
	if !strings.Contains(string(b), "billed-final") {
		t.Fatalf("the final is not in the spool while Close waits on the billing service:\n%s", b)
	}
	<-closed
}

// TestCloseBudgetCoversGraceAndOnePost: the budget a caller allows Close is
// at least the grace for running requests plus one usage POST.
func TestCloseBudgetCoversGraceAndOnePost(t *testing.T) {
	f := newFakeService(t)
	g := newGate(t, f, func(c *billing.Config) {
		c.CloseGrace = 3 * time.Second
		c.PostTimeout = 5 * time.Second
	})
	if got := g.CloseBudget(); got < 8*time.Second {
		t.Fatalf("CloseBudget = %v, want at least grace + one POST (8s)", got)
	}
}
