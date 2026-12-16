// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/billing"
)

// fakeService is a billing service: users and their states, the usage it
// received, a push stream, and switches to make it fail.
type fakeService struct {
	t   testing.TB
	srv *httptest.Server

	mu      sync.Mutex
	users   map[string]billing.Snapshot
	usage   []billing.UsageRecord
	lookups int
	subs    map[string]bool
	push    chan billing.Snapshot
	// prices is stamped on every state the service sends, as a real service
	// does: pricing belongs to the service.
	prices map[string]billing.Price

	down atomic.Bool // every endpoint answers 503 (push stream closes)
	hang atomic.Bool // POST /usage never answers (until the client gives up)
}

func newFakeService(t testing.TB) *fakeService {
	f := &fakeService{t: t, users: map[string]billing.Snapshot{}, subs: map[string]bool{},
		push: make(chan billing.Snapshot, 64), prices: map[string]billing.Price{"*": price}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		if f.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		id := r.PathValue("id")
		f.mu.Lock()
		f.lookups++
		s, ok := f.users[id]
		f.subs[id] = true
		if s.Prices == nil {
			s.Prices = f.prices
		}
		f.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("POST /subs", func(w http.ResponseWriter, r *http.Request) {
		if f.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		var req billing.SubsRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		var out billing.SubsResponse
		f.mu.Lock()
		for _, id := range req.Add {
			if s, ok := f.users[id]; ok {
				if s.Prices == nil {
					s.Prices = f.prices
				}
				out.States = append(out.States, s)
			}
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("POST /usage", func(w http.ResponseWriter, r *http.Request) {
		if f.hang.Load() {
			// The server only notices a client that gave up after it has
			// read the request body.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		if f.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		var b billing.UsageBatch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.usage = append(f.usage, b.Records...)
		f.mu.Unlock()
	})
	mux.HandleFunc("GET /push", func(w http.ResponseWriter, r *http.Request) {
		if f.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		fl.Flush()
		hb := time.NewTicker(50 * time.Millisecond)
		defer hb.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case s := <-f.push:
				f.mu.Lock()
				if s.Prices == nil {
					s.Prices = f.prices
				}
				f.mu.Unlock()
				b, _ := json.Marshal(s)
				fmt.Fprintf(w, "data: %s\n\n", b)
				fl.Flush()
			case <-hb.C:
				if f.down.Load() {
					return
				}
				fmt.Fprint(w, ": hb\n")
				fl.Flush()
			}
		}
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeService) set(s billing.Snapshot) {
	f.mu.Lock()
	f.users[string(s.UserID)] = s
	f.mu.Unlock()
}

func (f *fakeService) records() []billing.UsageRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]billing.UsageRecord(nil), f.usage...)
}

func (f *fakeService) finals() map[string]billing.UsageRecord {
	out := map[string]billing.UsageRecord{}
	for _, r := range f.records() {
		if r.Final {
			out[r.RequestID] = r
		}
	}
	return out
}

func (f *fakeService) lookupCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lookups
}

// price: one output token costs 1, input tokens are free, so spend = output tokens.
var price = billing.Price{Input: 0, Output: 1}

func newGate(t testing.TB, f *fakeService, mod func(*billing.Config)) *billing.Gate {
	t.Helper()
	cfg := billing.Config{
		URLs: []string{f.srv.URL}, RouterID: "r1", Site: "pc1", AllowInsecure: true, CloseGrace: time.Millisecond,
		DrainInterval: 50 * time.Millisecond, PushIdle: 2 * time.Second,
		LookupTimeout: 300 * time.Millisecond, PostTimeout: 300 * time.Millisecond,
	}
	if mod != nil {
		mod(&cfg)
	}
	g, err := billing.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	t.Cleanup(g.Close)
	return g
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func admit(t *testing.T, g *billing.Gate, user, id string) (*billing.Ticket, billing.Decision) {
	t.Helper()
	return g.Admit(context.Background(), user, "k1", "m1", billing.KindChat, id, 0)
}

// TestAdmitAllowedAndBlocked: the lookup answer decides, and is cached.
func TestAdmitAllowedAndBlocked(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	f.set(billing.Snapshot{UserID: "bob", Authorized: false, Reason: "no_credits", Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)

	tk, d := admit(t, g, "alice", "req-1")
	if !d.Admitted() || tk == nil {
		t.Fatalf("alice refused: %+v", d)
	}
	tk.Finish(10, 5, true, billing.OutcomeOK, "")
	if _, d := admit(t, g, "alice", "req-2"); !d.Admitted() {
		t.Fatalf("alice refused on the cached answer: %+v", d)
	}
	if n := f.lookupCount(); n != 1 {
		t.Fatalf("lookups = %d, want 1 (the second request is answered from the cache)", n)
	}
	tk, d = admit(t, g, "bob", "req-3")
	if d.Admitted() || tk != nil || d.Status != http.StatusPaymentRequired || d.Reason != "no_credits" {
		t.Fatalf("bob: got %+v, want 402 no_credits", d)
	}
	eventually(t, "the final record", func() bool {
		r, ok := f.finals()["req-1"]
		return ok && r.InputTokens == 10 && r.OutputTokens == 5 && r.Exact && r.Outcome == billing.OutcomeOK && r.UserID == "alice"
	})
}

// TestBlockPushCutsRunningStream: a block the service pushes with cut set
// refuses new requests and cuts the running one, which is billed as aborted.
func TestBlockPushCutsRunningStream(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)

	tk, d := admit(t, g, "alice", "req-1")
	if !d.Admitted() {
		t.Fatal(d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tk.Bind(cancel)
	tk.Track(3)

	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Reason: "no_credits", Cut: true, Version: 2}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("running stream not cut after the block push")
	}
	if tk.Cut() != "no_credits" {
		t.Fatalf("cut reason %q", tk.Cut())
	}
	if _, d := admit(t, g, "alice", "req-2"); d.Status != http.StatusPaymentRequired {
		t.Fatalf("new request after the block: %+v", d)
	}
	tk.Finish(10, 3, false, billing.OutcomeOK, "")
	eventually(t, "aborted final", func() bool {
		r, ok := f.finals()["req-1"]
		return ok && r.Outcome == billing.OutcomeAborted && r.Reason == "no_credits" && r.OutputTokens == 3
	})
}

// TestStaleVersionIgnored: a push older than the cached state changes nothing.
func TestStaleVersionIgnored(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 5})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "req-1")
	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Version: 4}
	f.push <- billing.Snapshot{UserID: "alice", Event: "amount", Authorized: true, Amount: 50, Subscribers: 1, Version: 6}
	time.Sleep(200 * time.Millisecond)
	if _, d := admit(t, g, "alice", "req-2"); !d.Admitted() {
		t.Fatalf("an older block overwrote a newer state: %+v", d)
	}
}

// TestLowBalanceLocalStop: once the service says low, the router stops the
// user at the pushed amount itself, cutting the running stream.
func TestLowBalanceLocalStop(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)

	tk, d := admit(t, g, "alice", "req-1")
	if !d.Admitted() {
		t.Fatal(d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tk.Bind(cancel)
	tk.Track(9)
	if ctx.Err() != nil {
		t.Fatal("cut before the amount was reached")
	}
	tk.Track(10)
	if ctx.Err() == nil || tk.Cut() != "no_credits" {
		t.Fatalf("not cut at the amount (cut=%q)", tk.Cut())
	}
	if _, d := admit(t, g, "alice", "req-2"); d.Status != http.StatusPaymentRequired {
		t.Fatalf("new request past the amount: %+v", d)
	}
}

// TestPricesComeFromTheService: the router has no price of its own; the
// service's table prices tokens. Without one (the contract requires it) the
// router does not turn its local stops off: it counts every token at the
// unpriced cost, so the stops still bound the user, and says so in a metric.
func TestPricesComeFromTheService(t *testing.T) {
	f := newFakeService(t)
	f.prices = nil
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.UnpricedTokenCost = 1 })
	eventually(t, "push stream", g.Reachable)

	tk, _ := admit(t, g, "alice", "req-1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk.Bind(cancel)
	tk.Track(9)
	if ctx.Err() != nil {
		t.Fatal("cut below the amount")
	}
	tk.Track(10) // 10 tokens at the unpriced cost of 1 = the amount
	if ctx.Err() == nil {
		t.Fatal("no price table turned the low-balance stop off")
	}
	tk.Finish(0, 10, true, billing.OutcomeOK, "")

	// with the service's price (input free, output 1 per token) the same holds
	f.mu.Lock()
	f.prices = map[string]billing.Price{"*": {Input: 0, Output: 0.5}}
	f.mu.Unlock()
	f.push <- billing.Snapshot{UserID: "alice", Event: "amount", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 2}
	eventually(t, "price table applied", func() bool {
		tk, d := admit(t, g, "alice", fmt.Sprintf("probe-%d", time.Now().UnixNano()))
		if !d.Admitted() {
			return false
		}
		defer tk.Discard()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tk.Bind(cancel)
		tk.Track(19) // 9.5 at the service's price: no stop
		return ctx.Err() == nil
	})
}

// TestStalePricesIgnored: a stale state does not replace the price table.
func TestStalePricesIgnored(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 5})
	g := newGate(t, f, nil) // "*": output 1
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "req-1")
	f.mu.Lock()
	f.prices = map[string]billing.Price{"*": {Output: 0.001}}
	f.mu.Unlock()
	f.push <- billing.Snapshot{UserID: "alice", Event: "amount", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 3}
	f.push <- billing.Snapshot{UserID: "bob", Event: "amount", Authorized: true, Amount: 1, Version: 1} // a no-op line to know the first was read
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk.Bind(cancel)
	tk.Track(10)
	if ctx.Err() == nil {
		t.Fatal("a stale state's prices replaced the table")
	}
}

// TestReLookupKeepsLocalSpend: a re-lookup that returns the same version (the
// cache TTL ran out, the balance did not change) must not forget what this
// router already spent against that amount; only a newer version restarts it.
func TestReLookupKeepsLocalSpend(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.TTLAllowed = 50 * time.Millisecond })
	eventually(t, "push stream", g.Reachable)

	tk, _ := admit(t, g, "alice", "req-1")
	tk.Track(8)
	tk.Finish(0, 8, true, billing.OutcomeOK, "")
	time.Sleep(80 * time.Millisecond) // past the TTL: the next admit looks up again (same version)
	before := f.lookupCount()
	tk2, d := admit(t, g, "alice", "req-2")
	if !d.Admitted() || f.lookupCount() == before {
		t.Fatalf("expected an admitted re-lookup (admitted=%v, lookups %d -> %d)", d.Admitted(), before, f.lookupCount())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk2.Bind(cancel)
	tk2.Track(2) // 8 + 2 = the amount
	if ctx.Err() == nil {
		t.Fatal("the re-lookup reset local spend: the user could spend the amount again")
	}

	// a newer version carries a new amount: spend restarts there
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 2})
	time.Sleep(80 * time.Millisecond)
	if _, d := admit(t, g, "alice", "req-3"); !d.Admitted() {
		t.Fatalf("a newer amount did not restart local spend: %+v", d)
	}
}

// TestDiscardAfterNewAmountKeepsSpend: a request admitted before a newer
// amount arrived and discarded after it takes back nothing from the new
// amount's spend (its cost is already in that amount), so local spend never
// goes below what was spent since.
func TestDiscardAfterNewAmountKeepsSpend(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)

	old, _ := admit(t, g, "alice", "req-old")
	old.Track(6)
	f.push <- billing.Snapshot{UserID: "alice", Event: "amount", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 2}
	eventually(t, "new amount applied", func() bool {
		tk, d := admit(t, g, "alice", fmt.Sprintf("probe-%d", time.Now().UnixNano()))
		if !d.Admitted() {
			return false
		}
		defer tk.Discard()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tk.Bind(cancel)
		tk.Track(5) // 5 < 10: with the old spend (6) still counted this would cut
		return ctx.Err() == nil
	})
	cur, _ := admit(t, g, "alice", "req-cur")
	cur.Track(9)
	old.Discard() // must not give back the old 6 out of the new amount
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cur.Bind(cancel)
	cur.Track(10)
	if ctx.Err() == nil {
		t.Fatal("discarding a request from the previous amount gave the user extra spend")
	}
}

// TestUnknownAccountIs402: a 404 from the lookup is an answer, not an outage:
// the user is refused with 402 unknown_account (no retry loop on a 503), the
// other replica is not tried, and nothing is cached.
func TestUnknownAccountIs402(t *testing.T) {
	f := newFakeService(t)
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	for i := range 2 {
		if _, d := admit(t, g, "ghost", fmt.Sprintf("req-%d", i)); d.Status != http.StatusPaymentRequired || d.Reason != billing.ReasonUnknownAccount {
			t.Fatalf("unknown account: %+v, want 402 %s", d, billing.ReasonUnknownAccount)
		}
	}
	if n := f.lookupCount(); n != 2 {
		t.Fatalf("lookups = %d, want 2 (not cached, one per request)", n)
	}
	f.set(billing.Snapshot{UserID: "ghost", Authorized: true, Amount: 5, Subscribers: 1, Version: 1})
	if _, d := admit(t, g, "ghost", "req-after"); !d.Admitted() {
		t.Fatalf("account created afterwards still refused: %+v", d)
	}
}

// TestHealthyBalanceNoLocalStop: without low, spending past the amount is
// left to the service (its block), not stopped locally.
func TestHealthyBalanceNoLocalStop(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "req-1")
	tk.Track(50)
	if tk.Cut() != "" {
		t.Fatalf("healthy user cut locally: %q", tk.Cut())
	}
}

// TestOutageCap: with the service down, a cached user spends at most this
// router's share (amount / subscribers); the stream crossing it is cut.
func TestOutageCap(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 4, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	if _, d := admit(t, g, "alice", "warm"); !d.Admitted() {
		t.Fatal(d)
	}

	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g.Reachable() })

	tk, d := admit(t, g, "alice", "req-1")
	if !d.Admitted() {
		t.Fatalf("cached user refused at the start of the outage: %+v", d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tk.Bind(cancel)
	tk.Track(24)
	if ctx.Err() != nil {
		t.Fatal("cut below the share")
	}
	tk.Track(25) // share = 100 / 4
	if ctx.Err() == nil || tk.Cut() != "outage_cap" {
		t.Fatalf("not cut at the share (cut=%q)", tk.Cut())
	}
	if _, d := admit(t, g, "alice", "req-2"); d.Status != http.StatusPaymentRequired || d.Reason != "outage_cap" {
		t.Fatalf("new request past the share: %+v", d)
	}
}

// TestFailClosed: a user the router has never seen is refused (503) while
// the service is down.
func TestFailClosed(t *testing.T) {
	f := newFakeService(t)
	f.down.Store(true)
	g := newGate(t, f, nil)
	tk, d := admit(t, g, "carol", "req-1")
	if tk != nil || d.Status != http.StatusServiceUnavailable || d.Reason != "billing_unavailable" {
		t.Fatalf("got %+v, want 503 billing_unavailable", d)
	}
}

// TestStaleCeiling: past the ceiling a cached user is refused too.
func TestStaleCeiling(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	g := newGate(t, f, func(c *billing.Config) { c.StaleCeiling = 300 * time.Millisecond })
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")
	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g.Reachable() })
	time.Sleep(400 * time.Millisecond)
	if _, d := admit(t, g, "alice", "req-1"); d.Status != http.StatusServiceUnavailable {
		t.Fatalf("past the stale ceiling: %+v", d)
	}
}

// TestDrainBuffersAndCompactsInOutage: usage produced while the service is
// down is kept (latest running count per stream, finals) and shipped when it
// is back, with nothing lost.
func TestDrainBuffersAndCompactsInOutage(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")

	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g.Reachable() })
	running, _ := admit(t, g, "alice", "run-1")
	running.Bind(func() {}) // dispatched: running records go out from now on
	for i := 1; i <= 20; i++ {
		running.Track(i * 10)
		time.Sleep(15 * time.Millisecond)
	}
	done, _ := admit(t, g, "alice", "fin-1")
	done.Bind(func() {})
	done.Track(5)
	done.Finish(7, 6, true, billing.OutcomeOK, "")

	before := len(f.records())
	f.down.Store(false)
	eventually(t, "drain recovered", func() bool {
		r, ok := f.finals()["fin-1"]
		return ok && r.OutputTokens == 6
	})
	var runningRecs int
	var last int
	for _, r := range f.records()[before:] {
		if r.RequestID == "run-1" && !r.Final {
			runningRecs++
			last = max(last, r.OutputTokens)
		}
	}
	if last != 200 {
		t.Fatalf("latest running count shipped = %d, want 200", last)
	}
	if runningRecs > 3 {
		t.Fatalf("%d running records for one stream after the outage, want it compacted", runningRecs)
	}
}

// TestSpoolReplayClosesDeadStreams: the outage buffer survives a crash; a
// stream running when the old process died is closed as interrupted (not
// billed). The crash is simulated by copying the first router's spool, as it
// is on disk at that moment, into the directory the restarted router (same
// router id, new instance) starts from.
func TestSpoolReplayClosesDeadStreams(t *testing.T) {
	dir1, dir2 := t.TempDir(), t.TempDir()
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1e9, Subscribers: 1, Version: 1})

	g1 := newGate(t, f, func(c *billing.Config) { c.SpoolDir = dir1 })
	eventually(t, "push stream", g1.Reachable)
	admit(t, g1, "alice", "warm")
	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g1.Reachable() })
	tk, _ := admit(t, g1, "alice", "run-1")
	tk.Bind(func() {})
	tk.Track(42)
	fin, _ := admit(t, g1, "alice", "fin-1")
	fin.Bind(func() {})
	fin.Finish(3, 4, true, billing.OutcomeOK, "")
	spoolFile := "usage-r1.spool"
	eventually(t, "spool written", func() bool {
		b, _ := os.ReadFile(filepath.Join(dir1, spoolFile))
		return strings.Contains(string(b), `"fin-1"`) && strings.Contains(string(b), `"run-1"`)
	})
	b, err := os.ReadFile(filepath.Join(dir1, spoolFile))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir2, spoolFile), b, 0o600); err != nil {
		t.Fatal(err)
	}

	// a second service sees only what the restarted router ships
	f2 := newFakeService(t)
	g2 := newGate(t, f2, func(c *billing.Config) { c.SpoolDir = dir2 })
	eventually(t, "replayed records shipped", func() bool {
		fs := f2.finals()
		r, ok := fs["run-1"]
		return ok && r.Outcome == billing.OutcomeInterrupted && r.Reason == billing.ReasonRouterRestart &&
			r.OutputTokens == 42 && fs["fin-1"].OutputTokens == 4
	})
	eventually(t, "spool emptied after the ship", func() bool {
		st, err := os.Stat(filepath.Join(dir2, spoolFile))
		return err == nil && st.Size() == 0
	})
	if g1.Instance() == g2.Instance() {
		t.Fatal("a restarted router kept its instance id")
	}
}

// TestReplicaFailover: a lookup that fails on one replica is retried on the
// next.
func TestReplicaFailover(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 1, Subscribers: 1, Version: 1})
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer dead.Close()
	g := newGate(t, f, func(c *billing.Config) { c.URLs = []string{dead.URL, f.srv.URL} })
	if _, d := admit(t, g, "alice", "req-1"); !d.Admitted() {
		t.Fatalf("lookup did not fail over: %+v", d)
	}
}

// TestDiscardBillsNothing: a request that never reached a backend sends no
// usage and returns its admission spend.
func TestDiscardBillsNothing(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 10, Subscribers: 1, Low: true, Version: 1})
	f.prices = map[string]billing.Price{"*": {Input: 1, Output: 1}}
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, d := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "req-1", 9)
	if !d.Admitted() {
		t.Fatal(d)
	}
	tk.Discard()
	if _, d := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "req-2", 9); !d.Admitted() {
		t.Fatalf("the discarded request's spend was kept: %+v", d)
	}
	time.Sleep(200 * time.Millisecond)
	for _, r := range f.records() {
		if r.RequestID == "req-1" {
			t.Fatalf("a discarded request was drained: %+v", r)
		}
	}
}

// TestResyncAfterReconnect: after the push stream drops, the router re-sends
// its users and takes the newer states it missed.
func TestResyncAfterReconnect(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	admit(t, g, "alice", "warm")

	f.down.Store(true)
	eventually(t, "outage noticed", func() bool { return !g.Reachable() })
	// blocked while the router could not hear it
	f.set(billing.Snapshot{UserID: "alice", Authorized: false, Reason: "no_credits", Version: 2})
	f.down.Store(false)
	eventually(t, "resynced block", func() bool {
		_, d := admit(t, g, "alice", "probe-"+fmt.Sprint(time.Now().UnixNano()))
		return d.Status == http.StatusPaymentRequired && strings.Contains(d.Reason, "no_credits")
	})
}

// TestSuspendedDoesNotCutRunning: a block for a reason other than a spent
// balance refuses new requests but lets running ones finish.
func TestSuspendedDoesNotCutRunning(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, _ := admit(t, g, "alice", "req-1")
	ctx, cancel := context.WithCancel(context.Background())
	tk.Bind(cancel)
	f.push <- billing.Snapshot{UserID: "alice", Event: "block", Authorized: false, Reason: "suspended", Version: 2}
	eventually(t, "block applied", func() bool {
		_, d := admit(t, g, "alice", "probe")
		return d.Status == http.StatusPaymentRequired && d.Reason == "suspended"
	})
	if ctx.Err() != nil || tk.Cut() != "" {
		t.Fatalf("a suspended account's running request was cut (%q)", tk.Cut())
	}
}

// TestNumericUserID: a service keying accounts by integer answers with a
// JSON number; the router reads it as the same account.
func TestNumericUserID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/users/"):
			fmt.Fprint(w, `{"user_id":42,"authorized":true,"amount":5,"subscribers":1,"version":1,"prices":{"*":{"input":0,"output":1}}}`)
		case r.URL.Path == "/push":
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	g, err := billing.New(billing.Config{URLs: []string{srv.URL}, RouterID: "r1", AllowInsecure: true})
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	defer g.Close()
	if _, d := admit(t, g, "42", "req-1"); !d.Admitted() {
		t.Fatalf("numeric user_id not accepted: %+v", d)
	}
	var s billing.Snapshot
	if err := json.Unmarshal([]byte(`{"user_id":"abc"}`), &s); err != nil || s.UserID != "abc" {
		t.Fatalf("string id: %v %q", err, s.UserID)
	}
}
