// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/shared"
)

const interval = 100 * time.Millisecond

type router struct {
	store  *shared.Store
	rate   *auth.InMemoryLimiter
	minute *auth.MinuteRateLimiter
	cancel context.CancelFunc
}

// newRouter starts one router's limiters wired to the shared store at addr.
func newRouter(t *testing.T, addr, id string) *router {
	t.Helper()
	st, err := shared.New(shared.Config{Addrs: []string{addr}, Prefix: "pc", RouterID: id, Interval: interval})
	if err != nil {
		t.Fatal(err)
	}
	r := &router{store: st, rate: auth.NewInMemoryLimiter(), minute: auth.NewMinuteRateLimiter()}
	r.rate.SetFleet(st)
	st.AddApplier(r.rate)
	r.minute.SetFleet(st)
	st.AddApplier(r.minute)
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	st.Start(ctx)
	t.Cleanup(func() { cancel(); st.Close() })
	return r
}

// newFleet starts n routers and waits until each sees all of them.
func newFleet(t *testing.T, mr *miniredis.Miniredis, n int) []*router {
	t.Helper()
	var rs []*router
	for i := 0; i < n; i++ {
		rs = append(rs, newRouter(t, mr.Addr(), fmt.Sprintf("r%d", i)))
	}
	waitFor(t, 5*time.Second, "routers to see each other", func() bool {
		for _, r := range rs {
			if r.store.SyncSeq() == 0 || r.store.Size() != n {
				return false
			}
		}
		return true
	})
	return rs
}

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Three routers splitting one key's traffic admit what one router would: one
// limit, not three.
func TestRPMSharedAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const rpm = 120 // burst = a full minute
	allowed := 0
	for i := 0; i < 600; i++ {
		if ok, _, _ := rs[i%3].rate.AllowRequest("t", "key", "", rpm); ok {
			allowed++
		}
		if i%30 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	// ~3 s of traffic: one router would admit the 120 burst plus ~6 refilled.
	if allowed > rpm+15 {
		t.Fatalf("admitted %d against a shared limit of %d", allowed, rpm)
	}
	if allowed < rpm*3/4 {
		t.Fatalf("admitted only %d: the shared limit is far too strict", allowed)
	}
}

// Without sharing each router has its own bucket: the control for the test above.
func TestRPMWithoutSharingMultiplies(t *testing.T) {
	ls := []*auth.InMemoryLimiter{auth.NewInMemoryLimiter(), auth.NewInMemoryLimiter(), auth.NewInMemoryLimiter()}
	allowed := 0
	for i := 0; i < 600; i++ {
		if ok, _, _ := ls[i%3].AllowRequest("t", "key", "", 120); ok {
			allowed++
		}
	}
	if allowed < 3*120 {
		t.Fatalf("expected three independent buckets to admit 3×120, got %d", allowed)
	}
}

// The daily budget holds across routers: the per-sync share keeps routers that
// cannot see each other's latest spend from overshooting it together.
func TestDailySharedAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const tpd, cost = 3000, 10
	spent := 0
	for i := 0; i < 2000; i++ {
		if ok, _, _ := rs[i%3].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, cost); ok {
			spent += cost
		}
		if i%60 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	// The first admission of each round always passes, so a round can end a
	// few requests past the budget; 2% bounds that.
	if spent > tpd+tpd/50 {
		t.Fatalf("spent %d tokens against a shared daily budget of %d", spent, tpd)
	}
	if spent < tpd*3/4 {
		t.Fatalf("spent only %d of %d: the share is far too strict", spent, tpd)
	}
}

// Output is charged after the response exists: it is judged against the
// site total only, never refused because this router's share is spent.
func TestOutputNeverRefusedByRouterShare(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const tpd = 3000
	// Spend this router's share for the current sync window.
	if ok, _, _ := rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 900); !ok {
		t.Fatal("first admission refused")
	}
	if ok, _, _ := rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 900); ok {
		t.Skip("sync window rolled over between the two calls; share not exercised")
	}
	if ok, _, _ := rs[0].rate.AllowOutputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 500); !ok {
		t.Fatal("output refused although the daily budget has room")
	}
}

// Input and output tokens per minute are shared like requests per minute.
func TestTokensPerMinuteShared(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const itpm, cost = 6000, 100 // 60 prompts per minute
	allowed := 0
	for i := 0; i < 300; i++ {
		if rs[i%3].minute.AllowInputTokens("t", "k", "m", itpm, cost) {
			allowed++
		}
		if i%30 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	if allowed > itpm/cost+10 {
		t.Fatalf("admitted %d prompts against a shared %d per minute", allowed, itpm/cost)
	}
	// Output: one router's heavy output throttles the key on the others.
	const otpm = 1000
	rs[0].minute.ChargeOutputTokens("t", "k", "o", otpm, otpm)
	waitFor(t, 2*time.Second, "output spent on r0 to reach r1", func() bool {
		return rs[1].minute.OutputExhausted("t", "k", "o", otpm)
	})
}

// When Valkey is down every router enforces its share of each limit, so the
// routers together still stay within it.
func TestStoreDownEachRouterEnforcesItsShare(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	mr.Close()
	waitFor(t, 5*time.Second, "router to notice the store is down", func() bool {
		return rs[0].store.DegradedEpoch() != 0
	})
	const rpm = 120
	allowed := 0
	for i := 0; i < 200; i++ {
		if ok, _, _ := rs[0].rate.AllowRequest("t", "key", "", rpm); ok {
			allowed++
		}
	}
	if allowed > rpm/3+2 {
		t.Fatalf("one router admitted %d while degraded, want about its share of %d", allowed, rpm/3)
	}
	if allowed < rpm/3-2 {
		t.Fatalf("one router admitted only %d while degraded, want about %d", allowed, rpm/3)
	}
}

// A router that cannot read today's site total refuses daily-limited
// requests (it cannot know what the others spent); keys without a daily
// limit keep working.
func TestDailyFailsClosedWithoutTotals(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()
	r := newRouter(t, addr, "r0")
	if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: 1000}, 10); ok {
		t.Fatal("admitted a daily-limited request without the site total")
	}
	if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: 0}, 10); !ok {
		t.Fatal("refused a key without a daily limit")
	}
}

// A router that joins (or restarts) reads today's total and the last minute of
// usage, so it does not hand out a fresh budget.
func TestJoiningRouterKnowsRecentUsage(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newFleet(t, mr, 1)[0]
	const rpm, tpd = 60, 1000
	for i := 0; i < rpm; i++ {
		a.rate.AllowRequest("t", "key", "", rpm)
	}
	if ok, _, _ := a.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 900); !ok {
		t.Fatal("first daily admission refused")
	}
	time.Sleep(3 * interval) // let r0 publish
	b := newRouter(t, mr.Addr(), "r1")
	waitFor(t, 2*time.Second, "r1 to sync", func() bool { return b.store.SyncSeq() > 0 })
	if ok, _, _ := b.rate.AllowRequest("t", "key", "", rpm); ok {
		t.Fatal("joining router admitted a key whose minute is already spent")
	}
	if ok, _, _ := b.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 200); ok {
		t.Fatal("joining router admitted beyond today's site total")
	}
}

// A stopped router stops counting as live, so the others' shares grow back.
func TestFleetSizeFollowsLiveRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	rs[2].cancel()
	waitFor(t, 3*time.Second, "r0 to drop the stopped router", func() bool {
		return rs[0].store.Size() == 2
	})
}

// A router that starts while Valkey is down does not know how many routers
// run: it assumes --sync-min-routers and enforces that share, so routers
// restarted during an outage do not each hand out the full limit.
func TestStartWithStoreDownUsesMinRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()
	st, err := shared.New(shared.Config{Addrs: []string{addr}, Prefix: "pc", RouterID: "r0", Interval: interval, MinRouters: 3})
	if err != nil {
		t.Fatal(err)
	}
	lim := auth.NewInMemoryLimiter()
	lim.SetFleet(st)
	st.AddApplier(lim)
	ctx, cancel := context.WithCancel(context.Background())
	st.Start(ctx)
	t.Cleanup(func() { cancel(); st.Close() })
	const rpm = 90
	allowed := 0
	for i := 0; i < rpm; i++ {
		if ok, _, _ := lim.AllowRequest("t", "key", "", rpm); ok {
			allowed++
		}
	}
	if allowed > rpm/3+1 {
		t.Fatalf("admitted %d of %d at startup with Valkey down, want its share of about %d", allowed, rpm, rpm/3)
	}
}

// A daily-limited request never waits for Valkey: with Valkey unreachable it
// is refused at once.
func TestDailyNeverWaitsForStore(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()
	r := newRouter(t, addr, "r0")
	start := time.Now()
	for i := 0; i < 5; i++ {
		r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: 1000}, 10)
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("five daily checks took %v with Valkey down", d)
	}
}

// Today's total read by a router already holds the usage it then replays from
// the stream: each token counts once.
func TestDailyTotalNotCountedTwice(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	const tpd = 1000
	if ok, _, _ := rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 400); !ok {
		t.Fatal("first admission refused")
	}
	time.Sleep(3 * interval) // published, and replayed by r1's next ticks
	if ok, _, _ := rs[1].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 1); !ok {
		t.Fatal("r1 refused")
	}
	time.Sleep(3 * interval)
	rem, _ := rs[1].rate.RemainingTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd})
	if rem < 590 || rem > 600 {
		t.Fatalf("r1 sees %d left, want 599 (1000 - 400 - 1)", rem)
	}
}

// A late joiner replays the stream of the last minute; the usage in it is
// already in today's total and must not be added again.
func TestLateJoinerDoesNotCountReplayTwice(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newFleet(t, mr, 1)[0]
	const tpd = 2000
	if ok, _, _ := a.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 1000); !ok {
		t.Fatal("first admission refused")
	}
	time.Sleep(3 * interval)
	b := newRouter(t, mr.Addr(), "r1")
	waitFor(t, 2*time.Second, "r1 to sync", func() bool { return b.store.SyncSeq() > 1 })
	if ok, _, _ := b.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 900); !ok {
		t.Fatal("r1 refused 900 of the 1000 left: the replayed usage was counted twice")
	}
}

// Usage held back during an outage is published with its admission time: once
// a rate bucket has refilled, the other routers do not charge it again.
func TestHeldBackUsageAgesFromAdmission(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	const rpm = 600 // 10 per second
	mr.SetError("down")
	time.Sleep(4 * interval)
	for i := 0; i < 20; i++ {
		rs[0].rate.AllowRequest("t", "key", "", rpm)
	}
	time.Sleep(2500 * time.Millisecond) // the 20 requests have refilled
	mr.SetError("")
	waitFor(t, 3*time.Second, "Valkey back", func() bool { return rs[1].store.DegradedEpoch() == 0 && rs[0].store.DegradedEpoch() == 0 })
	time.Sleep(3 * interval)
	allowed := 0
	for i := 0; i < 50; i++ {
		if ok, _, _ := rs[1].rate.AllowRequest("t", "key", "", rpm); ok {
			allowed++
		}
	}
	if allowed < 20 {
		t.Fatalf("r1 admitted %d after the outage: usage admitted before it was charged as fresh", allowed)
	}
}

// Reloading auth.yaml during an outage keeps today's usage: daily keys are
// neither refused nor handed a fresh budget.
func TestResetDuringOutageKeepsDaily(t *testing.T) {
	mr := miniredis.RunT(t)
	r := newFleet(t, mr, 1)[0]
	const tpd = 1000
	if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 600); !ok {
		t.Fatal("first admission refused")
	}
	mr.SetError("down")
	waitFor(t, 2*time.Second, "outage", func() bool { return r.store.DegradedEpoch() != 0 })
	r.rate.Reset()
	if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 100); !ok {
		t.Fatal("daily key refused after a reload during an outage")
	}
	if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 500); ok {
		t.Fatal("reload during an outage handed out a fresh daily budget")
	}
}

// Closing stops the sync loop before the final publish, and leaves no
// connection behind.
func TestCloseStopsLoop(t *testing.T) {
	mr := miniredis.RunT(t)
	r := newFleet(t, mr, 1)[0]
	r.rate.AllowRequest("t", "key", "", 60)
	r.store.Close()
	seq := r.store.SyncSeq()
	time.Sleep(3 * interval)
	if r.store.SyncSeq() != seq {
		t.Fatal("the sync loop kept running after Close")
	}
}

// A failover that loses recent writes loses today's totals with them. Each
// router writes its own totals again after a failed round, so they come back.
func TestDailyTotalsRewrittenAfterFailover(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	const tpd = 1000
	if ok, _, _ := rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 700); !ok {
		t.Fatal("first admission refused")
	}
	time.Sleep(3 * interval)
	for _, k := range mr.Keys() {
		if strings.Contains(k, ":tpd:") {
			mr.Del(k) // the new primary never got the write
		}
	}
	mr.SetError("failover")
	time.Sleep(2 * interval)
	mr.SetError("")
	time.Sleep(3 * interval)
	late := newRouter(t, mr.Addr(), "r2")
	waitFor(t, 2*time.Second, "r2 to sync", func() bool { return late.store.SyncSeq() > 0 })
	if ok, _, _ := late.rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, 400); ok {
		t.Fatal("a router joining after the failover saw today's 700 tokens as unspent")
	}
}

// A site ID that cannot sit in a key's hash tag, or a TLS CA file that holds
// no certificate, stops startup.
func TestNewRejectsBadSiteIDAndCA(t *testing.T) {
	for _, id := range []string{"a{b", "a b", "a:b", strings.Repeat("x", 65)} {
		if _, err := shared.New(shared.Config{Addrs: []string{"x:1"}, RouterID: "r", Prefix: id}); err == nil {
			t.Errorf("site ID %q accepted", id)
		}
	}
	if _, err := shared.New(shared.Config{Addrs: []string{"x:1"}, RouterID: "r", Prefix: "pc-a.eu_1"}); err != nil {
		t.Errorf("valid site ID refused: %v", err)
	}
	bad := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(bad, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{bad, filepath.Join(t.TempDir(), "missing.pem")} {
		if _, err := shared.New(shared.Config{Addrs: []string{"x:1"}, RouterID: "r", TLSCAFile: f}); err == nil {
			t.Errorf("TLS CA file %s accepted", f)
		}
	}
}

// A router that stops heartbeating without being replaced may only have lost
// the store: it keeps enforcing its share on its own. The others keep that
// share free, so together the site stays within the limit.
func TestSilentRouterShareKeptFree(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	rs[0].cancel() // r0 stops syncing but does not shut down
	waitFor(t, 3*time.Second, "r0 to be silent", func() bool {
		return rs[1].store.Silent() == 1 && rs[2].store.Silent() == 1
	})
	const rpm, tpd, cost = 120, 3000, 10
	allowed, spent := 0, 0
	for i := 0; i < 600; i++ {
		r := rs[1+i%2]
		if ok, _, _ := r.rate.AllowRequest("t", "key", "", rpm); ok {
			allowed++
		}
		if ok, _, _ := r.rate.AllowInputTokens(auth.DailyBudget{TenantID: "d", KeyID: "key", Model: "", KeyTokensPerDay: tpd}, cost); ok {
			spent += cost
		}
		if i%30 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	// r1 and r2 keep r0's third free: about 2/3 of the burst plus refill.
	if allowed > rpm*2/3+15 {
		t.Fatalf("r1 and r2 admitted %d requests against %d with a third kept for r0", allowed, rpm*2/3)
	}
	if allowed < rpm/2 {
		t.Fatalf("r1 and r2 admitted only %d: far too strict", allowed)
	}
	if spent > tpd*2/3+tpd/50 {
		t.Fatalf("r1 and r2 spent %d tokens of a %d daily budget with a third kept for r0", spent, tpd)
	}
}

// A router that shuts down leaves the live set: it is not silent, and the
// others may use the whole limit.
func TestClosedRouterIsNotSilent(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	rs[0].cancel()
	rs[0].store.Close()
	time.Sleep(6 * interval)
	if n := rs[1].store.Silent(); n != 0 {
		t.Fatalf("a router that shut down counts as silent (%d)", n)
	}
}

// TestPerKeyBudgetsSharedAcrossRouters: with shared counters each key's daily
// budget holds across all the routers of a site, within the same bound as a
// shared budget (TestDailySharedAcrossRouters), and two keys of one tenant
// keep separate budgets: one key spending its budget on every router leaves
// the other key's budget whole (tenant isolation, checklist 2.1 site-wide).
func TestPerKeyBudgetsSharedAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const tpd, cost = 3000, 10
	spent := 0
	for i := 0; i < 2000; i++ {
		if ok, _, _ := rs[i%3].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: "k1", Model: "", KeyTokensPerDay: tpd}, cost); ok {
			spent += cost
		}
		if i%60 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	if spent > tpd+tpd/50 || spent < tpd*3/4 {
		t.Fatalf("key k1 spent %d across 3 routers against its budget of %d", spent, tpd)
	}
	for i, r := range rs {
		if rem, _ := r.rate.RemainingTokens(auth.DailyBudget{TenantID: "t", KeyID: "k2", Model: "", KeyTokensPerDay: tpd}); rem != tpd {
			t.Errorf("router %d: key k2 of the same tenant has %d left, want its full %d", i, rem, tpd)
		}
	}
}

// TestTenantCapSharedAcrossRouters: a tenant's daily budget holds across all
// the routers of a site and across all its keys together, within the same
// bound as a key budget (TestPerKeyBudgetsSharedAcrossRouters), while each
// key has no budget of its own; another tenant is untouched (checklist 2.10
// site-wide).
func TestTenantCapSharedAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	const tenantTPD, cost = 3000, 10
	spent := 0
	for i := 0; i < 2000; i++ {
		key := []string{"k1", "k2", "k3", "k4"}[i%4]
		if ok, _, _ := rs[i%3].rate.AllowInputTokens(auth.DailyBudget{TenantID: "t", KeyID: key, TenantTokensPerDay: tenantTPD}, cost); ok {
			spent += cost
		}
		if i%60 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	if spent > tenantTPD+tenantTPD/50 || spent < tenantTPD*3/4 {
		t.Fatalf("tenant t spent %d across 3 routers and 4 keys against its budget of %d", spent, tenantTPD)
	}
	for i, r := range rs {
		if rem, _ := r.rate.RemainingTokens(auth.DailyBudget{TenantID: "u", KeyID: "k1", TenantTokensPerDay: tenantTPD}); rem != tenantTPD {
			t.Errorf("router %d: tenant u has %d left, want its full %d", i, rem, tenantTPD)
		}
	}
}

// TestDailyShareRefusalIsRetryable: near the end of a shared daily budget a
// router admits at most its share of what is left until the next sync, so
// the routers together never overshoot. A request refused for that share,
// while the site's budget still has room, is explained as RefusalShare,
// which the client is told to retry, and a retry after the next sync is
// admitted; once the budget itself is spent the refusal names it (the
// tenant's, or the key's).
func TestDailyShareRefusalIsRetryable(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	tenant := auth.DailyBudget{TenantID: "t", KeyID: "k1", TenantTokensPerDay: 1000}
	if ok, _, _ := rs[0].rate.AllowInputTokens(tenant, 700); !ok {
		t.Fatal("700 of 1000 refused")
	}
	waitFor(t, 3*time.Second, "router 1 to see the 700 spent", func() bool {
		used, _ := rs[1].rate.TenantUsageToday("t")
		return used == 700
	})
	// Router 1's share of the 300 left is about 100 until the next sync:
	// 80 fits, a second 80 in the same window does not.
	var refused bool
	for i := 0; i < 3 && !refused; i++ {
		ok, _, _ := rs[1].rate.AllowInputTokens(tenant, 80)
		refused = !ok
	}
	if !refused {
		t.Fatal("router 1 admitted 240 of the 300 left within one sync window; want its share enforced")
	}
	if r := rs[1].rate.DailyRefusal(tenant, 80); r != auth.RefusalShare || r.RetryAfter() == 0 {
		t.Fatalf("refusal with budget left: %v (retry after %d), want RefusalShare with a Retry-After", r, r.RetryAfter())
	}
	waitFor(t, 3*time.Second, "the share to free at the next sync", func() bool {
		ok, _, _ := rs[1].rate.AllowInputTokens(tenant, 20)
		return ok
	})
	// Spend the rest; then the refusal names the budget, which no retry fixes.
	for i := 0; i < 200; i++ {
		rs[i%3].rate.AllowInputTokens(tenant, 10) //nolint:errcheck
		if i%20 == 19 {
			time.Sleep(interval + interval/2)
		}
	}
	waitFor(t, 3*time.Second, "every router to see the budget spent", func() bool {
		for _, r := range rs {
			if r.rate.DailyRefusal(tenant, 10) != auth.RefusalTenantBudget {
				return false
			}
		}
		return true
	})
	key := auth.DailyBudget{TenantID: "u", KeyID: "k1", KeyTokensPerDay: 50}
	rs[0].rate.AllowInputTokens(key, 50) //nolint:errcheck
	if r := rs[0].rate.DailyRefusal(key, 1); r != auth.RefusalKeyBudget || r.RetryAfter() != 0 {
		t.Errorf("spent key budget: %v, want RefusalKeyBudget with no Retry-After", r)
	}
}

// TestTenantUsageSiteWide: every router reports the same site-wide usage
// today for a tenant, summed over its keys and models and over the routers
// that served them, including routers that served nothing for it; another
// tenant's usage never adds to it, and refused charges are not counted.
func TestTenantUsageSiteWide(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "acme", KeyID: "k1", Model: "", KeyTokensPerDay: 10_000}, 100) //nolint:errcheck
	rs[1].rate.AllowInputTokens(auth.DailyBudget{TenantID: "acme", KeyID: "k2", Model: "m", KeyTokensPerDay: 10_000}, 40) //nolint:errcheck
	rs[1].rate.AllowOutputTokens(auth.DailyBudget{TenantID: "acme", KeyID: "k1", Model: "", KeyTokensPerDay: 10_000}, 10) //nolint:errcheck
	rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "other", KeyID: "k9", Model: "", KeyTokensPerDay: 10_000}, 7)  //nolint:errcheck
	rs[0].rate.AllowInputTokens(auth.DailyBudget{TenantID: "acme", KeyID: "k3", Model: "", KeyTokensPerDay: 50}, 500)     //nolint:errcheck // refused: over k3's budget
	waitFor(t, 3*time.Second, "every router to report acme's site total", func() bool {
		for _, r := range rs {
			if used, _ := r.rate.TenantUsageToday("acme"); used != 150 {
				return false
			}
		}
		return true
	})
	for i, r := range rs {
		if got, _ := r.rate.TenantUsageToday("other"); got != 7 {
			t.Errorf("router %d: other's usage %d, want 7", i, got)
		}
	}
}

// Holds stay on the router that set them; the site total counts only what
// the requests settled, so every router sees the exact usage. An estimate
// above usage never reaches the other routers.
func TestDailyHoldSettlesSiteWide(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	b := auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: 3000}
	for i, r := range rs {
		h, ok, _, _ := r.rate.HoldTokens(b, 500)
		if !ok {
			t.Fatalf("router %d: hold refused", i)
		}
		h.Settle(100) //nolint:errcheck
	}
	// A hold still in flight on router 0 only.
	if _, ok, _, _ := rs[0].rate.HoldTokens(b, 200); !ok {
		t.Fatal("hold in flight refused")
	}
	waitFor(t, 5*time.Second, "every router to see the 300 settled", func() bool {
		for i, r := range rs {
			rem, _ := r.rate.RemainingTokens(b)
			want := 2700
			if i == 0 {
				want = 2500 // its own hold counts on it, and only on it
			}
			if rem != want {
				return false
			}
		}
		return true
	})
}

// TestDailyHoldReleaseReturnsLease: a hold released unserved gives its
// tokens back to the router's per-sync lease, so a burst of requests that
// fail before dispatch does not refuse the next ones until the next sync.
func TestDailyHoldReleaseReturnsLease(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 3)
	b := auth.DailyBudget{TenantID: "t", KeyID: "key", Model: "", KeyTokensPerDay: 3000}
	// Each router's lease is about a third of the 3000 left.
	for i := 0; i < 5; i++ {
		h, ok, _, _ := rs[0].rate.HoldTokens(b, 900)
		if !ok {
			t.Fatalf("hold %d of 900 refused after the earlier ones were released", i)
		}
		h.Release()
	}
}
