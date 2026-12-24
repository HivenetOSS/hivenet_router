// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package wake_test

import (
	"context"
	"testing"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/wake"
)

// heldReq is a request held in the background; cancel makes its client leave.
type heldReq struct {
	out    <-chan wake.Outcome
	cancel context.CancelFunc
}

// holdOwned starts a hold for owner in the background and waits until the
// holder counts it.
func holdOwned(t *testing.T, h *wake.Holder, model, owner, caller, rid string) heldReq {
	t.Helper()
	before := total(h.Demand())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	out := make(chan wake.Outcome, 1)
	go func() {
		out <- holdNow(h, ctx, model, caller, rid, wake.Options{Budget: time.Minute, Owner: owner})
	}()
	deadline := time.Now().Add(time.Second)
	for total(h.Demand()) == before {
		if time.Now().After(deadline) {
			t.Fatalf("hold %s/%s/%s was not held", owner, caller, rid)
		}
		time.Sleep(time.Millisecond)
	}
	return heldReq{out: out, cancel: cancel}
}

// leave makes the request's client leave and waits until its hold ended.
func (r heldReq) leave(t *testing.T) {
	t.Helper()
	r.cancel()
	if o := outcome(t, r.out, time.Second); o != wake.Gone {
		t.Fatalf("left hold ended as %s, want gone", o)
	}
}

func tryHold(h *wake.Holder, model, owner, caller, rid string) wake.Outcome {
	return holdNow(h, context.Background(), model, caller, rid, wake.Options{Budget: time.Minute, Owner: owner})
}

func newOwnerHolder(perModel int) (*wake.Holder, *fleet) {
	f := &fleet{healthy: map[string]int{}}
	// A high per-caller limit: every request uses its own key, so only the
	// owner share and the per-model limit apply.
	h := wake.NewHolder(wake.Limits{PerModel: perModel, PerCaller: 100, Total: 1000}, f.count, nil)
	h.SetPollInterval(time.Hour)
	return h, f
}

// TestOwnerShare_AloneUsesEverySlot checks that an owner holding alone may
// use the whole per-model limit: the share only shrinks when others hold.
func TestOwnerShare_AloneUsesEverySlot(t *testing.T) {
	h, _ := newOwnerHolder(4)
	for _, rid := range []string{"1", "2", "3", "4"} {
		holdOwned(t, h, "m", "acme", "k"+rid, rid)
	}
	if got := tryHold(h, "m", "acme", "k5", "5"); got != wake.Full {
		t.Fatalf("fifth hold = %s, want full (the per-model limit)", got)
	}
}

// TestOwnerShare_ManyKeysOneOwner checks the case the share exists for: an
// owner with many keys, each within the per-key limit, still holds no more
// than its share when another owner waits for the model.
func TestOwnerShare_ManyKeysOneOwner(t *testing.T) {
	f := &fleet{healthy: map[string]int{}}
	h := wake.NewHolder(wake.Limits{PerModel: 10, PerCaller: 2, Total: 1000}, f.count, nil)
	h.SetPollInterval(time.Hour)
	holdOwned(t, h, "m", "beta", "b1", "1")
	// acme's share is 10/2 = 5, over three keys of 2 each.
	n := 0
	for _, key := range []string{"a1", "a2", "a3"} {
		for _, rid := range []string{"1", "2"} {
			if n < 5 {
				holdOwned(t, h, "m", "acme", key, key+rid)
			} else if got := tryHold(h, "m", "acme", key, key+rid); got != wake.Full {
				t.Fatalf("acme's hold %d = %s, want full (its share is 5)", n+1, got)
			}
			n++
		}
	}
	if got := h.Demand()["m"]; got != 6 {
		t.Fatalf("demand = %d, want 6 (beta 1, acme 5)", got)
	}
}

// TestOwnerShare_SplitsAmongOwners checks the fair share: with two owners
// holding, each may hold half; an owner over its new share keeps what it
// holds but gets no new hold, and is let in again once back within it.
func TestOwnerShare_SplitsAmongOwners(t *testing.T) {
	h, _ := newOwnerHolder(4)

	// acme alone takes 3 of the 4 slots.
	a1 := holdOwned(t, h, "m", "acme", "a1", "1")
	a2 := holdOwned(t, h, "m", "acme", "a2", "2")
	holdOwned(t, h, "m", "acme", "a3", "3")
	// beta arrives: its share is 4/2 = 2. It gets the last free slot.
	holdOwned(t, h, "m", "beta", "b1", "1")
	// The model is full (4 of 4): beta is refused although within its share.
	if got := tryHold(h, "m", "beta", "b2", "2"); got != wake.Full {
		t.Fatalf("beta's second hold on a full model = %s, want full", got)
	}
	// Two of acme's clients leave: acme holds 1, beta 1, two slots free.
	a1.leave(t)
	a2.leave(t)
	// Still over? No: acme holds 1 of its share of 2.
	holdOwned(t, h, "m", "beta", "b3", "3")
	holdOwned(t, h, "m", "acme", "a4", "4")
	// acme 2, beta 2: both at their share, and the model is full.
	if got := tryHold(h, "m", "acme", "a5", "5"); got != wake.Full {
		t.Fatalf("acme at its share = %s, want full", got)
	}
}

// TestOwnerShare_OverShareKeepsItsHolds checks that a request already held
// is never pushed out when other owners arrive, and that the owner over its
// new share is refused new holds while slots are free.
func TestOwnerShare_OverShareKeepsItsHolds(t *testing.T) {
	h, f := newOwnerHolder(6)
	var acme []heldReq
	for _, rid := range []string{"1", "2", "3", "4"} {
		acme = append(acme, holdOwned(t, h, "m", "acme", "a"+rid, rid))
	}
	// Two more owners: the share is 6/3 = 2 each.
	holdOwned(t, h, "m", "beta", "b1", "1")
	holdOwned(t, h, "m", "gamma", "g1", "1")
	// acme holds 4, over its share of 2: refused, and none of its holds
	// is dropped.
	if got := tryHold(h, "m", "acme", "a5", "5"); got != wake.Full {
		t.Fatalf("acme over its share = %s, want full", got)
	}
	if got := h.Demand()["m"]; got != 6 {
		t.Fatalf("demand = %d, want 6: no held request is dropped", got)
	}
	// Every held request, acme's four included, is released by the wake.
	f.set("m", 1)
	h.Wake("m")
	for i, r := range acme {
		if o := outcome(t, r.out, time.Second); o != wake.Woken {
			t.Fatalf("acme's hold %d = %s, want woken", i+1, o)
		}
	}
}

// TestOwnerShare_FreeSlotStillRefusedOverShare checks that a free slot does
// not let an owner over its share in: the slot is kept for the other owners.
func TestOwnerShare_FreeSlotStillRefusedOverShare(t *testing.T) {
	h, _ := newOwnerHolder(4)
	holdOwned(t, h, "m", "acme", "a1", "1")
	holdOwned(t, h, "m", "acme", "a2", "2")
	holdOwned(t, h, "m", "beta", "b1", "1")
	// 3 of 4 held; acme at its share of 2: the free slot is beta's.
	if got := tryHold(h, "m", "acme", "a3", "3"); got != wake.Full {
		t.Fatalf("acme at its share with a free slot = %s, want full", got)
	}
	holdOwned(t, h, "m", "beta", "b2", "2")
}

// TestOwnerShare_AtLeastOne checks that with more owners than slots each new
// owner still gets one slot while the model has room.
func TestOwnerShare_AtLeastOne(t *testing.T) {
	h, _ := newOwnerHolder(3)
	holdOwned(t, h, "m", "o1", "k1", "1")
	holdOwned(t, h, "m", "o2", "k2", "1")
	holdOwned(t, h, "m", "o3", "k3", "1")
	if got := tryHold(h, "m", "o4", "k4", "1"); got != wake.Full {
		t.Fatalf("fourth owner on a full model = %s, want full", got)
	}
	if got := tryHold(h, "m", "o1", "k1", "2"); got != wake.Full {
		t.Fatalf("o1's second hold = %s, want full (share 3/3 = 1)", got)
	}
}

// TestOwnerShare_PerModel checks that the share is counted per model (pool
// key): an owner's holds on one model do not reduce its share on another.
func TestOwnerShare_PerModel(t *testing.T) {
	h, _ := newOwnerHolder(2)
	holdOwned(t, h, "m1", "acme", "a1", "1")
	holdOwned(t, h, "m1", "beta", "b1", "1")
	// On m1 acme's share is 1. On m2 it holds alone: both slots are its own.
	holdOwned(t, h, "m2", "acme", "a2", "2")
	holdOwned(t, h, "m2", "acme", "a3", "3")
	if got := tryHold(h, "m1", "acme", "a4", "4"); got != wake.Full {
		t.Fatalf("acme on m1 = %s, want full", got)
	}
}

// TestHold_PoolsAreSeparate checks that holds are per pool key: a reserved
// pool and the shared pool of the same model have their own limits and their
// own wake, and an agent of one pool never releases the other's requests.
func TestHold_PoolsAreSeparate(t *testing.T) {
	h, f := newOwnerHolder(1)
	shared := domain.PoolKey("m", domain.SharedPool)
	acme := domain.PoolKey("m", "acme")
	beta := domain.PoolKey("m", "beta")
	sh := holdOwned(t, h, shared, "x", "x1", "1")
	ac := holdOwned(t, h, acme, "acme", "a1", "1")
	be := holdOwned(t, h, beta, "beta", "b1", "1")

	d := h.Demand()
	if d[shared] != 1 || d[acme] != 1 || d[beta] != 1 {
		t.Fatalf("demand = %v, want one request in each pool", d)
	}

	// acme's replica comes up: only acme's request is released.
	f.set(acme, 1)
	h.Wake(acme)
	if o := outcome(t, ac.out, time.Second); o != wake.Woken {
		t.Fatalf("acme's request = %s, want woken", o)
	}
	select {
	case o := <-sh.out:
		t.Fatalf("shared request ended (%s) on acme's wake", o)
	case o := <-be.out:
		t.Fatalf("beta's request ended (%s) on acme's wake", o)
	case <-time.After(50 * time.Millisecond):
	}
	// A shared wake does not release beta either.
	f.set(shared, 1)
	h.Wake(shared)
	if o := outcome(t, sh.out, time.Second); o != wake.Woken {
		t.Fatalf("shared request = %s, want woken", o)
	}
	select {
	case o := <-be.out:
		t.Fatalf("beta's request ended (%s) on the shared wake", o)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestOwnerShare_AfterAWokenRequest checks a model whose only request was
// released by a wake and is still in the demand (not answered yet): no owner
// holds anything, and a new hold is taken normally.
func TestOwnerShare_AfterAWokenRequest(t *testing.T) {
	h, f := newOwnerHolder(2)
	f.set("m", 1)
	o, release := h.Hold(context.Background(), "m", "a1", "1", wake.Options{Budget: time.Minute, Owner: "acme"})
	if o != wake.Woken {
		t.Fatalf("first hold = %s, want woken", o)
	}
	defer release()
	f.set("m", 0) // the model went back to zero before the answer
	holdOwned(t, h, "m", "beta", "b1", "1")
	holdOwned(t, h, "m", "beta", "b2", "2")
}

// TestHold_HeldCountsEveryRequest checks Held against the pending demand: a
// client's retries of one request count once in the demand, each in Held,
// as the router's in-flight count counts them. A nil holder holds nothing.
func TestHold_HeldCountsEveryRequest(t *testing.T) {
	h, _ := newOwnerHolder(10)
	if got := (*wake.Holder)(nil).Held(); got != 0 {
		t.Fatalf("nil holder: Held() = %d, want 0", got)
	}
	holdOwned(t, h, "m", "acme", "k1", "same-id")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go holdNow(h, ctx, "m", "k1", "same-id", wake.Options{Budget: time.Minute, Owner: "acme"}) // a retry
	deadline := time.Now().Add(time.Second)
	for h.Held() != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got, demand := h.Held(), h.Demand()["m"]; got != 2 || demand != 1 {
		t.Fatalf("Held() = %d, demand %d; want 2 and 1", got, demand)
	}
	holdOwned(t, h, "m2", "beta", "k2", "other")
	if got := h.Held(); got != 3 {
		t.Fatalf("Held() over two models = %d, want 3", got)
	}
}
