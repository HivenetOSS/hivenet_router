// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing_test

import (
	"context"
	"testing"

	"hivenet_router/internal/billing"
)

// TestFinishUnservedBillsNothing: a request that reached no output (deadline
// with no response, backend error without usage) ends with zero tokens and
// pays nothing: Finish would raise the zero back to the admission estimate.
func TestFinishUnservedBillsNothing(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 100, Subscribers: 1, Version: 1})
	f.prices = map[string]billing.Price{"*": {Input: 1, Output: 1}}
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)

	unserved, d := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "req-unserved", 9)
	if !d.Admitted() {
		t.Fatal(d)
	}
	unserved.FinishUnserved(billing.OutcomeError, "")

	// control: Finish with the same zeros and an estimate raises them to the input
	control, d := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "req-control", 9)
	if !d.Admitted() {
		t.Fatal(d)
	}
	control.Finish(0, 0, false, billing.OutcomeError, "")

	eventually(t, "both finals", func() bool { return len(f.finals()) == 2 })
	got := f.finals()
	if r := got["req-unserved"]; r.InputTokens != 0 || r.OutputTokens != 0 || !r.Exact {
		t.Fatalf("unserved request recorded %+v, want exact 0/0", r)
	}
	if r := got["req-control"]; r.InputTokens != 9 {
		t.Fatalf("control recorded %+v: the estimate no longer shows the old behaviour", r)
	}
	// the admission's spend is given back
	if _, d := g.Admit(context.Background(), "alice", "k1", "m1", billing.KindChat, "req-next", 9); !d.Admitted() {
		t.Fatalf("spend of the unserved request was kept: %+v", d)
	}
}

// A request the router cut was served up to the cut: FinishUnserved still bills it.
func TestFinishUnservedAfterCutStillBills(t *testing.T) {
	f := newFakeService(t)
	f.set(billing.Snapshot{UserID: "alice", Authorized: true, Amount: 3, Subscribers: 1, Low: true, Version: 1})
	g := newGate(t, f, nil)
	eventually(t, "push stream", g.Reachable)
	tk, d := admit(t, g, "alice", "req-cut")
	if !d.Admitted() {
		t.Fatal("not admitted")
	}
	tk.Bind(func() {})
	tk.Track(10) // past the balance: local stop
	eventually(t, "cut", func() bool { return tk.Cut() != "" })
	tk.FinishUnserved(billing.OutcomeError, "")
	eventually(t, "final", func() bool { _, ok := f.finals()["req-cut"]; return ok })
	if r := f.finals()["req-cut"]; r.OutputTokens == 0 || r.Outcome != billing.OutcomeAborted {
		t.Fatalf("cut request recorded %+v, want aborted with its served tokens", r)
	}
}
