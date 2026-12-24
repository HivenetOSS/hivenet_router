// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/shared"

	"github.com/alicebob/miniredis/v2"
)

// TestClaim: a name has one holder in the whole site, whichever router is
// asked. The first holder keeps it for as long as it is renewed, by any
// router; another holder is told who has it; a claim that is not renewed
// ends by itself; and with the store down the answer is an error, never a
// holder.
func TestClaim(t *testing.T) {
	mr := miniredis.RunT(t)
	start := func(id string) *shared.Store {
		t.Helper()
		st, err := shared.New(shared.Config{Addrs: []string{mr.Addr()}, Prefix: "cl", RouterID: id, Interval: interval})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		st.Start(ctx)
		t.Cleanup(func() { cancel(); st.Close() })
		waitFor(t, 5*time.Second, "router "+id+" connected", func() bool { return st.SyncSeq() >= 1 })
		return st
	}
	a, b := start("a"), start("b")
	ctx := context.Background()
	claim := func(st *shared.Store, name, holder string, ttl time.Duration) string {
		t.Helper()
		got, err := st.Claim(ctx, "replica", name, holder, ttl)
		if err != nil {
			t.Fatalf("Claim(%s, %s): %v", name, holder, err)
		}
		return got
	}
	if got := claim(a, "acme-0", "peer-real", time.Minute); got != "peer-real" {
		t.Fatalf("first claim: holder %q, want peer-real", got)
	}
	// On another router: the copy is told who has it, the real one renews.
	if got := claim(b, "acme-0", "peer-copy", time.Minute); got != "peer-real" {
		t.Fatalf("a second holder on another router: %q, want peer-real", got)
	}
	if got := claim(b, "acme-0", "peer-real", time.Minute); got != "peer-real" {
		t.Fatalf("the same holder on another router: %q, want peer-real", got)
	}
	// Another name, and another kind, are other claims.
	if got := claim(b, "acme-1", "peer-copy", time.Minute); got != "peer-copy" {
		t.Fatalf("another name: %q, want peer-copy", got)
	}
	if got, err := b.Claim(ctx, "other", "acme-0", "peer-copy", time.Minute); err != nil || got != "peer-copy" {
		t.Fatalf("another kind: %q, %v", got, err)
	}

	// Not renewed: the claim ends, and the next holder takes it.
	claim(a, "beta-0", "peer-old", 200*time.Millisecond)
	mr.FastForward(300 * time.Millisecond)
	if got := claim(b, "beta-0", "peer-new", time.Minute); got != "peer-new" {
		t.Fatalf("after the claim ended: %q, want peer-new", got)
	}

	// Two routers, two holders, the same moment: one holder for both.
	for i := 0; i < 50; i++ {
		name := "race-" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		var got [2]string
		var wg sync.WaitGroup
		for j, st := range []*shared.Store{a, b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				got[j], _ = st.Claim(ctx, "replica", name, []string{"peer-x", "peer-y"}[j], time.Minute)
			}()
		}
		wg.Wait()
		if got[0] == "" || got[0] != got[1] {
			t.Fatalf("round %d: the two routers see holders %q and %q, want the same one", i, got[0], got[1])
		}
	}

	// The store stops answering: an error, at once.
	mr.Close()
	waitFor(t, 5*time.Second, "the store seen down", func() bool {
		_, err := a.Claim(ctx, "replica", "acme-0", "peer-copy", time.Minute)
		return err != nil
	})
	start2 := time.Now()
	if got, err := a.Claim(ctx, "replica", "acme-0", "peer-copy", time.Minute); err == nil || got != "" || time.Since(start2) > time.Second {
		t.Fatalf("store down: holder %q, err %v after %v; want an error at once and no holder", got, err, time.Since(start2))
	}
}
