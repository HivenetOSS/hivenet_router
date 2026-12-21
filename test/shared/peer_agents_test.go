// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"hivenet_router/internal/shared"

	"github.com/alicebob/miniredis/v2"
)

// TestPeerAgents: a router sees the agents the other live routers serve, each
// once and never its own, and no longer those of a router that stopped.
func TestPeerAgents(t *testing.T) {
	mr := miniredis.RunT(t)
	start := func(id string, agents ...string) (*shared.Store, func()) {
		t.Helper()
		st, err := shared.New(shared.Config{Addrs: []string{mr.Addr()}, Prefix: "pc", RouterID: id, Interval: interval})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := st.PeerAgents(); ok {
			t.Fatal("known before the first tick")
		}
		st.SetAgents(func() []string { return agents })
		ctx, cancel := context.WithCancel(context.Background())
		st.Start(ctx)
		stop := func() { cancel(); st.Close() }
		t.Cleanup(stop)
		return st, stop
	}
	want := func(st *shared.Store, ids ...string) {
		t.Helper()
		waitFor(t, 5*time.Second, fmt.Sprintf("agents %v", ids), func() bool {
			got, ok := st.PeerAgents()
			slices.Sort(got)
			return ok && slices.Equal(got, ids)
		})
	}
	a, _ := start("a", "x", "y")
	want(a)
	_, stopB := start("b", "y", "z")
	c, _ := start("c")
	want(c, "x", "y", "z")
	want(a, "y", "z")
	stopB()
	want(c, "x", "y")
}
