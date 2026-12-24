// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"hivenet_router/internal/shared"

	"github.com/alicebob/miniredis/v2"
)

// TestPeerAgents: a router sees the agents the other live routers serve, each
// once and never its own, and no longer those of a router that stopped.
func TestPeerAgents(t *testing.T) {
	mr := miniredis.RunT(t)
	// An existing site: see TestPeerAgents_NewStore.
	mr.Set("hivenet:{pc}:born", strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10)) //nolint:errcheck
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

// TestPeerAgents_NewStore: right after the store lost its data the live
// routers are not back in it yet, so "no agent" is not an answer.
func TestPeerAgents_NewStore(t *testing.T) {
	st, err := shared.New(shared.Config{Addrs: []string{miniredis.RunT(t).Addr()}, Prefix: "pc", RouterID: "a", Interval: interval})
	if err != nil {
		t.Fatal(err)
	}
	st.SetAgents(func() []string { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	st.Start(ctx)
	t.Cleanup(func() { cancel(); st.Close() })
	waitFor(t, 5*time.Second, "the first ticks", func() bool { return st.SyncSeq() >= 2 })
	if _, ok := st.PeerAgents(); ok {
		t.Fatal("known on a store created a moment ago")
	}
	waitFor(t, 5*time.Second, "the store to settle", func() bool { _, ok := st.PeerAgents(); return ok })
}
