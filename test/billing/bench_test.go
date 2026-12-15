// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/billing"
)

// The gate serializes all users on one mutex (Gate.mu). These benchmarks
// watch the cost of the two hot paths that take it, so a change that makes
// the work under the lock heavier shows up here:
//
//	go test -run '^$' -bench . -cpu 1,4,8 ./test/billing/
//
// Reference (16-core host, Dec 2026): Track 60-70 ns/op on one goroutine,
// 135-200 ns/op at -cpu 8 (also with a drain walking 5,000 streams every
// 10 ms), the same for 1 user as for 1,000 users. That is 5-7 M Track
// calls/s under contention, against ~10 k/s for 200 streams at 50 tokens/s
// (Track runs about once per output token). If a router ever nears that
// ceiling, call Track every N tokens before sharding the lock.

// benchTrack reports Track from parallel goroutines over `streams` running
// requests spread across `users` tenants. The amount is huge: no stop fires.
func benchTrack(b *testing.B, users, streams int) {
	tickets := benchTickets(b, users, streams)
	var next atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		worker := int(next.Add(1))
		n := 0
		for pb.Next() {
			n++
			// each worker its own increasing count, spread over the streams
			tickets[(worker*7919+n)%streams].Track(worker*1_000_000_000 + n)
		}
	})
}

func BenchmarkTrack_1User1000Streams(b *testing.B)     { benchTrack(b, 1, 1000) }
func BenchmarkTrack_1000Users1000Streams(b *testing.B) { benchTrack(b, 1000, 1000) }

// BenchmarkTrackDuringDrain: Track while the drain walks every running
// ticket under the lock once per DrainInterval (10 ms here, 1 s in
// production), against a service that acks at once.
func BenchmarkTrackDuringDrain(b *testing.B) {
	tickets := benchTickets(b, 1000, 5000, func(c *billing.Config) { c.DrainInterval = 10 * time.Millisecond })
	var next atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		worker := int(next.Add(1))
		n := 0
		for pb.Next() {
			n++
			tickets[(worker*7919+n)%len(tickets)].Track(worker*1_000_000_000 + n)
		}
	})
}

// benchTickets starts a gate against the fake service and admits `streams`
// requests spread over `users` tenants.
func benchTickets(b *testing.B, users, streams int, mods ...func(*billing.Config)) []*billing.Ticket {
	b.Helper()
	f := newFakeService(b)
	for u := range users {
		f.set(billing.Snapshot{UserID: billing.ID(fmt.Sprint("u", u)), Authorized: true,
			Amount: 1e18, Subscribers: 1, Version: 1})
	}
	g := newGate(b, f, func(c *billing.Config) {
		for _, m := range mods {
			m(c)
		}
	})
	tickets := make([]*billing.Ticket, streams)
	for i := range tickets {
		t, d := g.Admit(context.Background(), fmt.Sprint("u", i%users), "k", "m", billing.KindChat, fmt.Sprint("req-", i), 0)
		if !d.Admitted() {
			b.Fatalf("admit %d: %+v", i, d)
		}
		tickets[i] = t
	}
	return tickets
}
