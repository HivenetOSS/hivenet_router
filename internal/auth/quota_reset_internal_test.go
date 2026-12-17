// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"testing"
	"time"
)

// A bucket must never be absent from the map without being retired already.
// A Flush that holds the old bucket (a slow write to a stalled volume keeps b.mu
// for as long as it lasts) is told apart from the replacement only by `retired`,
// so if the bucket left the map first, a request could create its replacement,
// merge, charge and flush it while that Flush was still to write the old, lower
// count over it: the charge would be lost. Dropping a bucket therefore waits for
// whoever holds its lock, and only then removes it.
func TestResetRetiresABucketBeforeItLeavesTheMap(t *testing.T) {
	l := NewInMemoryLimiter()
	const name = "bucket"
	b := l.getOrCreateDaily(name)

	b.mu.Lock() // a Flush in the middle of its write
	done := make(chan struct{})
	go func() {
		l.resetKeeping(nil)
		close(done)
	}()

	select {
	case <-done:
		b.mu.Unlock()
		t.Fatal("resetKeeping finished while the bucket's lock was held")
	case <-time.After(100 * time.Millisecond):
	}
	if _, ok := l.dailyBuckets.Load(name); !ok {
		b.mu.Unlock()
		t.Fatal("the bucket left the map before it was retired: a replacement could be created while a Flush still holds the old one")
	}

	b.mu.Unlock() // the Flush finishes its write
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("resetKeeping did not finish after the lock was released")
	}
	if _, ok := l.dailyBuckets.Load(name); ok {
		t.Fatal("the bucket is still in the map after the reset")
	}
	b.mu.Lock()
	retired := b.retired
	b.mu.Unlock()
	if !retired {
		t.Fatal("the dropped bucket was not retired")
	}
}
