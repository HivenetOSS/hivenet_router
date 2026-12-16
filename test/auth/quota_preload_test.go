// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/auth"
)

// flakyQuotaStore is a DailyQuotaStore whose reads and writes can be made to
// fail, like the on-disk store while its helper process is restarting or
// the volume is stalled.
type flakyQuotaStore struct {
	mu        sync.Mutex
	m         map[string]int64
	failReads atomic.Bool
	failSets  atomic.Bool
}

var errStoreUnavailable = errors.New("storage unavailable")

func (s *flakyQuotaStore) GetTokensUsed(key string) (int64, error) {
	if s.failReads.Load() {
		return 0, errStoreUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[key], nil
}

func (s *flakyQuotaStore) SetTokensUsed(key string, n int64, _ time.Duration) error {
	if s.failSets.Load() {
		return errStoreUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[key] = n
	return nil
}

func (s *flakyQuotaStore) stored() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var max int64
	for _, v := range s.m {
		if v > max {
			max = v
		}
	}
	return max
}

// usedAndFlushed returns a store holding a key's daily usage of used tokens,
// as left by a router that spent them and flushed before it stopped.
func usedAndFlushed(t *testing.T, b auth.DailyBudget, used int) *flakyQuotaStore {
	t.Helper()
	store := &flakyQuotaStore{m: map[string]int64{}}
	l := auth.NewBadgerLimiter(store)
	if ok, _, err := l.AllowOutputTokens(b, used); err != nil || !ok {
		t.Fatalf("seeding %d tokens: ok=%v err=%v", used, ok, err)
	}
	l.Flush()
	if got := store.stored(); got != int64(used) {
		t.Fatalf("seeded store holds %d, want %d", got, used)
	}
	return store
}

// A read error during the preload must not make the limiter start the day
// from zero for good. The stored count (900) is merged, with what was
// charged meanwhile (500), as soon as it can be read, and the stored counter
// is never lowered in between.
func TestBadgerLimiter_PreloadReadErrorIsRetriedAndMerged(t *testing.T) {
	b := keyBudget(2000)
	store := usedAndFlushed(t, b, 900)

	restarted := auth.NewBadgerLimiter(store)
	store.failReads.Store(true) // the helper is restarting

	if ok, _, err := restarted.AllowOutputTokens(b, 500); err != nil || !ok {
		t.Fatalf("a charge while the store is unavailable: ok=%v err=%v (the store being down must not stop traffic)", ok, err)
	}
	restarted.Flush() // must not write 500 over the stored 900
	if got := store.stored(); got != 900 {
		t.Fatalf("stored counter = %d after a flush with the store unreadable, want 900 untouched", got)
	}

	store.failReads.Store(false)
	if got := remaining(t, restarted, b); got != 600 {
		t.Fatalf("remaining = %d once the store is readable, want 600 (900 stored + 500 charged out of 2000)", got)
	}
	restarted.Flush()
	if got := store.stored(); got != 1400 {
		t.Fatalf("stored counter = %d after recovery, want 1400 (900 + 500)", got)
	}
}

// The retry happens at the next flush as well, with no request in between.
func TestBadgerLimiter_FlushRetriesAnUnreadPreload(t *testing.T) {
	b := keyBudget(2000)
	store := usedAndFlushed(t, b, 900)

	restarted := auth.NewBadgerLimiter(store)
	store.failReads.Store(true)
	restarted.AllowOutputTokens(b, 100) //nolint:errcheck
	restarted.Flush()
	if got := store.stored(); got != 900 {
		t.Fatalf("stored = %d while unreadable, want 900", got)
	}
	store.failReads.Store(false)
	restarted.Flush() // reads 900, merges the 100, writes 1000
	if got := store.stored(); got != 1000 {
		t.Fatalf("stored = %d after the next flush, want 1000", got)
	}
}

// A reset (SIGHUP) with the store unavailable must not drop the charges made
// since the last successful flush.
func TestBadgerLimiter_ResetKeepsWhatItCouldNotPersist(t *testing.T) {
	b := keyBudget(2000)
	store := usedAndFlushed(t, b, 900)

	l := auth.NewBadgerLimiter(store)
	if got := remaining(t, l, b); got != 1100 { // preloads the 900
		t.Fatalf("remaining after the preload = %d, want 1100", got)
	}
	l.AllowOutputTokens(b, 300) //nolint:errcheck
	store.failSets.Store(true)
	l.Reset() // cannot persist the 300
	store.failSets.Store(false)

	if got := remaining(t, l, b); got != 800 {
		t.Fatalf("remaining after a reset with the store down = %d, want 800 (1200 used)", got)
	}
	l.Flush()
	if got := store.stored(); got != 1200 {
		t.Fatalf("stored = %d, want 1200", got)
	}
}

// With the store healthy, nothing changes: a restart reads what was flushed.
func TestBadgerLimiter_PreloadStillRestoresUsage(t *testing.T) {
	b := keyBudget(2000)
	store := usedAndFlushed(t, b, 700)
	restarted := auth.NewBadgerLimiter(store)
	if got := remaining(t, restarted, b); got != 1300 {
		t.Fatalf("remaining after a restart = %d, want 1300", got)
	}
	restarted.Flush()
	if got := store.stored(); got != 700 {
		t.Fatalf("a flush without new charges changed the stored counter to %d, want 700", got)
	}
}
