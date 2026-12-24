// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"hivenet_router/internal/auth"
)

// countingStore counts the store transactions of owner-scoped writes.
type countingStore struct {
	*auth.BadgerKeyStore
	applies, touches int
}

func (s *countingStore) Apply(version string, put []auth.DynamicKeyEntry, del []string, savedAt, confirmedAt time.Time) error {
	s.applies++
	return s.BadgerKeyStore.Apply(version, put, del, savedAt, confirmedAt)
}

func (s *countingStore) Touch(version string, savedAt, confirmedAt time.Time) error {
	s.touches++
	return s.BadgerKeyStore.Touch(version, savedAt, confirmedAt)
}

// ReplaceOwners applies many owners' replaces and saves them in a few store
// transactions, not one per owner: that is what fills an empty router fast.
// What it saved is what a restart restores, complete.
func TestReplaceOwners_FewTransactions(t *testing.T) {
	dir := t.TempDir()
	store := &countingStore{BadgerKeyStore: openStore(t, dir, testSecret)}
	p := auth.NewDynamicKeyProvider()
	p.SetPerOwnerVersions(true)
	p.SetKeyStore(store)
	if _, err := p.LoadKeyStore(auth.KeyStoreLoadOptions{}); err != nil {
		t.Fatal(err)
	}
	const owners = 3000
	batch := make([]auth.OwnerReplace, owners)
	names := make([]string, owners)
	for i := range batch {
		o := fmt.Sprintf("org-%05d", i)
		names[i] = o
		batch[i] = auth.OwnerReplace{Owner: o, Version: "rev_00000001", Entries: []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}}
	}
	ownerList(t, p, names...)
	before := store.applies + store.touches
	start := time.Now()
	errs, persistErr := p.ReplaceOwners(batch)
	took := time.Since(start)
	if persistErr != nil {
		t.Fatal(persistErr)
	}
	for i, err := range errs {
		if err != nil {
			t.Fatalf("owner %d: %v", i, err)
		}
	}
	if n := store.applies + store.touches - before; n > 4 {
		t.Fatalf("%d store transactions for %d owners, want a few", n, owners)
	}
	t.Logf("%d owners replaced in one call: %v, %d store transactions", owners, took.Round(time.Millisecond), store.applies+store.touches-before)
	wantComplete(t, p, true, "every owner of the list replaced")

	f, rep := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{})
	if rep.Restored != owners || !f.Complete() {
		t.Fatalf("restart: restored %d of %d, complete %v", rep.Restored, owners, f.Complete())
	}
	if !authenticates(f, "k-org-00000") || !authenticates(f, "k-org-02999") {
		t.Fatal("keys of the batch are missing after a restart")
	}
}

// Each owner of a batch stands on its own: a stale one, one with a key of
// another owner and one named twice are refused, the others applied.
func TestReplaceOwners_EachOwnerOnItsOwn(t *testing.T) {
	p := perOwnerProvider()
	syncOwners(t, p, "rev_00000005", "org-old")
	errs, persistErr := p.ReplaceOwners([]auth.OwnerReplace{
		{Owner: "org-a", Version: "rev_00000001", Entries: []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}},
		{Owner: "org-old", Version: "rev_00000004", Entries: nil},                                               // stale
		{Owner: "org-b", Version: "rev_00000001", Entries: []auth.DynamicKeyEntry{persistEntry("a1", "org-b")}}, // org-a's key
		{Owner: "org-a", Version: "rev_00000002", Entries: nil},                                                 // named twice
		{Owner: "org-c", Version: "rev_00000001", Entries: []auth.DynamicKeyEntry{persistEntry("c1", "org-c")}},
	})
	if persistErr != nil {
		t.Fatal(persistErr)
	}
	want := []error{nil, auth.ErrStaleVersion, auth.ErrOwnerMismatch, auth.ErrOwnerTwice, nil}
	for i := range want {
		if !errors.Is(errs[i], want[i]) || (want[i] == nil && errs[i] != nil) {
			t.Errorf("batch[%d]: %v, want %v", i, errs[i], want[i])
		}
	}
	if !authenticates(p, "a1") || !authenticates(p, "c1") || !authenticates(p, "k-org-old") {
		t.Fatal("the owners that were not refused must be applied, the refused ones left as they were")
	}
}
