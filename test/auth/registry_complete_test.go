// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"

	"hivenet_router/internal/auth"
)

// syncOwners replaces each owner with one key, as key-sync does.
func syncOwners(t *testing.T, p *auth.DynamicKeyProvider, version string, owners ...string) {
	t.Helper()
	for _, o := range owners {
		if err := p.ReplaceOwner(version, o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}); err != nil {
			t.Fatal(err)
		}
	}
}

func ownerList(t *testing.T, p *auth.DynamicKeyProvider, owners ...string) {
	t.Helper()
	if _, err := p.ReconcileOwners(owners, len(owners) == 0); err != nil {
		t.Fatal(err)
	}
}

func wantComplete(t *testing.T, p *auth.DynamicKeyProvider, want bool, when string) {
	t.Helper()
	if got := p.Complete(); got != want {
		t.Fatalf("%s: Complete() = %v, want %v", when, got, want)
	}
}

// A per-owner registry is complete once the live-owner list has arrived and
// every owner on it was replaced, in whichever order; then it stays complete.
func TestComplete_PerOwner(t *testing.T) {
	t.Run("replaces, then the list", func(t *testing.T) {
		p := perOwnerProvider()
		wantComplete(t, p, false, "empty")
		syncOwners(t, p, "rev_00000001", "org-a", "org-b")
		wantComplete(t, p, false, "without the list the router cannot know an owner is missing")
		ownerList(t, p, "org-a", "org-b")
		wantComplete(t, p, true, "list received")
		ownerList(t, p, "org-a", "org-b", "org-new")
		wantComplete(t, p, true, "a new owner must not take the router out of service")
	})
	t.Run("the list first", func(t *testing.T) {
		p := perOwnerProvider()
		ownerList(t, p, "org-a", "org-b", "org-c")
		syncOwners(t, p, "rev_00000001", "org-a")
		if err := p.Upsert("rev_00000001", persistEntry("k-org-b", "org-b")); err != nil {
			t.Fatal(err)
		}
		if pending := p.OwnerReport().Pending; fmt.Sprint(pending) != "[org-b org-c]" {
			t.Fatalf("pending = %v: an upsert brings one key, not the owner's set", pending)
		}
		// A later list replaces the earlier one.
		ownerList(t, p, "org-a", "org-b")
		wantComplete(t, p, false, "org-b is still pending")
		if err := p.ReplaceOwner("rev_00000001", "org-b", nil); err != nil {
			t.Fatal(err)
		}
		wantComplete(t, p, true, "an owner without keys is replaced by an empty set")
	})
	t.Run("no owner at all", func(t *testing.T) {
		p := perOwnerProvider()
		ownerList(t, p)
		wantComplete(t, p, true, "an explicit empty list")
	})
}

// One owner whose replace is refused as invalid does not hold the router
// back; a stale replace does not count.
func TestComplete_RefusedOwner(t *testing.T) {
	for _, listFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("listFirst=%v", listFirst), func(t *testing.T) {
			p := perOwnerProvider()
			if listFirst {
				ownerList(t, p, "org-a", "org-bad")
			}
			syncOwners(t, p, "rev_00000001", "org-a")
			wantComplete(t, p, false, "org-bad is missing")
			p.ReplaceRefused("org-bad")
			if !listFirst {
				ownerList(t, p, "org-a", "org-bad")
			}
			wantComplete(t, p, true, "org-bad refused")
		})
	}
	p := perOwnerProvider()
	ownerList(t, p, "org-a")
	p.ReplaceRefused("org-other")
	wantComplete(t, p, false, "another owner's refusal")
}

// A single-tenant registry is complete after a full replace, not after a
// single-key push.
func TestComplete_SingleTenant(t *testing.T) {
	dir := t.TempDir()
	p := newPersistent(t, dir, nil)
	if err := p.Upsert("rev_00000001", persistEntry("a1", "org-a")); err != nil {
		t.Fatal(err)
	}
	wantComplete(t, p, false, "one upsert")
	f, _ := reopen(t, p, dir, nil, false, auth.KeyStoreLoadOptions{})
	wantComplete(t, f, false, "restarted before the first full replace")
	if err := f.ReplaceAll("rev_00000002", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	wantComplete(t, f, true, "full replace")
	g, _ := reopen(t, f, dir, nil, false, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	wantComplete(t, g, true, "restored")
}

// A restart restores the complete state with the keys: complete at once
// after a complete sync, not after one that was interrupted.
func TestComplete_Restart(t *testing.T) {
	opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}
	t.Run("interrupted sync", func(t *testing.T) {
		dir := t.TempDir()
		p := newPerOwnerPersistent(t, dir, nil)
		syncOwners(t, p, "rev_00000001", "org-a")
		f, rep := reopen(t, p, dir, nil, true, opts)
		if rep.Restored != 1 {
			t.Fatalf("report = %+v", rep)
		}
		wantComplete(t, f, false, "org-b never arrived")
		ownerList(t, f, "org-a", "org-b")
		if pending := f.OwnerReport().Pending; fmt.Sprint(pending) != "[org-a org-b]" {
			t.Fatalf("pending = %v: an incomplete store proves nothing about its owners", pending)
		}
		syncOwners(t, f, "rev_00000001", "org-a", "org-b")
		wantComplete(t, f, true, "both replaced")
		g, _ := reopen(t, f, dir, nil, true, opts)
		wantComplete(t, g, true, "restart after the last replace")
	})
	t.Run("the list completes it", func(t *testing.T) {
		dir := t.TempDir()
		p := newPerOwnerPersistent(t, dir, nil)
		syncOwners(t, p, "rev_00000001", "org-a")
		ownerList(t, p, "org-a") // removes nobody, but must reach the disk
		f, _ := reopen(t, p, dir, nil, true, opts)
		wantComplete(t, f, true, "restart after the list")
	})
	t.Run("a refusal completes it", func(t *testing.T) {
		dir := t.TempDir()
		p := newPerOwnerPersistent(t, dir, nil)
		syncOwners(t, p, "rev_00000001", "org-a")
		ownerList(t, p, "org-a", "org-bad")
		p.ReplaceRefused("org-bad")
		f, _ := reopen(t, p, dir, nil, true, opts)
		wantComplete(t, f, true, "restart after the refusal")
	})
	t.Run("an empty list confirms an empty registry", func(t *testing.T) {
		// A site with no owner yet: key-sync sends an empty list (allow_empty)
		// and nothing else. With a max age, a snapshot never confirmed is
		// discarded at restore, so the empty list must count as a
		// confirmation, also when it changes nothing.
		dir := t.TempDir()
		clock := &fakeClock{t: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
		p := newPerOwnerPersistent(t, dir, clock)
		ownerList(t, p)
		wantComplete(t, p, true, "after the empty list")
		f, rep := reopen(t, p, dir, clock, true, opts)
		if rep.Discarded != "" {
			t.Fatalf("snapshot discarded: %s", rep.Discarded)
		}
		wantComplete(t, f, true, "restart after the empty list")
		// The periodic empty list, which changes nothing, still refreshes
		// the confirmation: 50 + 50 min since the first list, 50 since the
		// second, with a 1 h max age.
		clock.Add(50 * time.Minute)
		ownerList(t, f)
		clock.Add(50 * time.Minute)
		g, rep := reopen(t, f, dir, clock, true, opts)
		if rep.Discarded != "" {
			t.Fatalf("snapshot discarded after a second empty list: %s", rep.Discarded)
		}
		wantComplete(t, g, true, "restart after the second empty list")
	})
	t.Run("degraded store", func(t *testing.T) {
		p := newPerOwnerPersistent(t, t.TempDir(), nil)
		syncOwners(t, p, "rev_00000001", "org-a")
		ownerList(t, p, "org-a")
		p.DegradeKeyStore("test")
		wantComplete(t, p, false, "the registry was emptied")
	})
}

// Keys lost at a restore (a stale owner, a damaged record) make the registry
// incomplete, and it stays so over further restarts: the dropped records are
// gone, so only the stored state can tell.
func TestComplete_LostAtRestore(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}
	for name, lose := range map[string]func(t *testing.T, dir string, clock *fakeClock){
		"stale owner": nil,
		"damaged key": func(t *testing.T, dir string, _ *fakeClock) {
			editStore(t, dir, func(txn *badger.Txn) error {
				it := txn.NewIterator(badger.DefaultIteratorOptions)
				defer it.Close()
				for it.Rewind(); it.Valid(); it.Next() {
					if k := it.Item().KeyCopy(nil); strings.HasSuffix(string(k), ":key:k-org-b") {
						return txn.Set(k, []byte("damaged"))
					}
				}
				return fmt.Errorf("org-b's key record not found")
			})
		},
		"missing owner record": func(t *testing.T, dir string, _ *fakeClock) {
			records := ownerRecords(t, dir)
			editStore(t, dir, func(txn *badger.Txn) error {
				for k := range records {
					if strings.HasSuffix(k, ":org-b") {
						return txn.Delete([]byte(k))
					}
				}
				return fmt.Errorf("org-b's owner record not found")
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			clock := &fakeClock{t: start}
			p := newPerOwnerPersistent(t, dir, clock)
			syncOwners(t, p, "rev_00000001", "org-a", "org-b")
			ownerList(t, p, "org-a", "org-b")
			wantComplete(t, p, true, "synced")
			if lose == nil {
				clock.Add(50 * time.Minute)
				syncOwners(t, p, "rev_00000002", "org-a")
				clock.Add(20 * time.Minute) // org-b's last replace is now 70 min old
			}
			if err := p.CloseKeyStore(); err != nil {
				t.Fatal(err)
			}
			if lose != nil {
				lose(t, dir, clock)
			}
			f := newPerOwnerPersistent(t, dir, clock)
			if _, err := f.LoadKeyStore(opts); err != nil {
				t.Fatal(err)
			}
			if !authenticates(f, "k-org-a") || authenticates(f, "k-org-b") {
				t.Fatal("want org-a restored and org-b lost")
			}
			wantComplete(t, f, false, "org-b's key was lost")
			g, rep := reopen(t, f, dir, clock, true, opts)
			if rep.Skipped != 0 || rep.StaleOwners != nil {
				t.Fatalf("report = %+v, want nothing left to drop", rep)
			}
			wantComplete(t, g, false, "second restart")
			ownerList(t, g, "org-a", "org-b")
			wantComplete(t, g, false, "org-b is pending")
			syncOwners(t, g, "rev_00000003", "org-a", "org-b")
			wantComplete(t, g, true, "org-b replaced")
		})
	}
}

// An expired key is not a loss: the registry stays complete.
func TestComplete_ExpiredKeyIsNotALoss(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPerOwnerPersistent(t, dir, clock)
	e := persistEntry("a1", "org-a")
	at := clock.Now().Add(time.Minute)
	e.ExpiresAt = &at
	if err := p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{e}); err != nil {
		t.Fatal(err)
	}
	ownerList(t, p, "org-a")
	clock.Add(2 * time.Minute)
	f, rep := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if rep.Skipped != 1 {
		t.Fatalf("report = %+v, want the expired key skipped", rep)
	}
	wantComplete(t, f, true, "only an expired key was dropped")
}

// OwnerReport lists every owner with its version, key count and whether it
// was replaced since startup.
func TestOwnerReport(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000003", "org-b", "org-a")
	if err := p.DeleteOwned("rev_00000004", "org-b", "k-org-b"); err != nil {
		t.Fatal(err)
	}
	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{})
	syncOwners(t, f, "rev_00000005", "org-a")
	rep := f.OwnerReport()
	owners, pending := rep.Owners, rep.Pending
	want := []auth.OwnerStatus{
		{Owner: "org-a", Version: "rev_00000005", Count: 1, Confirmed: true},
		{Owner: "org-b", Version: "rev_00000004", Count: 0, Confirmed: false},
	}
	if fmt.Sprint(owners) != fmt.Sprint(want) || len(pending) != 0 {
		t.Fatalf("owners = %+v pending %v, want %+v", owners, pending, want)
	}
}

// Refused owners are reported until a replace is applied or the live-owner
// list leaves them out.
func TestOwnerReport_Refused(t *testing.T) {
	p := perOwnerProvider()
	want := func(when, refused string) {
		t.Helper()
		if got := fmt.Sprint(p.OwnerReport().Refused); got != refused {
			t.Fatalf("%s: refused = %v, want %v", when, got, refused)
		}
	}
	syncOwners(t, p, "rev_00000001", "org-a")
	p.ReplaceRefused("org-b")
	p.ReplaceRefused("org-gone")
	want("refused", "[org-b org-gone]")
	ownerList(t, p, "org-a", "org-b")
	want("listed", "[org-b]")
	wantComplete(t, p, true, "org-b refused")
	syncOwners(t, p, "rev_00000001", "org-b")
	want("replaced", "[]")
	p.ReplaceRefused("org-b") // complete and confirmed: still reported
	want("refused again", "[org-b]")
}

// A live-owner list with an invalid name is refused and removes nobody, but
// its valid owners are the ones waited for.
func TestComplete_InvalidNameInTheList(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a", "org-old")
	if _, err := p.ReconcileOwners([]string{"admin"}, false); err == nil {
		t.Fatal("reserved name accepted")
	}
	wantComplete(t, p, false, "a list with no valid name says nothing")
	if _, err := p.ReconcileOwners([]string{"org-a", "admin", "org-b"}, false); err == nil {
		t.Fatal("reserved name accepted")
	}
	wantComplete(t, p, false, "org-b is missing")
	syncOwners(t, p, "rev_00000001", "org-b")
	wantComplete(t, p, true, "org-b replaced")
	if !authenticates(p, "k-org-old") {
		t.Fatal("a refused list removed an owner")
	}
	// The same list last: it completes the registry, on disk too.
	dir = t.TempDir()
	p = newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a")
	if _, err := p.ReconcileOwners([]string{"org-a", ""}, false); err == nil {
		t.Fatal("empty name accepted")
	}
	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	wantComplete(t, f, true, "restored")
}

// editMeta rewrites the meta record of the (closed) store at dir through a
// store of its own, as a router that does not track the complete state does.
func editMeta(t *testing.T, dir string) {
	t.Helper()
	s := openStore(t, dir, testSecret)
	snap, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	s.SetOwnerState(auth.OwnerState{PerOwner: snap.Owners.PerOwner})
	if err := s.Touch(snap.Version, time.Now(), time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A store last written by a router that does not track the complete state
// (an upgrade, or a rollback in between) proves nothing: its keys are
// restored, but every owner is waited for.
func TestComplete_StoreOfAnOlderRouter(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a")
	ownerList(t, p, "org-a")
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	if _, ok := rawMeta(t, dir)["complete"]; !ok {
		t.Fatal("the complete state is not in the meta record")
	}
	editMeta(t, dir)
	if _, ok := rawMeta(t, dir)["complete"]; ok {
		t.Fatal("the older router's record has the field")
	}
	f := newPerOwnerPersistent(t, dir, nil)
	if _, err := f.LoadKeyStore(auth.KeyStoreLoadOptions{MaxAge: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if !authenticates(f, "k-org-a") {
		t.Fatal("org-a not restored")
	}
	wantComplete(t, f, false, "no router recorded a complete registry")
}

// A key the admission check drops at a restore is lost: once the policy is
// fixed, nothing else would say it is missing.
func TestComplete_KeyRefusedAtRestore(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a", "org-b")
	ownerList(t, p, "org-a", "org-b")
	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour, Admit: func(e auth.DynamicKeyEntry) error {
		if e.Owner == "org-b" {
			return errors.New("policy")
		}
		return nil
	}})
	wantComplete(t, f, false, "org-b's key was dropped")
	g, _ := reopen(t, f, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	wantComplete(t, g, false, "policy fixed, key still missing")
}

// faultyStore fails the next Touch or DeleteRecords.
type faultyStore struct {
	*auth.BadgerKeyStore
	failTouch, failDelete bool
}

func (s *faultyStore) Touch(version string, savedAt, confirmedAt time.Time) error {
	if s.failTouch {
		s.failTouch = false
		return errors.New("disk error")
	}
	return s.BadgerKeyStore.Touch(version, savedAt, confirmedAt)
}

func (s *faultyStore) DeleteRecords(ids []string) error {
	if s.failDelete {
		s.failDelete = false
		return errors.New("disk error")
	}
	return s.BadgerKeyStore.DeleteRecords(ids)
}

// When a restore cannot clean the store up, the keys it dropped must not come
// back: a stale owner's key revoked upstream is not in memory, so the
// owner's next replace alone would leave it on disk, confirmed again.
func TestRestore_FailedCleanupDoesNotRevokeInVain(t *testing.T) {
	opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}
	for name, fault := range map[string]faultyStore{"mark": {failTouch: true}, "delete": {failDelete: true}} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			p := newPerOwnerPersistent(t, dir, clock)
			syncOwners(t, p, "rev_00000001", "org-a", "org-b")
			ownerList(t, p, "org-a", "org-b")
			clock.Add(50 * time.Minute)
			syncOwners(t, p, "rev_00000002", "org-a")
			clock.Add(20 * time.Minute) // org-b is stale now
			if err := p.CloseKeyStore(); err != nil {
				t.Fatal(err)
			}
			open := func() *auth.DynamicKeyProvider {
				f := auth.NewDynamicKeyProvider()
				f.SetClock(clock.Now)
				f.SetPerOwnerVersions(true)
				f.SetPersistRetryBackoff(time.Hour, time.Hour) // the next write repairs it, not the retry
				fault := fault
				fault.BadgerKeyStore = openStore(t, dir, testSecret)
				f.SetKeyStore(&fault)
				t.Cleanup(func() { f.CloseKeyStore() }) //nolint:errcheck
				if _, err := f.LoadKeyStore(opts); err != nil {
					t.Fatal(err)
				}
				return f
			}
			// A restart before any repair still finds that keys are missing.
			f := open()
			wantComplete(t, f, false, "org-b lost")
			if !f.KeyStoreStatus().Dirty {
				t.Fatal("the store lags memory and is not marked dirty")
			}
			// Upstream revoked org-b's key: its set is empty.
			if err := f.ReplaceOwner("rev_00000003", "org-b", nil); err != nil {
				t.Fatal(err)
			}
			g, _ := reopen(t, f, dir, clock, true, opts)
			if authenticates(g, "k-org-b") {
				t.Fatal("a revoked key came back")
			}
			wantComplete(t, g, false, "org-a was not replaced since the loss")
		})
	}
}

// The records stay on disk when the mark cannot be written, so a crash before
// the repair still finds them, and knows that keys are missing.
func TestRestore_FailedMarkKeepsTheEvidence(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a")
	ownerList(t, p, "org-a")
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	store := &faultyStore{BadgerKeyStore: openStore(t, dir, testSecret), failTouch: true}
	f := auth.NewDynamicKeyProvider()
	f.SetPerOwnerVersions(true)
	f.SetPersistRetryBackoff(time.Hour, time.Hour)
	f.SetKeyStore(store)
	refuse := func(auth.DynamicKeyEntry) error { return errors.New("policy") }
	if _, err := f.LoadKeyStore(auth.KeyStoreLoadOptions{MaxAge: time.Hour, Admit: refuse}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil { // a crash: no final write
		t.Fatal(err)
	}
	if got := storedKeys(t, dir); got != 1 {
		t.Fatalf("%d key records left, want the one that could not be marked as lost", got)
	}
}

func storedKeys(t *testing.T, dir string) int {
	t.Helper()
	s := openStore(t, dir, testSecret)
	defer s.Close() //nolint:errcheck
	snap, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return len(snap.Keys)
}

// A complete store that is discarded is reset to an empty one, which is not
// complete: with no max age, the next start would restore "nothing" as if it
// were every key.
func TestComplete_DiscardedStore(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000001", "org-a")
	ownerList(t, p, "org-a")
	f, rep := reopen(t, p, dir, nil, false, auth.KeyStoreLoadOptions{}) // single-tenant now
	if rep.Discarded == "" {
		t.Fatalf("report = %+v, want the snapshot discarded", rep)
	}
	wantComplete(t, f, false, "discarded")
	for _, perOwner := range []bool{false, true} {
		f, _ = reopen(t, f, dir, nil, perOwner, auth.KeyStoreLoadOptions{})
		wantComplete(t, f, false, fmt.Sprintf("empty store, perOwner=%v", perOwner))
	}
}

// A registry in which no owner of the list could be loaded is not complete:
// when every owner is refused the sync itself is at fault, and a router in
// that state would answer 401 to all of its traffic. One owner that loads is
// enough for the refused ones not to be waited for.
func TestComplete_NotThroughRefusalsAlone(t *testing.T) {
	p := perOwnerProvider()
	ownerList(t, p, "org-a", "org-b", "org-c")
	for _, o := range []string{"org-a", "org-b", "org-c"} {
		p.ReplaceRefused(o)
	}
	rep := p.OwnerReport()
	if rep.Complete || len(rep.Pending) != 0 || len(rep.Refused) != 3 {
		t.Fatalf("every owner refused: complete=%v pending=%v refused=%v; want not complete", rep.Complete, rep.Pending, rep.Refused)
	}
	syncOwners(t, p, "rev_00000001", "org-b")
	wantComplete(t, p, true, "one owner loaded, the two others refused")
}

// An owner whose replace is refused for a reason another push may cure (a
// stale version, a key registered to another owner) is waited for, but not
// for ever: after the wait it is released, so it does not keep the router out
// of service for every owner. That is not stored: after a restart it is
// waited for again. An applied replace settles it for good.
func TestComplete_CurableRefusalIsWaitedForABoundedTime(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	opts := auth.KeyStoreLoadOptions{}
	p := newPerOwnerPersistent(t, dir, clock)
	ownerList(t, p, "org-a", "org-b")
	syncOwners(t, p, "rev_00000001", "org-a")
	wantComplete(t, p, false, "org-b is missing")

	if got := p.ReleaseOverdue(5 * time.Minute); len(got) != 0 {
		t.Fatalf("released %v: an owner that was never refused is waited for without limit", got)
	}
	clock.Add(time.Hour)
	if got := p.ReleaseOverdue(5 * time.Minute); len(got) != 0 || p.Complete() {
		t.Fatalf("released %v after an hour without any refusal", got)
	}
	p.ReplaceDeferred("org-b") // its replace came, and was refused as stale
	clock.Add(4 * time.Minute)
	p.ReplaceDeferred("org-b") // a retry does not restart the clock
	if got := p.ReleaseOverdue(5 * time.Minute); len(got) != 0 || p.Complete() {
		t.Fatalf("released %v after 4 minutes", got)
	}
	if got := p.ReleaseOverdue(0); len(got) != 0 {
		t.Fatalf("released %v with no limit configured", got)
	}
	clock.Add(time.Minute)
	if got := p.ReleaseOverdue(5 * time.Minute); fmt.Sprint(got) != "[org-b]" {
		t.Fatalf("released %v after 5 minutes, want [org-b]", got)
	}
	rep := p.OwnerReport()
	if !rep.Complete || len(rep.Pending) != 0 || fmt.Sprint(rep.Released) != "[org-b]" {
		t.Fatalf("after the release: %+v", rep)
	}

	// Not stored as complete: a restart waits for org-b again.
	if err := p.StampKeyStore(); err != nil {
		t.Fatal(err)
	}
	f, _ := reopen(t, p, dir, clock, true, opts)
	wantComplete(t, f, false, "restart after a release")

	// An applied replace settles it, and that is stored.
	ownerList(t, f, "org-a", "org-b")
	syncOwners(t, f, "rev_00000002", "org-a", "org-b")
	wantComplete(t, f, true, "org-b replaced")
	if rel := f.OwnerReport().Released; len(rel) != 0 {
		t.Fatalf("released = %v after its replace", rel)
	}
	g, _ := reopen(t, f, dir, clock, true, opts)
	wantComplete(t, g, true, "restart after org-b's replace")
}

// A release alone does not complete a registry in which no owner loaded.
func TestComplete_ReleaseNeedsOneOwnerLoaded(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := perOwnerProvider()
	p.SetClock(clock.Now)
	ownerList(t, p, "org-a", "org-b")
	p.ReplaceDeferred("org-a")
	p.ReplaceDeferred("org-b")
	clock.Add(10 * time.Minute)
	if got := p.ReleaseOverdue(5 * time.Minute); len(got) != 2 {
		t.Fatalf("released %v, want both", got)
	}
	wantComplete(t, p, false, "every owner released, none loaded")
}

// After a restart that lost one owner's keys, only that owner is waited for,
// and the owners the router does not know: the owners restored whole from a
// complete registry are not replaced again first.
func TestComplete_OnlyOwnersThatLostKeysAreWaitedFor(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}
	p := newPerOwnerPersistent(t, dir, clock)
	owners := []string{"org-a", "org-b", "org-c", "org-d"}
	syncOwners(t, p, "rev_00000001", owners...)
	ownerList(t, p, owners...)
	wantComplete(t, p, true, "synced")
	// org-b is not replaced for 70 minutes: it is stale at the restart.
	clock.Add(50 * time.Minute)
	syncOwners(t, p, "rev_00000002", "org-a", "org-c", "org-d")
	clock.Add(20 * time.Minute)

	f, rep := reopen(t, p, dir, clock, true, opts)
	if rep.StaleOwners["org-b"] != 1 || rep.IntactOwners != 3 {
		t.Fatalf("report = %+v, want org-b stale and three owners intact", rep)
	}
	wantComplete(t, f, false, "org-b lost its key")
	ownerList(t, f, append(owners, "org-new")...)
	if pending := fmt.Sprint(f.OwnerReport().Pending); pending != "[org-b org-new]" {
		t.Fatalf("pending = %s, want only the owner that lost its key and the unknown one", pending)
	}
	syncOwners(t, f, "rev_00000003", "org-b")
	wantComplete(t, f, false, "org-new is still missing")
	syncOwners(t, f, "rev_00000001", "org-new")
	wantComplete(t, f, true, "the two owners concerned were replaced")
}

// A registry stored as complete is taken as complete at a restart only if
// its store was written recently: a router stamps it while it runs, so an old
// stamp means it was stopped meanwhile. Its keys are restored, but it is not
// complete, and no owner is taken as restored whole, until every owner is
// replaced again; a key revoked while it was stopped is then gone before the
// router is complete.
func TestComplete_OldStoreIsNotCompleteAtOnce(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	opts := auth.KeyStoreLoadOptions{MaxAge: 24 * time.Hour, CompleteMaxAge: 10 * time.Minute}
	build := func(t *testing.T) (*auth.DynamicKeyProvider, string, *fakeClock) {
		dir := t.TempDir()
		clock := &fakeClock{t: start}
		p := newPerOwnerPersistent(t, dir, clock)
		syncOwners(t, p, "rev_00000001", "org-a", "org-b")
		ownerList(t, p, "org-a", "org-b")
		wantComplete(t, p, true, "synced")
		return p, dir, clock
	}
	t.Run("restarted at once", func(t *testing.T) {
		p, dir, clock := build(t)
		clock.Add(9 * time.Minute)
		f, rep := reopen(t, p, dir, clock, true, opts)
		if rep.CompleteTooOld {
			t.Fatalf("report = %+v", rep)
		}
		wantComplete(t, f, true, "a store written 9 minutes ago")
	})
	t.Run("stamped while running, then restarted", func(t *testing.T) {
		p, dir, clock := build(t)
		clock.Add(3 * time.Hour) // running all along, stamping
		if err := p.StampKeyStore(); err != nil {
			t.Fatal(err)
		}
		clock.Add(time.Minute)
		f, _ := reopen(t, p, dir, clock, true, opts)
		wantComplete(t, f, true, "a router that ran until a minute ago")
	})
	t.Run("stopped for hours", func(t *testing.T) {
		p, dir, clock := build(t)
		clock.Add(23 * time.Hour) // scaled down, and back up on its old volume
		f, rep := reopen(t, p, dir, clock, true, opts)
		if !rep.CompleteTooOld || rep.IntactOwners != 0 || rep.Restored != 2 {
			t.Fatalf("report = %+v, want the keys restored but the registry too old to be complete", rep)
		}
		wantComplete(t, f, false, "a store written 23 hours ago")
		ownerList(t, f, "org-a", "org-b")
		if pending := fmt.Sprint(f.OwnerReport().Pending); pending != "[org-a org-b]" {
			t.Fatalf("pending = %s, want every owner", pending)
		}
		// key-sync replaces org-a without the key revoked meanwhile.
		if err := f.ReplaceOwner("rev_00000002", "org-a", nil); err != nil {
			t.Fatal(err)
		}
		wantComplete(t, f, false, "org-b not replaced yet")
		syncOwners(t, f, "rev_00000002", "org-b")
		wantComplete(t, f, true, "every owner replaced")
		if authenticates(f, "k-org-a") {
			t.Fatal("the key revoked while the router was stopped still authenticates when the router is complete")
		}
	})
	t.Run("no limit", func(t *testing.T) {
		p, dir, clock := build(t)
		clock.Add(23 * time.Hour)
		f, _ := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: 24 * time.Hour})
		wantComplete(t, f, true, "without CompleteMaxAge, as before")
	})
}
