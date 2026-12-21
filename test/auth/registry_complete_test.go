// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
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
		if _, pending := p.OwnerStatuses(); fmt.Sprint(pending) != "[org-b org-c]" {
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
		if _, pending := f.OwnerStatuses(); fmt.Sprint(pending) != "[org-a org-b]" {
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

// OwnerStatuses lists every owner with its version, key count and whether it
// was replaced since startup.
func TestOwnerStatuses(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	syncOwners(t, p, "rev_00000003", "org-b", "org-a")
	if err := p.DeleteOwned("rev_00000004", "org-b", "k-org-b"); err != nil {
		t.Fatal(err)
	}
	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{})
	syncOwners(t, f, "rev_00000005", "org-a")
	owners, pending := f.OwnerStatuses()
	want := []auth.OwnerStatus{
		{Owner: "org-a", Version: "rev_00000005", Count: 1, Confirmed: true},
		{Owner: "org-b", Version: "rev_00000004", Count: 0, Confirmed: false},
	}
	if fmt.Sprint(owners) != fmt.Sprint(want) || len(pending) != 0 {
		t.Fatalf("owners = %+v pending %v, want %+v", owners, pending, want)
	}
}
