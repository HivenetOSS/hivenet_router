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

// failCleanupStore fails DeleteRecords (the best-effort cleanup at load) while fail is set.
type failCleanupStore struct {
	*auth.BadgerKeyStore
	fail bool
}

func (s *failCleanupStore) DeleteRecords(ids []string) error {
	if s.fail {
		return errors.New("injected: volume stalled during cleanup")
	}
	return s.BadgerKeyStore.DeleteRecords(ids)
}

func openFailCleanup(t *testing.T, dir string, clock *fakeClock, failCleanup bool, opts auth.KeyStoreLoadOptions) (*auth.DynamicKeyProvider, auth.KeyStoreLoadReport, []error) {
	t.Helper()
	p := auth.NewDynamicKeyProvider()
	p.SetClock(clock.Now)
	p.SetPerOwnerVersions(true)
	var perr []error
	p.SetOnPersistError(func(err error) { perr = append(perr, err) })
	p.SetKeyStore(&failCleanupStore{BadgerKeyStore: openStore(t, dir, testSecret), fail: failCleanup})
	rep, err := p.LoadKeyStore(opts)
	if err != nil {
		t.Fatalf("LoadKeyStore: %v", err)
	}
	return p, rep, perr
}

// An owner over the max age is dropped at a restart and the cleanup of its
// records fails; key-sync then replaces it with a smaller set. At the next
// restart the key revoked meanwhile must not come back.
func TestKeyStore_FailedCleanupDoesNotBringBackRevokedKey(t *testing.T) {
	for _, failCleanup := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanupFails=%v", failCleanup), func(t *testing.T) {
			dir := t.TempDir()
			clock := &fakeClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
			opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}

			p0, _, _ := openFailCleanup(t, dir, clock, false, opts)
			must(t, p0.ReplaceOwner("rev_00000001", "org-x", []auth.DynamicKeyEntry{persistEntry("x1", "org-x"), persistEntry("x2", "org-x")}))
			clock.Add(2 * time.Hour) // org-x is not replaced for 2 h (key-sync was behind for it)
			must(t, p0.ReplaceOwner("rev_00000001", "org-y", []auth.DynamicKeyEntry{persistEntry("y1", "org-y")}))
			clock.Add(time.Minute)
			must(t, p0.CloseKeyStore())

			// Restart 1: org-x is over the max age, its keys are dropped; the cleanup may fail.
			p1, rep1, perr := openFailCleanup(t, dir, clock, failCleanup, opts)
			t.Logf("restart 1: restored=%d staleOwners=%v persistErrors=%v dirty=%v", rep1.Restored, rep1.StaleOwners, perr, p1.KeyStoreStatus().Dirty)
			if authenticates(p1, "x1") || authenticates(p1, "x2") || !authenticates(p1, "y1") {
				t.Fatal("restart 1: expected org-x dropped and org-y restored")
			}
			// key-sync replaces org-x: x1 was revoked upstream meanwhile, only x2 is left.
			must(t, p1.ReplaceOwner("rev_00000002", "org-x", []auth.DynamicKeyEntry{persistEntry("x2", "org-x")}))
			if authenticates(p1, "x1") {
				t.Fatal("x1 must not authenticate after the replace")
			}
			clock.Add(time.Minute)
			must(t, p1.CloseKeyStore())

			// Restart 2.
			p2, rep2, _ := openFailCleanup(t, dir, clock, false, opts)
			t.Logf("restart 2: restored=%d staleOwners=%v x1=%v x2=%v y1=%v", rep2.Restored, rep2.StaleOwners, authenticates(p2, "x1"), authenticates(p2, "x2"), authenticates(p2, "y1"))
			if authenticates(p2, "x1") {
				t.Errorf("revoked key x1 authenticates again after restart 2 (cleanupFails=%v)", failCleanup)
			}
			must(t, p2.CloseKeyStore())
		})
	}
}

// The same with an owner whose owner record was lost.
func TestKeyStore_FailedCleanupAfterLostOwnerRecord(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	opts := auth.KeyStoreLoadOptions{MaxAge: time.Hour}
	p0, _, _ := openFailCleanup(t, dir, clock, false, opts)
	must(t, p0.ReplaceOwner("rev_00000005", "org-x", []auth.DynamicKeyEntry{persistEntry("x1", "org-x"), persistEntry("x2", "org-x")}))
	must(t, p0.ReplaceOwner("rev_00000001", "org-y", []auth.DynamicKeyEntry{persistEntry("y1", "org-y")}))
	must(t, p0.CloseKeyStore())
	// Damage org-x's owner record.
	editStore(t, dir, func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte(ownerRecordPrefix)); it.ValidForPrefix([]byte(ownerRecordPrefix)); it.Next() {
			k := it.Item().KeyCopy(nil)
			if strings.HasSuffix(string(k), ":org-x") {
				return txn.Delete(k)
			}
		}
		return errors.New("owner record not found")
	})
	p1, rep1, perr := openFailCleanup(t, dir, clock, true, opts)
	t.Logf("restart 1: restored=%d skipped=%v persistErrors=%v versions=%v", rep1.Restored, rep1.SkippedReasons, perr, p1.OwnerVersions())
	// The owner lost its version: a stale upsert (older than rev 5) is accepted.
	err := p1.Upsert("rev_00000003", persistEntry("x9", "org-x"))
	t.Logf("stale upsert rev 3 for org-x after its owner record was lost: err=%v, x9 authenticates=%v", err, authenticates(p1, "x9"))
	must(t, p1.ReplaceOwner("rev_00000006", "org-x", []auth.DynamicKeyEntry{persistEntry("x2", "org-x")}))
	must(t, p1.CloseKeyStore())
	p2, _, _ := openFailCleanup(t, dir, clock, false, opts)
	t.Logf("restart 2: x1=%v x2=%v", authenticates(p2, "x1"), authenticates(p2, "x2"))
	if authenticates(p2, "x1") {
		t.Errorf("revoked key x1 authenticates again after restart 2 (owner record damaged + cleanup failure)")
	}
	must(t, p2.CloseKeyStore())
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
