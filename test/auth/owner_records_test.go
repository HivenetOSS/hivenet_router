// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/diskkv"
)

// The per-owner state is stored as one record per owner:
// "keyStore:v1:o<generation>:<owner>".
const ownerRecordPrefix = "keyStore:v1:o"

// ownerRecords returns the owner records of the (closed) store at dir,
// database key → value.
func ownerRecords(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	editStore(t, dir, func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte(ownerRecordPrefix)); it.ValidForPrefix([]byte(ownerRecordPrefix)); it.Next() {
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			out[string(it.Item().KeyCopy(nil))] = v
		}
		return nil
	})
	return out
}

// ownersOf returns the owners that have a record.
func ownersOf(records map[string][]byte) map[string]bool {
	out := make(map[string]bool)
	for k := range records {
		_, owner, _ := strings.Cut(strings.TrimPrefix(k, ownerRecordPrefix), ":")
		out[owner] = true
	}
	return out
}

func editStore(t *testing.T, dir string, edit func(*badger.Txn) error) {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	defer db.Close() //nolint:errcheck
	if err := db.Update(edit); err != nil {
		t.Fatal(err)
	}
}

// countingDisk counts what each atomic write carries.
type countingDisk struct {
	diskkv.Store
	ops, bytes int
}

func (d *countingDisk) Apply(ctx context.Context, ops []diskkv.Op, atomic bool) error {
	for _, op := range ops {
		d.ops++
		d.bytes += len(op.Key) + len(op.Value)
	}
	return d.Store.Apply(ctx, ops, atomic)
}

// A write for one owner writes that owner's record only: what reaches the
// disk is the same with 10 owners and with 2000.
func TestOwnerRecords_WriteDoesNotGrowWithOwners(t *testing.T) {
	type cost struct{ ops, bytes int }
	measure := func(owners int) map[string]cost {
		kv, err := diskkv.OpenLocal(diskkv.LocalOptions{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		disk := &countingDisk{Store: kv}
		ks, err := auth.OpenBadgerKeyStoreWithDisk(disk, []byte(testSecret))
		if err != nil {
			t.Fatal(err)
		}
		p := perOwnerProvider()
		// A fixed clock: the encoded timestamps have the same length in both runs.
		p.SetClock((&fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}).Now)
		p.SetKeyStore(ks)
		defer p.CloseKeyStore() //nolint:errcheck
		for i := range owners {
			o := fmt.Sprintf("org-%05d", i)
			if err := p.ReplaceOwner("rev_00000001", o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}); err != nil {
				t.Fatal(err)
			}
		}
		out := make(map[string]cost)
		run := func(name string, write func() error) {
			disk.ops, disk.bytes = 0, 0
			if err := write(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			out[name] = cost{disk.ops, disk.bytes}
		}
		const o = "org-00003"
		run("upsert", func() error { return p.Upsert("rev_00000002", persistEntry("n1", o)) })
		run("delete", func() error { return p.DeleteOwned("rev_00000003", o, "n1") })
		run("unchanged replace", func() error {
			return p.ReplaceOwner("rev_00000004", o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)})
		})
		run("replace", func() error {
			return p.ReplaceOwner("rev_00000005", o, []auth.DynamicKeyEntry{persistEntry("n2", o)})
		})
		return out
	}
	few, many := measure(10), measure(2000)
	for name, want := range map[string]int{
		"upsert": 3, "delete": 3, "unchanged replace": 2, "replace": 4, // changed keys + owner record + meta record
	} {
		if few[name].ops != want || many[name] != few[name] {
			t.Errorf("%s: 10 owners %+v, 2000 owners %+v, want %d records and the same bytes", name, few[name], many[name], want)
		}
	}
}

// A lost or altered owner record costs that owner's keys (key-sync pushes
// them again), never another owner's: without the owner's version a stale
// push could not be refused.
func TestOwnerRecords_DamagedRecordDropsThatOwnerOnly(t *testing.T) {
	for name, damage := range map[string]func(txn *badger.Txn, records map[string][]byte, key string) error{
		"missing": func(txn *badger.Txn, _ map[string][]byte, key string) error { return txn.Delete([]byte(key)) },
		"altered": func(txn *badger.Txn, records map[string][]byte, key string) error {
			v := records[key]
			v[len(v)-1] ^= 1
			return txn.Set([]byte(key), v)
		},
		"another owner's": func(txn *badger.Txn, records map[string][]byte, key string) error {
			return txn.Set([]byte(key), records[strings.Replace(key, "org-a", "org-b", 1)])
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p := newPerOwnerPersistent(t, dir, nil)
			for _, o := range []string{"org-a", "org-b"} {
				if err := p.ReplaceOwner("rev_00000005", o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.CloseKeyStore(); err != nil {
				t.Fatal(err)
			}
			records := ownerRecords(t, dir)
			var key string
			for k := range records {
				if strings.HasSuffix(k, ":org-a") {
					key = k
				}
			}
			if len(records) != 2 || key == "" {
				t.Fatalf("owner records = %v", ownersOf(records))
			}
			editStore(t, dir, func(txn *badger.Txn) error { return damage(txn, records, key) })

			f := newPerOwnerPersistent(t, dir, nil)
			rep, err := f.LoadKeyStore(auth.KeyStoreLoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if rep.Discarded != "" || rep.Skipped != 1 || authenticates(f, "k-org-a") || !authenticates(f, "k-org-b") {
				t.Fatalf("report = %+v, want only org-a's key dropped", rep)
			}
			if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-b": "rev_00000005"}) {
				t.Fatalf("owner versions = %v", got)
			}
			// The next push repairs it.
			if err := f.ReplaceOwner("rev_00000005", "org-a", []auth.DynamicKeyEntry{persistEntry("k-org-a", "org-a")}); err != nil {
				t.Fatal(err)
			}
			g, rep := reopen(t, f, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
			if rep.Skipped != 0 || !authenticates(g, "k-org-a") || !authenticates(g, "k-org-b") {
				t.Fatalf("report after the repair = %+v", rep)
			}
		})
	}
}

// Removing owners deletes their records, for an owner without keys too, and
// also when the change does not fit one transaction.
func TestOwnerRecords_ReconcileRemovesRecords(t *testing.T) {
	for _, tooLarge := range []bool{false, true} {
		t.Run(fmt.Sprintf("tooLarge=%v", tooLarge), func(t *testing.T) {
			dir := t.TempDir()
			p, rs := newRecording(t, dir)
			for _, o := range []string{"org-a", "org-b", "org-c"} {
				if err := p.ReplaceOwner("rev_00000001", o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.ReplaceOwner("rev_00000002", "org-c", nil); err != nil {
				t.Fatal(err)
			}
			rs.mu.Lock()
			rs.applyLarge = tooLarge
			rs.mu.Unlock()
			// Without keys only org-c's record changes, then org-b goes with its key.
			for _, live := range [][]string{{"org-a", "org-b"}, {"org-a"}} {
				if _, err := p.ReconcileOwners(live, false); err != nil {
					t.Fatal(err)
				}
			}
			f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
			if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000001"}) || !authenticates(f, "k-org-a") {
				t.Fatalf("owner versions = %v", got)
			}
			if err := f.CloseKeyStore(); err != nil {
				t.Fatal(err)
			}
			if got := ownersOf(ownerRecords(t, dir)); len(got) != 1 || !got["org-a"] {
				t.Fatalf("owner records left = %v", got)
			}
		})
	}
}

// Owner records of another generation (an interrupted rewrite) are not
// read, and are removed at the next start.
func TestOwnerRecords_OtherGenerationIgnored(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	if err := p.ReplaceOwner("rev_00000001", "org-old", []auth.DynamicKeyEntry{persistEntry("o1", "org-old")}); err != nil {
		t.Fatal(err)
	}
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	old := ownerRecords(t, dir)

	// The mode switch starts a new generation without owner records.
	s := newPersistent(t, dir, nil)
	if rep, err := s.LoadKeyStore(auth.KeyStoreLoadOptions{}); err != nil || rep.Discarded == "" {
		t.Fatalf("report %+v, %v", rep, err)
	}
	if err := s.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	if left := ownerRecords(t, dir); len(left) != 0 {
		t.Fatalf("owner records left by the reset = %v", ownersOf(left))
	}
	editStore(t, dir, func(txn *badger.Txn) error {
		for k, v := range old {
			if err := txn.Set([]byte(k), v); err != nil {
				return err
			}
		}
		return nil
	})
	f := newPerOwnerPersistent(t, dir, nil)
	if _, err := f.LoadKeyStore(auth.KeyStoreLoadOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := f.OwnerVersions(); len(got) != 0 {
		t.Fatalf("owner versions = %v, want none from another generation", got)
	}
	if err := f.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	if left := ownerRecords(t, dir); len(left) != 0 {
		t.Fatalf("owner records left = %v", ownersOf(left))
	}
}
