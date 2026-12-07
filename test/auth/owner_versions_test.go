// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Tests per-owner versions of the dynamic key registry (SetPerOwnerVersions,
// turned on by --multi-tenant): every tenant's keys come from its own
// revision sequence, so a write is checked against its owner's version only,
// a replace swaps one owner's keys, and no write can take or drop a key of
// another owner. Without per-owner versions the registry behaves as before.
package auth_test

import (
	"errors"
	"testing"

	"hivenet_router/internal/auth"
)

func perOwnerProvider() *auth.DynamicKeyProvider {
	p := auth.NewDynamicKeyProvider()
	p.SetPerOwnerVersions(true)
	return p
}

// The bug this fixes: with one registry version, org-b's revision 5 is stale
// against org-a's revision 100, and a full replace of org-b drops org-a.
func TestOwnerVersions_OwnersDoNotShareAVersion(t *testing.T) {
	p := perOwnerProvider()
	if err := p.Upsert("rev_00000100", persistEntry("a1", "org-a")); err != nil {
		t.Fatalf("upsert org-a: %v", err)
	}
	if err := p.Upsert("rev_00000005", persistEntry("b1", "org-b")); err != nil {
		t.Fatalf("org-b's lower revision must not be stale against org-a's: %v", err)
	}
	if err := p.Upsert("rev_00000004", persistEntry("b2", "org-b")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("a revision below org-b's own must be stale, got %v", err)
	}
	if v, n := p.VersionOf("org-a"); v != "rev_00000100" || n != 1 {
		t.Fatalf("VersionOf(org-a) = %q, %d", v, n)
	}
	if v, n := p.VersionOf("org-b"); v != "rev_00000005" || n != 1 {
		t.Fatalf("VersionOf(org-b) = %q, %d", v, n)
	}
}

func TestOwnerVersions_ReplaceOwnerLeavesOtherOwners(t *testing.T) {
	p := perOwnerProvider()
	if err := p.ReplaceOwner("rev_00000100", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a"), persistEntry("a2", "org-a")}); err != nil {
		t.Fatalf("replace org-a: %v", err)
	}
	if err := p.ReplaceOwner("rev_00000005", "org-b", []auth.DynamicKeyEntry{persistEntry("b1", "org-b")}); err != nil {
		t.Fatalf("replace org-b: %v", err)
	}
	if !authenticates(p, "a1") || !authenticates(p, "a2") || !authenticates(p, "b1") {
		t.Fatal("replacing org-b must keep org-a's keys")
	}

	// org-a's next snapshot drops a2 and adds a3; org-b is untouched.
	if err := p.ReplaceOwner("rev_00000101", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a"), persistEntry("a3", "org-a")}); err != nil {
		t.Fatalf("replace org-a again: %v", err)
	}
	if !authenticates(p, "a1") || authenticates(p, "a2") || !authenticates(p, "a3") || !authenticates(p, "b1") {
		t.Fatal("an owner's replace must swap that owner's keys only")
	}

	// An empty set removes all of an owner's keys.
	if err := p.ReplaceOwner("rev_00000006", "org-b", nil); err != nil {
		t.Fatalf("empty replace: %v", err)
	}
	if authenticates(p, "b1") || !authenticates(p, "a1") {
		t.Fatal("an empty replace must drop that owner's keys only")
	}
	if _, n := p.Version(); n != 2 {
		t.Fatalf("registry count = %d, want 2", n)
	}

	if err := p.ReplaceOwner("rev_00000005", "org-b", nil); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("a replace below the owner's version must be stale, got %v", err)
	}
}

func TestOwnerVersions_NoWriteTakesAnotherOwnersKey(t *testing.T) {
	p := perOwnerProvider()
	if err := p.Upsert("rev_00000001", persistEntry("a1", "org-a")); err != nil {
		t.Fatal(err)
	}

	// Upsert: the same ID under another owner.
	if err := p.Upsert("rev_00000009", persistEntry("a1", "org-b")); !errors.Is(err, auth.ErrOwnerMismatch) {
		t.Fatalf("upsert moving a key to another owner: want ErrOwnerMismatch, got %v", err)
	}
	// Replace: the ID, then only the hash, of another owner's key.
	if err := p.ReplaceOwner("rev_00000009", "org-b", []auth.DynamicKeyEntry{persistEntry("a1", "org-b")}); !errors.Is(err, auth.ErrOwnerMismatch) {
		t.Fatalf("replace taking another owner's id: want ErrOwnerMismatch, got %v", err)
	}
	sameHash := persistEntry("b9", "org-b")
	sameHash.KeyHash = persistEntry("a1", "org-a").KeyHash
	if err := p.ReplaceOwner("rev_00000009", "org-b", []auth.DynamicKeyEntry{sameHash}); !errors.Is(err, auth.ErrOwnerMismatch) {
		t.Fatalf("replace taking another owner's key_hash: want ErrOwnerMismatch, got %v", err)
	}
	// Replace: an entry of another owner in the body.
	if err := p.ReplaceOwner("rev_00000009", "org-b", []auth.DynamicKeyEntry{persistEntry("x1", "org-c")}); err == nil || errors.Is(err, auth.ErrOwnerMismatch) {
		t.Fatalf("replace carrying an entry of another owner: want a malformed-push error, got %v", err)
	}
	// Delete under the wrong owner.
	if err := p.DeleteOwned("rev_00000009", "org-b", "a1"); !errors.Is(err, auth.ErrOwnerMismatch) {
		t.Fatalf("delete under the wrong owner: want ErrOwnerMismatch, got %v", err)
	}
	if !authenticates(p, "a1") {
		t.Fatal("refused writes must leave org-a's key in force")
	}
	if v, _ := p.VersionOf("org-b"); v != "" {
		t.Fatalf("refused writes must not advance org-b's version, got %q", v)
	}

	// Moving a key: delete under its owner, then create under the new one.
	if err := p.DeleteOwned("rev_00000002", "org-a", "a1"); err != nil {
		t.Fatalf("delete under its owner: %v", err)
	}
	if err := p.Upsert("rev_00000001", persistEntry("a1", "org-b")); err != nil {
		t.Fatalf("recreate under the new owner: %v", err)
	}
}

func TestOwnerVersions_WholeRegistryWritesNeedAnOwner(t *testing.T) {
	p := perOwnerProvider()
	if err := p.Upsert("rev_00000001", persistEntry("a1", "org-a")); err != nil {
		t.Fatal(err)
	}
	if err := p.ReplaceAll("rev_00000099", nil); !errors.Is(err, auth.ErrOwnerRequired) {
		t.Fatalf("ReplaceAll: want ErrOwnerRequired, got %v", err)
	}
	if err := p.Delete("rev_00000099", "a1"); !errors.Is(err, auth.ErrOwnerRequired) {
		t.Fatalf("Delete without owner: want ErrOwnerRequired, got %v", err)
	}
	if !authenticates(p, "a1") {
		t.Fatal("refused whole-registry writes must change nothing")
	}
}

// A delete of a key that is already gone still records the owner's version,
// so a stale upsert delivered late cannot bring the key back.
func TestOwnerVersions_DeleteOfMissingKeyRecordsVersion(t *testing.T) {
	p := perOwnerProvider()
	if err := p.DeleteOwned("rev_00000007", "org-a", "a1"); err != nil {
		t.Fatalf("delete of a missing key: %v", err)
	}
	if err := p.Upsert("rev_00000006", persistEntry("a1", "org-a")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("a late upsert below the delete must be stale, got %v", err)
	}
}

func TestOwnerVersions_OffKeepsTheRegistryVersion(t *testing.T) {
	p := auth.NewDynamicKeyProvider() // single-tenant: one registry version, as before
	if err := p.Upsert("rev_00000100", persistEntry("a1", "org-a")); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("rev_00000005", persistEntry("b1", "org-b")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("without per-owner versions the registry version applies to every owner, got %v", err)
	}
	if err := p.ReplaceOwner("rev_00000101", "org-a", nil); err == nil {
		t.Fatal("ReplaceOwner must be refused without per-owner versions")
	}
	if err := p.ReplaceAll("rev_00000101", []auth.DynamicKeyEntry{persistEntry("b1", "org-b")}); err != nil {
		t.Fatalf("ReplaceAll without per-owner versions: %v", err)
	}
	if authenticates(p, "a1") || !authenticates(p, "b1") {
		t.Fatal("the full replace replaces the whole registry, as before")
	}
}

// Per-owner versions survive a restart with the badger key store, so a push
// below an owner's last version stays stale after the router comes back.
func TestOwnerVersions_PersistAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	p := perOwnerProvider()
	p.SetKeyStore(openStore(t, dir, testSecret))
	if err := p.ReplaceOwner("rev_00000100", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("rev_00000005", persistEntry("b1", "org-b")); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteOwned("rev_00000006", "org-b", "b1"); err != nil {
		t.Fatal(err)
	}
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}

	fresh := perOwnerProvider()
	fresh.SetKeyStore(openStore(t, dir, testSecret))
	t.Cleanup(func() { fresh.CloseKeyStore() }) //nolint:errcheck
	if _, err := fresh.LoadKeyStore(auth.KeyStoreLoadOptions{}); err != nil {
		t.Fatalf("LoadKeyStore: %v", err)
	}
	if !authenticates(fresh, "a1") || authenticates(fresh, "b1") {
		t.Fatal("restart must restore a1 and keep b1 deleted")
	}
	want := map[string]string{"org-a": "rev_00000100", "org-b": "rev_00000006"}
	got := fresh.OwnerVersions()
	if len(got) != len(want) || got["org-a"] != want["org-a"] || got["org-b"] != want["org-b"] {
		t.Fatalf("restored owner versions = %v, want %v", got, want)
	}
	if err := fresh.Upsert("rev_00000005", persistEntry("b1", "org-b")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("a push below org-b's persisted version must be stale after restart, got %v", err)
	}
	if err := fresh.Upsert("rev_00000007", persistEntry("b2", "org-b")); err != nil {
		t.Fatalf("org-b's next revision after restart: %v", err)
	}
}
