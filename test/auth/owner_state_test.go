// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Tests the per-owner state of the dynamic key registry beyond versions:
// per-owner confirmation (restore with a max age, the confirmed state), the
// owner reconcile, restores across a switch between single-tenant and
// multi-tenant mode, the owner-scoped store writes, and the edge cases of
// the per-owner checks (a key_hash of another owner, a stored credential of
// another owner, an equal-version upsert after a delete).
package auth_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/auth"

	"github.com/dgraph-io/badger/v4"
)

// newPerOwnerPersistent returns a per-owner provider wired to a badger store
// at dir.
func newPerOwnerPersistent(t *testing.T, dir string, clock *fakeClock) *auth.DynamicKeyProvider {
	t.Helper()
	p := newPersistent(t, dir, clock)
	p.SetPerOwnerVersions(true)
	return p
}

// reopen closes p's store and loads a fresh provider (per-owner or not)
// from dir.
func reopen(t *testing.T, p *auth.DynamicKeyProvider, dir string, clock *fakeClock, perOwner bool, opts auth.KeyStoreLoadOptions) (*auth.DynamicKeyProvider, auth.KeyStoreLoadReport) {
	t.Helper()
	if err := p.CloseKeyStore(); err != nil {
		t.Fatalf("CloseKeyStore: %v", err)
	}
	fresh := newPersistent(t, dir, clock)
	fresh.SetPerOwnerVersions(perOwner)
	t.Cleanup(func() { fresh.CloseKeyStore() }) //nolint:errcheck
	rep, err := fresh.LoadKeyStore(opts)
	if err != nil {
		t.Fatalf("LoadKeyStore: %v", err)
	}
	return fresh, rep
}

// rawMeta reads the meta record of the (closed) store at dir as a JSON object.
func rawMeta(t *testing.T, dir string) map[string]json.RawMessage {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	defer db.Close() //nolint:errcheck
	var out map[string]json.RawMessage
	if err := db.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte("keyStore:v1:meta"))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		return json.Unmarshal(val[32:], &out) // strip the HMAC-SHA256
	}); err != nil {
		t.Fatalf("read meta: %v", err)
	}
	return out
}

// rewriteMeta edits the meta record of the (closed) store at dir and seals
// it again with the key-store MAC.
func rewriteMeta(t *testing.T, dir string, edit func(map[string]json.RawMessage)) {
	t.Helper()
	m := rawMeta(t, dir)
	edit(m)
	payload, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	macKey, err := auth.DeriveKeyStoreMACKey([]byte(testSecret))
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("keyStore:v1:meta")
	mac := hmac.New(sha256.New, macKey)
	mac.Write(key)
	mac.Write([]byte{0})
	mac.Write(payload)
	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	defer db.Close() //nolint:errcheck
	if err := db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, append(mac.Sum(nil), payload...))
	}); err != nil {
		t.Fatalf("write meta: %v", err)
	}
}

func sameMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// ── per-owner confirmation ──────────────────────────────────────────────────

// An owner key-sync stopped replacing (deleted upstream, a lost delete) must
// not stay young because other owners are: with a max age its keys are
// dropped at restore, the other owners' kept.
func TestOwnerState_OrphanOwnerDroppedOnRestore(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPerOwnerPersistent(t, dir, clock)
	if err := p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := p.ReplaceOwner("rev_00000001", "org-b", []auth.DynamicKeyEntry{persistEntry("b1", "org-b")}); err != nil {
		t.Fatal(err)
	}
	// org-b disappears upstream; only org-a keeps being replaced, for a day.
	for i := 0; i < 24; i++ {
		clock.Add(time.Hour)
		if err := p.ReplaceOwner(fmt.Sprintf("rev_%08d", 2+i), "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
			t.Fatal(err)
		}
	}

	fresh, rep := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if rep.Discarded != "" {
		t.Fatalf("snapshot discarded: %s", rep.Discarded)
	}
	if !authenticates(fresh, "a1") || authenticates(fresh, "b1") {
		t.Fatal("org-a's key must be restored, org-b's (not replaced for a day) dropped")
	}
	if rep.StaleOwners["org-b"] != 1 || len(rep.StaleOwners) != 1 {
		t.Fatalf("StaleOwners = %v, want org-b: 1", rep.StaleOwners)
	}
	if rep.Restored != 1 || rep.Owners != 2 || !rep.PerOwner {
		t.Fatalf("report = %+v", rep)
	}
	// org-b's version stays, so a stale push cannot bring b1 back either.
	if err := fresh.Upsert("rev_00000000", persistEntry("b1", "org-b")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("a push below org-b's version after the drop: want stale, got %v", err)
	}

	// The dropped records are gone from the store too.
	again, _ := reopen(t, fresh, dir, clock, true, auth.KeyStoreLoadOptions{})
	if authenticates(again, "b1") {
		t.Fatal("dropped records must be deleted from the store")
	}
}

// An owner whose keys only ever came from upserts was never confirmed by a
// replace: with a max age its keys are not restored.
func TestOwnerState_NeverReplacedOwnerDropped(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPerOwnerPersistent(t, dir, clock)
	if err := p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("rev_00000001", persistEntry("c1", "org-c")); err != nil {
		t.Fatal(err)
	}
	fresh, rep := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if !authenticates(fresh, "a1") || authenticates(fresh, "c1") {
		t.Fatal("the replaced owner's key must be restored, the never-replaced owner's dropped")
	}
	if rep.StaleOwners["org-c"] != 1 {
		t.Fatalf("StaleOwners = %v", rep.StaleOwners)
	}

	// Without a max age nothing is dropped.
	dir2 := t.TempDir()
	q := newPerOwnerPersistent(t, dir2, clock)
	if err := q.Upsert("rev_00000001", persistEntry("c1", "org-c")); err != nil {
		t.Fatal(err)
	}
	fresh2, rep2 := reopen(t, q, dir2, clock, true, auth.KeyStoreLoadOptions{})
	if !authenticates(fresh2, "c1") || rep2.StaleOwners != nil {
		t.Fatalf("max age 0 must restore every key (report %+v)", rep2)
	}
}

// confirmed is per owner on the version endpoint; the registry is confirmed
// once every owner restored with keys has been replaced (or removed).
func TestOwnerState_ConfirmedPerOwner(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPerOwnerPersistent(t, dir, clock)
	for _, o := range []string{"org-a", "org-b", "org-c"} {
		if err := p.ReplaceOwner("rev_00000001", o, []auth.DynamicKeyEntry{persistEntry(o+"-k", o)}); err != nil {
			t.Fatal(err)
		}
	}
	if st := p.KeyStoreStatus(); !st.Confirmed || st.UnconfirmedOwners != 0 {
		t.Fatalf("before restart: %+v", st)
	}

	f, _ := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if st := f.KeyStoreStatus(); st.Confirmed || st.UnconfirmedOwners != 3 || !st.Restored {
		t.Fatalf("after restore: %+v, want unconfirmed with 3 owners waiting", st)
	}
	if err := f.ReplaceOwner("rev_00000002", "org-a", []auth.DynamicKeyEntry{persistEntry("org-a-k", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if !f.OwnerConfirmed("org-a") || f.OwnerConfirmed("org-b") {
		t.Fatal("only org-a has been replaced since startup")
	}
	if st := f.KeyStoreStatus(); st.Confirmed || st.UnconfirmedOwners != 2 {
		t.Fatalf("one owner replaced: %+v, want unconfirmed (2 waiting)", st)
	}
	// org-b's keys are deleted: nothing of it is left to confirm.
	if err := f.DeleteOwned("rev_00000002", "org-b", "org-b-k"); err != nil {
		t.Fatal(err)
	}
	if st := f.KeyStoreStatus(); st.Confirmed || st.UnconfirmedOwners != 1 {
		t.Fatalf("org-b emptied: %+v, want 1 waiting", st)
	}
	// org-c is gone upstream: the reconcile removes it, the registry is confirmed.
	removed, err := f.ReconcileOwners([]string{"org-a", "org-b"}, false)
	if err != nil {
		t.Fatal(err)
	}
	if removed["org-c"] != 1 {
		t.Fatalf("removed = %v", removed)
	}
	if st := f.KeyStoreStatus(); !st.Confirmed || st.UnconfirmedOwners != 0 {
		t.Fatalf("after reconcile: %+v, want confirmed", st)
	}
}

// ── owner reconcile ─────────────────────────────────────────────────────────

func TestOwnerState_ReconcileOwners(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	for _, o := range []string{"org-a", "org-b", "org-c"} {
		if err := p.ReplaceOwner("rev_00000005", o, []auth.DynamicKeyEntry{persistEntry(o+"-1", o), persistEntry(o+"-2", o)}); err != nil {
			t.Fatal(err)
		}
	}
	// org-d has a version (all its keys deleted) and no key.
	if err := p.DeleteOwned("rev_00000003", "org-d", "gone"); err != nil {
		t.Fatal(err)
	}

	if _, err := p.ReconcileOwners(nil, false); !errors.Is(err, auth.ErrEmptyOwnerList) {
		t.Fatalf("empty list: want ErrEmptyOwnerList, got %v", err)
	}
	if _, err := p.ReconcileOwners([]string{"org-a", "bad\nowner"}, false); err == nil {
		t.Fatal("an invalid owner must be refused")
	}
	if _, err := p.ReconcileOwners([]string{"org-a", ""}, false); err == nil {
		t.Fatal("an empty owner must be refused")
	}
	if !authenticates(p, "org-c-1") {
		t.Fatal("refused reconciles must change nothing")
	}

	removed, err := p.ReconcileOwners([]string{"org-a", "org-b", "org-z"}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) != 2 || removed["org-c"] != 2 || removed["org-d"] != 0 {
		t.Fatalf("removed = %v, want org-c: 2, org-d: 0", removed)
	}
	if authenticates(p, "org-c-1") || authenticates(p, "org-c-2") || !authenticates(p, "org-a-1") || !authenticates(p, "org-b-2") {
		t.Fatal("only org-c's keys must be removed")
	}
	if got := p.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000005", "org-b": "rev_00000005"}) {
		t.Fatalf("owner versions = %v: removed owners must be pruned", got)
	}
	if ids := p.TenantIDs(); len(ids) != 2 {
		t.Fatalf("tenants = %v", ids)
	}
	// A removed owner coming back starts again from version "".
	if v, n := p.VersionOf("org-c"); v != "" || n != 0 {
		t.Fatalf("VersionOf(org-c) = %q, %d", v, n)
	}

	// Persisted: a restart keeps the removal and the pruned versions.
	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{})
	if authenticates(f, "org-c-1") || !authenticates(f, "org-a-1") {
		t.Fatal("the reconcile must survive a restart")
	}
	if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000005", "org-b": "rev_00000005"}) {
		t.Fatalf("restored owner versions = %v", got)
	}

	// An explicit empty list removes everyone.
	removed, err = f.ReconcileOwners(nil, true)
	if err != nil || len(removed) != 2 {
		t.Fatalf("allow_empty: removed %v, err %v", removed, err)
	}
	if _, n := f.Version(); n != 0 {
		t.Fatalf("registry count = %d after removing every owner", n)
	}

	// Single-tenant: refused.
	if _, err := auth.NewDynamicKeyProvider().ReconcileOwners([]string{"org-a"}, false); err == nil {
		t.Fatal("ReconcileOwners must be refused without per-owner versions")
	}
}

// ── switching modes on the same store ───────────────────────────────────────

// Switching single-tenant → multi-tenant on the same store discards the
// snapshot (a warm-start cache) instead of converting it: no owner is held
// to another owner's revision, and every owner starts at "".
func TestOwnerState_SingleToMultiTenantDiscardsSnapshot(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPersistent(t, dir, clock)
	if err := p.ReplaceAll("rev_00000100", []auth.DynamicKeyEntry{persistEntry("a1", "org-a"), persistEntry("x1", "org-x")}); err != nil {
		t.Fatal(err)
	}
	if err := p.Delete("rev_00000101", "a1"); err != nil {
		t.Fatal(err)
	}

	m, rep := reopen(t, p, dir, clock, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if !strings.Contains(rep.Discarded, "single-tenant") || rep.Restored != 0 {
		t.Fatalf("report = %+v, want the snapshot discarded for its mode", rep)
	}
	if _, n := m.Version(); n != 0 || authenticates(m, "x1") || len(m.OwnerVersions()) != 0 {
		t.Fatal("a discarded snapshot leaves the registry empty")
	}
	if st := m.KeyStoreStatus(); st.Restored {
		t.Fatalf("status = %+v: nothing was restored", st)
	}
	if err := m.Upsert("rev_00000050", persistEntry("n1", "org-new")); err != nil {
		t.Fatalf("a new owner's push at any revision is accepted (no floor): %v", err)
	}
	if err := m.Upsert("rev_00000050", persistEntry("a1", "org-a")); err != nil {
		t.Fatalf("org-a starts at \"\": %v", err)
	}

	// The store was reset: the next multi-tenant restart restores what was
	// written since, with no mismatch.
	if err := m.ReplaceOwner("rev_00000051", "org-new", []auth.DynamicKeyEntry{persistEntry("n1", "org-new")}); err != nil {
		t.Fatal(err)
	}
	m2, rep2 := reopen(t, m, dir, clock, true, auth.KeyStoreLoadOptions{})
	if rep2.Discarded != "" || !authenticates(m2, "n1") || !authenticates(m2, "a1") {
		t.Fatalf("second restart report = %+v", rep2)
	}
}

// Switching multi-tenant → single-tenant discards the per-owner snapshot,
// and a single-tenant router writes the same meta record as before
// per-owner versions existed.
func TestOwnerState_MultiToSingleTenantDiscardsSnapshot(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	if err := p.ReplaceOwner("rev_00000100", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	meta := rawMeta(t, dir)
	for _, k := range []string{"per_owner", "owner_versions", "owner_confirmed_at"} {
		if _, ok := meta[k]; !ok {
			t.Fatalf("a per-owner meta record must carry %q: %v", k, meta)
		}
	}

	s := newPersistent(t, dir, nil)
	t.Cleanup(func() { s.CloseKeyStore() }) //nolint:errcheck
	rep, err := s.LoadKeyStore(auth.KeyStoreLoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rep.Discarded, "multi-tenant") || rep.PerOwner {
		t.Fatalf("single-tenant report = %+v, want the snapshot discarded for its mode", rep)
	}
	if authenticates(s, "a1") || len(s.OwnerVersions()) != 0 {
		t.Fatal("a discarded snapshot leaves the registry empty, with no owner versions")
	}
	if err := s.ReplaceAll("rev_00000001", []auth.DynamicKeyEntry{persistEntry("x1", "org-x")}); err != nil {
		t.Fatalf("the registry starts at \"\": %v", err)
	}
	if err := s.Upsert("rev_00000002", persistEntry("x2", "org-x")); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	meta = rawMeta(t, dir)
	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if fmt.Sprint(keys) != "[confirmed_at gen saved_at schema version]" {
		t.Fatalf("single-tenant meta record fields = %v, want the pre-per-owner shape", keys)
	}
}

// A snapshot written by an earlier build of per-owner versions (owner
// versions in the meta record, no per_owner flag) counts as per-owner: it is
// kept on a multi-tenant router, its owners measured from the snapshot's
// last replace.
func TestOwnerState_EarlierPerOwnerSnapshotKept(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	p := newPerOwnerPersistent(t, dir, clock)
	if err := p.ReplaceOwner("rev_00000100", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := p.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	// Rewrite the meta record as the earlier build wrote it.
	rewriteMeta(t, dir, func(m map[string]json.RawMessage) {
		delete(m, "per_owner")
		delete(m, "owner_confirmed_at")
	})

	f := newPerOwnerPersistent(t, dir, clock)
	t.Cleanup(func() { f.CloseKeyStore() }) //nolint:errcheck
	rep, err := f.LoadKeyStore(auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Discarded != "" || rep.StaleOwners != nil || !authenticates(f, "a1") {
		t.Fatalf("report = %+v, want the earlier per-owner snapshot kept", rep)
	}
	if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000100"}) {
		t.Fatalf("owner versions = %v", got)
	}
	if err := f.Upsert("rev_00000099", persistEntry("a1", "org-a")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("org-a's restored version must hold, got %v", err)
	}

	// On a single-tenant router the same snapshot is discarded.
	dir2 := t.TempDir()
	q := newPerOwnerPersistent(t, dir2, clock)
	if err := q.ReplaceOwner("rev_00000100", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := q.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}
	rewriteMeta(t, dir2, func(m map[string]json.RawMessage) { delete(m, "per_owner") })
	s := newPersistent(t, dir2, clock)
	t.Cleanup(func() { s.CloseKeyStore() }) //nolint:errcheck
	if rep, err := s.LoadKeyStore(auth.KeyStoreLoadOptions{}); err != nil || rep.Discarded == "" {
		t.Fatalf("single-tenant restore of an earlier per-owner snapshot: %+v, %v", rep, err)
	}
}

// ── per-owner checks: edge cases ────────────────────────────────────────────

// An upsert reusing another owner's key_hash is a conflict with that owner's
// key (ErrOwnerMismatch → 409), like reusing its ID; single-tenant keeps the
// plain collision error.
func TestOwnerState_UpsertHashOfAnotherOwner(t *testing.T) {
	for _, perOwner := range []bool{true, false} {
		p := auth.NewDynamicKeyProvider()
		p.SetPerOwnerVersions(perOwner)
		if err := p.Upsert("rev_00000001", persistEntry("a1", "org-a")); err != nil {
			t.Fatal(err)
		}
		e := persistEntry("b9", "org-b")
		e.KeyHash = persistEntry("a1", "org-a").KeyHash
		err := p.Upsert("rev_00000002", e)
		if err == nil {
			t.Fatalf("per-owner %v: a hash of another key must be refused", perOwner)
		}
		if got := errors.Is(err, auth.ErrOwnerMismatch); got != perOwner {
			t.Fatalf("per-owner %v: ErrOwnerMismatch = %v (%v)", perOwner, got, err)
		}
		// Same owner, another ID: a malformed push in both modes.
		same := persistEntry("a9", "org-a")
		same.KeyHash = e.KeyHash
		if err := p.Upsert("rev_00000002", same); err == nil || errors.Is(err, auth.ErrOwnerMismatch) {
			t.Fatalf("per-owner %v: same-owner hash collision: %v", perOwner, err)
		}
	}
}

// A key ID re-created under another owner never inherits the previous
// owner's stored provider credential (an omitted api_key keeps only the
// same owner's).
func TestOwnerState_StoredCredentialNeverCrossesOwners(t *testing.T) {
	withFallback := func(id, owner, apiKey string) auth.DynamicKeyEntry {
		e := persistEntry(id, owner)
		e.ExternalFallback = &auth.ExternalFallback{Provider: "openai", Model: "gpt-x", APIKey: auth.NewSecret(apiKey)}
		return e
	}
	credentialOf := func(p *auth.DynamicKeyProvider, id string) string {
		res, err := p.AuthenticateKeyID(id)
		if err != nil || res.ExternalFallback == nil {
			return ""
		}
		return res.ExternalFallback.APIKey.Reveal()
	}

	// Single-tenant: a key may change owner in place, its credential may not.
	p := auth.NewDynamicKeyProvider()
	if err := p.Upsert("v1", withFallback("k1", "org-a", "sk-org-a-secret")); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("v2", withFallback("k1", "org-a", "")); err != nil {
		t.Fatalf("same owner, api_key omitted: %v", err)
	}
	if got := credentialOf(p, "k1"); got != "sk-org-a-secret" {
		t.Fatalf("same owner must keep its credential, got %q", got)
	}
	if err := p.Upsert("v3", withFallback("k1", "org-b", "")); err == nil {
		t.Fatal("org-b re-using k1 without a credential must be refused, not inherit org-a's")
	}
	if got := credentialOf(p, "k1"); got != "sk-org-a-secret" {
		t.Fatalf("a refused write must change nothing, got %q", got)
	}
	// KeepStoredCredential (what the admin handlers call) follows the same rule.
	e := withFallback("k1", "org-b", "")
	p.KeepStoredCredential(&e)
	if !e.ExternalFallback.APIKey.Empty() {
		t.Fatal("KeepStoredCredential must not hand org-a's credential to org-b")
	}

	// Per-owner: delete under org-a, re-create under org-b by replace.
	q := perOwnerProvider()
	if err := q.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{withFallback("k1", "org-a", "sk-org-a-secret")}); err != nil {
		t.Fatal(err)
	}
	if err := q.ReplaceOwner("rev_00000002", "org-a", []auth.DynamicKeyEntry{withFallback("k1", "org-a", "")}); err != nil {
		t.Fatalf("same owner replace, api_key omitted: %v", err)
	}
	if got := credentialOf(q, "k1"); got != "sk-org-a-secret" {
		t.Fatalf("same owner replace must keep its credential, got %q", got)
	}
	if err := q.DeleteOwned("rev_00000003", "org-a", "k1"); err != nil {
		t.Fatal(err)
	}
	if err := q.ReplaceOwner("rev_00000001", "org-b", []auth.DynamicKeyEntry{withFallback("k1", "org-b", "")}); err == nil {
		t.Fatal("org-b re-creating k1 without a credential must be refused")
	}
}

// There is no tombstone per key: an upsert at the SAME version as a delete
// is accepted (equal versions are replays) and brings the key back. This
// pins the documented behaviour: key-sync must not reuse a revision for a
// delete and an upsert of the same key.
func TestOwnerState_EqualVersionUpsertAfterDeleteIsAccepted(t *testing.T) {
	p := perOwnerProvider()
	if err := p.DeleteOwned("rev_00000007", "org-a", "a1"); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("rev_00000007", persistEntry("a1", "org-a")); err != nil {
		t.Fatalf("equal-version upsert: %v", err)
	}
	if !authenticates(p, "a1") {
		t.Fatal("an equal-version upsert after a delete is applied (documented)")
	}
	if err := p.Upsert("rev_00000006", persistEntry("a1", "org-a")); !errors.Is(err, auth.ErrStaleVersion) {
		t.Fatalf("an older upsert stays stale, got %v", err)
	}
}

// The owner index follows a key moving between owners in place
// (single-tenant), so counts and tenants stay right.
func TestOwnerState_IndexFollowsOwnerMoves(t *testing.T) {
	p := auth.NewDynamicKeyProvider()
	if err := p.Upsert("v1", persistEntry("k1", "org-a")); err != nil {
		t.Fatal(err)
	}
	if err := p.Upsert("v2", persistEntry("k1", "org-b")); err != nil {
		t.Fatal(err)
	}
	if _, n := p.VersionOf("org-a"); n != 0 {
		t.Fatalf("org-a count = %d after the move", n)
	}
	if _, n := p.VersionOf("org-b"); n != 1 {
		t.Fatalf("org-b count = %d after the move", n)
	}
	if ids := p.TenantIDs(); len(ids) != 1 || ids[0] != "org-b" {
		t.Fatalf("tenants = %v", ids)
	}
	if err := p.Delete("v3", "k1"); err != nil {
		t.Fatal(err)
	}
	if ids := p.TenantIDs(); len(ids) != 0 {
		t.Fatalf("tenants = %v after the delete", ids)
	}
}

// ── owner-scoped store writes ───────────────────────────────────────────────

// recordingStore wraps a badger store, records the calls the provider makes
// and fails the next failNext writes (or answers Apply with too-large).
type recordingStore struct {
	*auth.BadgerKeyStore
	mu         sync.Mutex
	calls      []string
	failNext   int
	applyLarge bool
}

func (s *recordingStore) record(call string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNext > 0 {
		s.failNext--
		return errors.New("injected write failure")
	}
	s.calls = append(s.calls, call)
	return nil
}

func (s *recordingStore) callsCopy() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func (s *recordingStore) Upsert(v string, e auth.DynamicKeyEntry, at time.Time) error {
	if err := s.record("upsert"); err != nil {
		return err
	}
	return s.BadgerKeyStore.Upsert(v, e, at)
}

func (s *recordingStore) Delete(v, id string, at time.Time) error {
	if err := s.record("delete"); err != nil {
		return err
	}
	return s.BadgerKeyStore.Delete(v, id, at)
}

func (s *recordingStore) ReplaceAll(v string, es []auth.DynamicKeyEntry, at, conf time.Time) error {
	if err := s.record("replace"); err != nil {
		return err
	}
	return s.BadgerKeyStore.ReplaceAll(v, es, at, conf)
}

func (s *recordingStore) Touch(v string, at, conf time.Time) error {
	if err := s.record("touch"); err != nil {
		return err
	}
	return s.BadgerKeyStore.Touch(v, at, conf)
}

func (s *recordingStore) Apply(v string, put []auth.DynamicKeyEntry, del []string, at, conf time.Time) error {
	s.mu.Lock()
	large := s.applyLarge
	s.mu.Unlock()
	if large {
		return auth.ErrKeyStoreBatchTooLarge
	}
	if err := s.record(fmt.Sprintf("apply(put %d, del %d)", len(put), len(del))); err != nil {
		return err
	}
	return s.BadgerKeyStore.Apply(v, put, del, at, conf)
}

func newRecording(t *testing.T, dir string) (*auth.DynamicKeyProvider, *recordingStore) {
	t.Helper()
	rs := &recordingStore{BadgerKeyStore: openStore(t, dir, testSecret)}
	p := perOwnerProvider()
	p.SetPersistRetryBackoff(time.Millisecond, 5*time.Millisecond)
	p.SetKeyStore(rs)
	return p, rs
}

// A replace of one owner writes only that owner's changed records (one
// transaction), an unchanged set only the meta record, and a change too
// large for one transaction falls back to a full rewrite. Every path keeps
// the owner versions and confirmations across a restart.
func TestOwnerState_OwnerScopedStoreWrites(t *testing.T) {
	dir := t.TempDir()
	p, rs := newRecording(t, dir)
	big := []auth.DynamicKeyEntry{persistEntry("b1", "org-b"), persistEntry("b2", "org-b"), persistEntry("b3", "org-b")}
	steps := []struct {
		owner, version string
		keys           []auth.DynamicKeyEntry
		want           string
	}{
		{"org-b", "rev_00000001", big, "apply(put 3, del 0)"}, // nothing written yet: the store starts generation 1
		{"org-a", "rev_00000001", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}, "apply(put 1, del 0)"},
		{"org-a", "rev_00000002", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}, "touch"},
		{"org-b", "rev_00000002", big[:2], "apply(put 0, del 1)"},
		{"org-a", "rev_00000003", []auth.DynamicKeyEntry{persistEntry("a2", "org-a")}, "apply(put 1, del 1)"},
	}
	for i, st := range steps {
		if err := p.ReplaceOwner(st.version, st.owner, st.keys); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		calls := rs.callsCopy()
		if got := calls[len(calls)-1]; got != st.want {
			t.Fatalf("step %d: store call %q, want %q (calls %v)", i, calls[len(calls)-1], st.want, calls)
		}
	}
	rs.mu.Lock()
	rs.applyLarge = true
	rs.mu.Unlock()
	if err := p.ReplaceOwner("rev_00000004", "org-a", []auth.DynamicKeyEntry{persistEntry("a3", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if calls := rs.callsCopy(); calls[len(calls)-1] != "replace" {
		t.Fatalf("a change too large for one transaction must rewrite the store, calls %v", calls)
	}

	f, rep := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if rep.StaleOwners != nil || rep.Restored != 3 {
		t.Fatalf("report = %+v", rep)
	}
	if !authenticates(f, "a3") || authenticates(f, "a2") || !authenticates(f, "b1") || !authenticates(f, "b2") || authenticates(f, "b3") {
		t.Fatal("restored keys do not match the last replaces")
	}
	if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000004", "org-b": "rev_00000002"}) {
		t.Fatalf("owner versions = %v", got)
	}
}

// A replace of one owner that cannot be persisted reports ErrNotDurable, is
// in effect in memory, and the background retry rewrites the store with
// the owner versions.
func TestOwnerState_ReplaceOwnerNotDurableThenRetry(t *testing.T) {
	dir := t.TempDir()
	p, rs := newRecording(t, dir)
	if err := p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	rs.mu.Lock()
	rs.failNext = 1
	rs.mu.Unlock()
	err := p.ReplaceOwner("rev_00000002", "org-b", []auth.DynamicKeyEntry{persistEntry("b1", "org-b")})
	if !errors.Is(err, auth.ErrNotDurable) {
		t.Fatalf("want ErrNotDurable, got %v", err)
	}
	if !authenticates(p, "b1") {
		t.Fatal("a replace that was not persisted is still in effect in memory")
	}
	waitUntil(t, "the background retry", func() bool { return !p.KeyStoreStatus().Dirty })

	f, _ := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{})
	if !authenticates(f, "a1") || !authenticates(f, "b1") {
		t.Fatal("the retry must persist both owners' keys")
	}
	if got := f.OwnerVersions(); !sameMap(got, map[string]string{"org-a": "rev_00000001", "org-b": "rev_00000002"}) {
		t.Fatalf("owner versions after the retry = %v", got)
	}
}

// A replay of a write that was not persisted (dirty store) rewrites the
// store with the owner versions and the owner's confirmation.
func TestOwnerState_DirtyReplayRewrites(t *testing.T) {
	dir := t.TempDir()
	rs := &recordingStore{BadgerKeyStore: openStore(t, dir, testSecret)}
	p := perOwnerProvider()
	p.SetPersistRetryBackoff(time.Hour, time.Hour) // the replay, not the retry, repairs
	p.SetKeyStore(rs)
	rs.failNext = 1
	if err := p.Upsert("rev_00000001", persistEntry("a1", "org-a")); !errors.Is(err, auth.ErrNotDurable) {
		t.Fatalf("want ErrNotDurable, got %v", err)
	}
	if err := p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if calls := rs.callsCopy(); len(calls) != 1 || calls[0] != "replace" {
		t.Fatalf("a dirty store is repaired by a full rewrite, calls %v", calls)
	}
	f, rep := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if !authenticates(f, "a1") || rep.StaleOwners != nil {
		t.Fatalf("the rewrite must carry the owner's confirmation (report %+v)", rep)
	}
}

// Many owners writing at once (run with -race): every write lands, and a
// restart restores every owner's version.
func TestOwnerState_ConcurrentOwners(t *testing.T) {
	dir := t.TempDir()
	p := newPerOwnerPersistent(t, dir, nil)
	const owners, rounds = 8, 30
	var wg sync.WaitGroup
	errs := make(chan error, owners*rounds*3)
	for o := 0; o < owners; o++ {
		wg.Add(1)
		go func(o int) {
			defer wg.Done()
			owner := fmt.Sprintf("org-%d", o)
			for i := 0; i < rounds; i++ {
				v := fmt.Sprintf("rev_%08d", i)
				if err := p.ReplaceOwner(v, owner, []auth.DynamicKeyEntry{persistEntry(fmt.Sprintf("k%d-%d", o, i%3), owner)}); err != nil {
					errs <- err
				}
				if err := p.Upsert(v, persistEntry(fmt.Sprintf("u%d", o), owner)); err != nil {
					errs <- err
				}
				if err := p.DeleteOwned(v, owner, fmt.Sprintf("u%d", o)); err != nil {
					errs <- err
				}
				_, _ = p.VersionOf(owner)
				_ = p.KeyStoreStatus()
				_ = p.OwnerVersions()
			}
		}(o)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent write: %v", err)
	}
	f, rep := reopen(t, p, dir, nil, true, auth.KeyStoreLoadOptions{MaxAge: time.Hour})
	if got := f.OwnerVersions(); len(got) != owners {
		t.Fatalf("owner versions = %v", got)
	}
	if rep.Restored != owners || rep.Owners != owners {
		t.Fatalf("report = %+v", rep)
	}
	for o := 0; o < owners; o++ {
		if !authenticates(f, fmt.Sprintf("k%d-%d", o, (rounds-1)%3)) || authenticates(f, fmt.Sprintf("u%d", o)) {
			t.Fatalf("owner %d: restored keys do not match its last writes", o)
		}
	}
}
