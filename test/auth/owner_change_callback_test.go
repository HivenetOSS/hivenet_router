// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"fmt"
	"slices"
	"testing"

	"hivenet_router/internal/auth"
)

// The change callback names the owners a write touched, so the router
// refreshes only their gauges; nil means the whole registry changed.
func TestOnChange_NamesTouchedOwners(t *testing.T) {
	p := perOwnerProvider()
	var calls [][]string
	p.SetOnChange(func(owners []string) { calls = append(calls, owners) })
	last := func() []string { return calls[len(calls)-1] }

	must(t, p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}))
	if !slices.Equal(last(), []string{"org-a"}) {
		t.Fatalf("replace: %v", last())
	}
	must(t, p.Upsert("rev_00000002", persistEntry("b1", "org-b")))
	if !slices.Equal(last(), []string{"org-b"}) {
		t.Fatalf("upsert: %v", last())
	}
	must(t, p.DeleteOwned("rev_00000003", "org-b", "b1"))
	if !slices.Equal(last(), []string{"org-b"}) {
		t.Fatalf("delete: %v", last())
	}
	n := len(calls)
	must(t, p.DeleteOwned("rev_00000004", "org-b", "missing"))
	if len(calls) != n {
		t.Fatalf("a delete of a missing key fired the callback with %v (nil would refresh every tenant)", last())
	}
	removed, err := p.ReconcileOwners([]string{"org-a"}, false)
	must(t, err)
	if len(removed) > 0 && !slices.Equal(last(), []string{"org-b"}) {
		t.Fatalf("reconcile: %v", last())
	}

	s := auth.NewDynamicKeyProvider()
	var got [][]string
	s.SetOnChange(func(owners []string) { got = append(got, owners) })
	must(t, s.ReplaceAll("rev_00000001", []auth.DynamicKeyEntry{persistEntry("x1", "t1")}))
	if len(got) != 1 || got[0] != nil {
		t.Fatalf("whole-registry replace: %v, want nil", got)
	}
}

// TenantLimits and the keys-without-allowlist count follow every write.
func TestTenantLimitsAndAllowlistCount(t *testing.T) {
	p := perOwnerProvider()
	noList := func(id, owner string) auth.DynamicKeyEntry {
		e := persistEntry(id, owner)
		e.AllowedModels = nil
		return e
	}
	must(t, p.ReplaceOwner("rev_00000001", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a"), noList("a2", "org-a")}))
	must(t, p.ReplaceOwner("rev_00000001", "org-b", []auth.DynamicKeyEntry{noList("b1", "org-b")}))
	if n := p.KeysWithoutModelAllowlist(); n != 2 {
		t.Fatalf("count %d, want 2", n)
	}
	must(t, p.ReplaceOwner("rev_00000002", "org-a", []auth.DynamicKeyEntry{persistEntry("a1", "org-a")}))
	if n := p.KeysWithoutModelAllowlist(); n != 1 {
		t.Fatalf("after org-a dropped a2: count %d, want 1", n)
	}
	if _, ok := p.TenantLimits("org-a"); !ok {
		t.Fatal("org-a has keys but no limits")
	}
	must(t, p.DeleteOwned("rev_00000002", "org-b", "b1"))
	if n := p.KeysWithoutModelAllowlist(); n != 0 {
		t.Fatalf("after b1 deleted: count %d, want 0", n)
	}
	if _, ok := p.TenantLimits("org-b"); ok {
		t.Fatal("org-b has no key left but still has limits")
	}
	// The count matches a full scan after a whole-registry replace.
	s := auth.NewDynamicKeyProvider()
	var es []auth.DynamicKeyEntry
	for i := 0; i < 10; i++ {
		if i%3 == 0 {
			es = append(es, noList(fmt.Sprintf("k%d", i), "t"))
		} else {
			es = append(es, persistEntry(fmt.Sprintf("k%d", i), "t"))
		}
	}
	must(t, s.ReplaceAll("rev_00000001", es))
	if n := s.KeysWithoutModelAllowlist(); n != 4 {
		t.Fatalf("after ReplaceAll: count %d, want 4", n)
	}
}
