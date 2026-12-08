// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"testing"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
)

// TestApplyKeyVersioning: --multi-tenant versions the dynamic key registry
// per owner; a single-tenant router keeps one registry version.
func TestApplyKeyVersioning(t *testing.T) {
	for _, multi := range []bool{false, true} {
		cfg := config.DefaultConfig()
		cfg.MultiTenant = multi
		reg := auth.NewDynamicKeyProvider()
		applyKeyVersioning(cfg, reg)
		if got := reg.PerOwnerVersions(); got != multi {
			t.Errorf("multi-tenant %v: per-owner versions %v", multi, got)
		}
	}
	applyKeyVersioning(config.DefaultConfig(), nil) // no dynamic registry: no-op
}

// TestWireKeyStore_MultiTenantRestore runs the startup order of New on a
// multi-tenant router with the badger key store (applyKeyVersioning, then
// wireKeyStore): a store written by a single-tenant router is discarded,
// per-owner versions and keys survive a restart, and an owner not replaced
// within the max age is dropped.
func TestWireKeyStore_MultiTenantRestore(t *testing.T) {
	cfg := newKeyStoreCfg(t)
	start := func(multi bool) *auth.DynamicKeyProvider {
		t.Helper()
		cfg.MultiTenant = multi
		reg := auth.NewDynamicKeyProvider()
		applyKeyVersioning(cfg, reg)
		if err := wireKeyStore(cfg, reg, nil); err != nil {
			t.Fatalf("wireKeyStore: %v", err)
		}
		return reg
	}
	key := func(id, owner string) auth.DynamicKeyEntry {
		e := testKey(id)
		e.Owner = owner
		return e
	}

	// A single-tenant router writes the store first.
	single := start(false)
	if err := single.ReplaceAll("rev_00000100", []auth.DynamicKeyEntry{key("a1", "org-a")}); err != nil {
		t.Fatal(err)
	}
	if err := single.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}

	multi := start(true)
	if _, ok := multi.GetKey("a1"); ok || multi.KeyStoreStatus().Restored {
		t.Fatal("a single-tenant snapshot must be discarded on a multi-tenant router")
	}
	if err := multi.ReplaceOwner("rev_00000002", "org-a", []auth.DynamicKeyEntry{key("a2", "org-a")}); err != nil {
		t.Fatalf("org-a starts at \"\" after the discard: %v", err)
	}
	if err := multi.Upsert("rev_00000300", key("c1", "org-c")); err != nil { // never replaced
		t.Fatal(err)
	}
	if err := multi.CloseKeyStore(); err != nil {
		t.Fatal(err)
	}

	again := start(true)
	t.Cleanup(func() { again.CloseKeyStore() }) //nolint:errcheck
	if _, ok := again.GetKey("a2"); !ok {
		t.Fatal("org-a's replaced key must be restored")
	}
	if _, ok := again.GetKey("c1"); ok {
		t.Fatal("org-c, never replaced, must be dropped with a max age")
	}
	if got := again.OwnerVersions(); got["org-a"] != "rev_00000002" || got["org-c"] != "rev_00000300" {
		t.Fatalf("owner versions = %v", got)
	}
	if st := again.KeyStoreStatus(); !st.Restored || st.Confirmed || st.UnconfirmedOwners != 1 {
		t.Fatalf("status = %+v", st)
	}
}
