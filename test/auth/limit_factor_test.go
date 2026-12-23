// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Tests for a key's serverless_limit_factor: the one number that scales the
// per-key limits a serverless model derives from its certified limits. The
// same (0, 100] range holds for static auth.yaml keys, dynamic keys and keys
// restored from the key store, and the factor survives a restart.
package auth_test

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hivenet_router/internal/auth"
)

// factorCases are the factor values every key source must accept or refuse.
var factorCases = []struct {
	f       float64
	wantErr bool
}{
	{0, false}, // unset: a factor of 1
	{0.25, false},
	{1, false},
	{100, false},
	{100.5, true},
	{-1, true},
	{math.NaN(), true},
	{math.Inf(1), true},
	{math.Inf(-1), true},
}

func TestStaticKeyProvider_LimitFactorRange(t *testing.T) {
	for _, c := range factorCases {
		entries := []auth.APIKeyEntry{{
			KeyHash:               hashOf("factor"),
			Metadata:              auth.KeyMetadata{Name: "k", Owner: "acme"},
			ServerlessLimitFactor: c.f,
		}}
		p, err := auth.NewStaticKeyProvider(entries)
		if (err != nil) != c.wantErr {
			t.Errorf("serverless_limit_factor=%v: err=%v, wantErr=%v", c.f, err, c.wantErr)
			continue
		}
		if err != nil {
			if !strings.Contains(err.Error(), "serverless_limit_factor") {
				t.Errorf("factor %v: the error must name the field, got %v", c.f, err)
			}
			continue
		}
		res := authenticate(t, p, "factor")
		if res.QuotaLimits.ServerlessLimitFactor != c.f {
			t.Errorf("factor %v: the request carries %v", c.f, res.QuotaLimits.ServerlessLimitFactor)
		}
	}
}

// YAML accepts .nan and .inf as floats: auth.yaml must not let them through.
func TestAuthYAML_LimitFactorNaNAndInfRefused(t *testing.T) {
	for _, v := range []string{".nan", ".inf", "-.inf"} {
		path := filepath.Join(t.TempDir(), "auth.yaml")
		doc := "api:\n  mode: api-key\n  keys:\n    - key_hash: \"" + hashOf("y") + "\"\n" +
			"      metadata: {name: k, owner: acme}\n      serverless_limit_factor: " + v + "\n"
		if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := auth.LoadAuthConfig(path)
		if err != nil {
			continue // refused at parse: fine too
		}
		if _, err := auth.NewStaticKeyProvider(cfg.API.Keys); err == nil {
			t.Errorf("serverless_limit_factor: %s was accepted", v)
		}
	}
}

func TestDynamicUpsert_LimitFactorRange(t *testing.T) {
	for _, c := range factorCases {
		reg := auth.NewDynamicKeyProvider()
		e := dynEntry(0, 0)
		e.Quota.ServerlessLimitFactor = c.f
		err := reg.Upsert("v1", e)
		if (err != nil) != c.wantErr {
			t.Errorf("serverless_limit_factor=%v: err=%v, wantErr=%v", c.f, err, c.wantErr)
		}
		if err == nil {
			got, _ := reg.GetKey("k1")
			if got.Quota.ServerlessLimitFactor != c.f {
				t.Errorf("factor %v stored as %v", c.f, got.Quota.ServerlessLimitFactor)
			}
		}
	}
}

// The factor is persisted with the key and restored after a restart.
func TestBadgerKeyStore_LimitFactorRoundTrip(t *testing.T) {
	dir := t.TempDir()
	e := persistEntry("factor", "o")
	e.Quota.ServerlessLimitFactor = 2.5
	p := newPersistent(t, dir, nil)
	if err := p.Upsert("1", e); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	fresh, _ := restart(t, p, dir, nil, auth.KeyStoreLoadOptions{})
	got, ok := fresh.GetKey("factor")
	if !ok {
		t.Fatal("key not restored")
	}
	if got.Quota.ServerlessLimitFactor != 2.5 {
		t.Errorf("restored factor = %v, want 2.5", got.Quota.ServerlessLimitFactor)
	}
}
