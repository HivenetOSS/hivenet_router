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
