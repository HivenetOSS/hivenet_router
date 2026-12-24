// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package config_test

import (
	"testing"

	"hivenet_router/internal/config"
)

// TestLoadFromEnv_WakeLimits: the wake limits are off (0) by default, accept
// 0 and positive values, and a bad value refuses startup via EnvErrors.
func TestLoadFromEnv_WakeLimits(t *testing.T) {
	if c := config.LoadFromEnv(); c.WakeLimitPerOwner != 0 || c.WakeLimitTotal != 0 {
		t.Fatalf("defaults: %d / %d, want 0 / 0 (off)", c.WakeLimitPerOwner, c.WakeLimitTotal)
	}
	t.Setenv("HIVENET_ROUTER_WAKE_LIMIT_PER_OWNER", "3")
	t.Setenv("HIVENET_ROUTER_WAKE_LIMIT_TOTAL", "0")
	if c := config.LoadFromEnv(); c.WakeLimitPerOwner != 3 || c.WakeLimitTotal != 0 || len(c.EnvErrors) != 0 {
		t.Fatalf("overrides: %d / %d errors %v", c.WakeLimitPerOwner, c.WakeLimitTotal, c.EnvErrors)
	}
	for _, env := range []string{"HIVENET_ROUTER_WAKE_LIMIT_PER_OWNER", "HIVENET_ROUTER_WAKE_LIMIT_TOTAL"} {
		for _, v := range []string{"many", "-1"} {
			t.Run(env+"="+v, func(t *testing.T) {
				t.Setenv(env, v)
				if c := config.LoadFromEnv(); len(c.EnvErrors) != 1 {
					t.Errorf("errors %v, want exactly one", c.EnvErrors)
				}
			})
		}
	}
}
