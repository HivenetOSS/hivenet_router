// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package config

import (
	"runtime"
	"testing"
	"time"
)

// The router binary isolates its on-disk databases in a helper process by
// default; DefaultConfig (tests, library users) stays in-process so a test
// binary never tries to re-execute itself as a helper.
func TestStorageIsolationDefaults(t *testing.T) {
	if got := DefaultConfig().StorageIsolation; got != "inline" {
		t.Errorf("DefaultConfig().StorageIsolation = %q, want inline", got)
	}
	cfg := LoadFromEnv()
	if runtime.GOOS == "windows" {
		t.Skip("process isolation is not available on Windows")
	}
	if cfg.StorageIsolation != "process" {
		t.Errorf("LoadFromEnv().StorageIsolation = %q, want process", cfg.StorageIsolation)
	}
	if cfg.StorageCallTimeout != 3*time.Second {
		t.Errorf("StorageCallTimeout = %v, want 3s", cfg.StorageCallTimeout)
	}
}

func TestStorageIsolationEnv(t *testing.T) {
	t.Setenv("HIVENET_ROUTER_STORAGE_ISOLATION", "inline")
	t.Setenv("HIVENET_ROUTER_STORAGE_CALL_TIMEOUT", "750ms")
	cfg := LoadFromEnv()
	if len(cfg.EnvErrors) != 0 {
		t.Fatalf("unexpected env errors: %v", cfg.EnvErrors)
	}
	if cfg.StorageIsolation != "inline" || cfg.StorageCallTimeout != 750*time.Millisecond {
		t.Errorf("got %q / %v", cfg.StorageIsolation, cfg.StorageCallTimeout)
	}
}

// A typo must stop startup, not silently pick another isolation mode.
func TestStorageIsolationEnvRejectsInvalid(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"unknown mode":     {"HIVENET_ROUTER_STORAGE_ISOLATION": "thread"},
		"bad timeout":      {"HIVENET_ROUTER_STORAGE_CALL_TIMEOUT": "fast"},
		"zero timeout":     {"HIVENET_ROUTER_STORAGE_CALL_TIMEOUT": "0s"},
		"negative timeout": {"HIVENET_ROUTER_STORAGE_CALL_TIMEOUT": "-1s"},
	} {
		t.Run(name, func(t *testing.T) {
			for k, v := range env {
				t.Setenv(k, v)
			}
			cfg := LoadFromEnv()
			if len(cfg.EnvErrors) != 1 {
				t.Fatalf("EnvErrors = %v, want exactly one", cfg.EnvErrors)
			}
			if cfg.StorageIsolation != "process" || cfg.StorageCallTimeout != 3*time.Second {
				t.Errorf("an invalid value changed the setting: %q / %v", cfg.StorageIsolation, cfg.StorageCallTimeout)
			}
		})
	}
}
