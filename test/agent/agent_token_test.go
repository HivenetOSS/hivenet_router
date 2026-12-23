// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	"hivenet_router/test/testutil"
)

// signedAgentConfig is an agent config with a signed agent token for
// acme-0 (reserved for acme, in FR) in a file, and a router CA.
func signedAgentConfig(t *testing.T) (*config.AgentConfig, testutil.AgentSigningKey) {
	t.Helper()
	dir := t.TempDir()
	k := testutil.NewAgentSigningKey(t)
	tls := testutil.NewTLSFiles(t, dir, "localhost")
	cfg := config.DefaultAgentConfig()
	cfg.AgentTokenFile = filepath.Join(dir, "token")
	testutil.WriteFileAtomic(t, cfg.AgentTokenFile, []byte(k.Sign(t, auth.AgentTokenRequest{Replica: "acme-0", Audience: "pool", Model: "m", ReservedFor: "acme", Country: "FR"})))
	cfg.RouterCAFile = tls.CAFile
	cfg.PrefixHashKey = strings.Repeat("p", 32)
	return cfg, k
}

// TestCheckAgentAuth: with a signed agent token the agent holds no JWT
// secret, needs a router CA and one token source; the replica, reservation
// and country come from the token, and a different value set by hand stops
// the agent before the router refuses it.
func TestCheckAgentAuth(t *testing.T) {
	cfg, _ := signedAgentConfig(t)
	ws, err := agent.CheckAgentAuth(cfg)
	if err != nil || len(ws) != 0 {
		t.Fatalf("valid: warnings %v err %v", ws, err)
	}
	if cfg.ReplicaID != "acme-0" || cfg.ReservedFor != "acme" || cfg.Country != "FR" {
		t.Fatalf("not taken from the token: replica %q reserved %q country %q", cfg.ReplicaID, cfg.ReservedFor, cfg.Country)
	}

	for name, edit := range map[string]func(*config.AgentConfig){
		"JWT secret too":        func(c *config.AgentConfig) { c.JWTSecret = strings.Repeat("s", 40) },
		"token in env and file": func(c *config.AgentConfig) { c.AgentToken = "a.b.c" },
		"no router CA":          func(c *config.AgentConfig) { c.RouterCAFile = "" },
		"unreadable router CA":  func(c *config.AgentConfig) { c.RouterCAFile = filepath.Join(t.TempDir(), "none.pem") },
		"missing token file":    func(c *config.AgentConfig) { c.AgentTokenFile = filepath.Join(t.TempDir(), "none") },
		"other replica":         func(c *config.AgentConfig) { c.ReplicaID = "acme-1" },
		"other reservation":     func(c *config.AgentConfig) { c.ReservedFor = "beta" },
		"other country":         func(c *config.AgentConfig) { c.Country = "DE" },
		"other model":           func(c *config.AgentConfig) { c.Model = "m2" },
		"short prefix-hash key": func(c *config.AgentConfig) { c.PrefixHashKey = "short" },
	} {
		cfg, _ := signedAgentConfig(t)
		edit(cfg)
		if _, err := agent.CheckAgentAuth(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	// From the environment, without a prefix-hash key: allowed, with warnings.
	cfg, _ = signedAgentConfig(t)
	tok, _ := agent.ReadAgentToken(cfg)
	cfg.AgentTokenFile, cfg.AgentToken, cfg.PrefixHashKey = "", tok, ""
	ws, err = agent.CheckAgentAuth(cfg)
	if err != nil || len(ws) != 2 {
		t.Fatalf("token from env: warnings %v err %v, want 2 warnings", ws, err)
	}

	// The shared secret: required, and no router CA with it.
	plain := config.DefaultAgentConfig()
	plain.JWTSecret = ""
	if _, err := agent.CheckAgentAuth(plain); err == nil {
		t.Error("no secret and no token: accepted")
	}
	plain.JWTSecret = strings.Repeat("s", 40)
	if _, err := agent.CheckAgentAuth(plain); err != nil {
		t.Errorf("JWT secret: %v", err)
	}
	plain.PrefixHashKey = "short"
	if _, err := agent.CheckAgentAuth(plain); err == nil {
		t.Error("short prefix-hash key with the JWT secret: accepted")
	}
	plain.PrefixHashKey = ""
	plain.RouterCAFile = "ca.pem"
	if _, err := agent.CheckAgentAuth(plain); err == nil {
		t.Error("router CA with the JWT secret: accepted")
	}
}

// TestReadAgentToken_ReadsTheFileEachTime: a renewed token file is used at
// the next authentication, without a restart.
func TestReadAgentToken_ReadsTheFileEachTime(t *testing.T) {
	cfg, k := signedAgentConfig(t)
	first, err := agent.ReadAgentToken(cfg)
	if err != nil {
		t.Fatal(err)
	}
	renewed := k.Sign(t, auth.AgentTokenRequest{Replica: "acme-0", Audience: "pool", Model: "m", ReservedFor: "acme", Country: "FR", TTL: 12 * time.Hour})
	testutil.WriteFileAtomic(t, cfg.AgentTokenFile, []byte(renewed+"\n"))
	second, err := agent.ReadAgentToken(cfg)
	if err != nil || second != renewed || second == first {
		t.Fatalf("renewed token not read: %v", err)
	}
	testutil.WriteFileAtomic(t, cfg.AgentTokenFile, []byte("  \n"))
	if _, err := agent.ReadAgentToken(cfg); err == nil {
		t.Fatal("empty token file accepted")
	}
}
