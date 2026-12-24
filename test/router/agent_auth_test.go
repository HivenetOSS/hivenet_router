// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"strings"
	"testing"

	"hivenet_router/internal/api"
	"hivenet_router/internal/config"
	"hivenet_router/internal/router"
	"hivenet_router/test/testutil"
)

// TestValidateAgentAuth: the JWT secret is required only without signed
// agent tokens; signed agent tokens need an audience and the gRPC
// certificate from files; the gRPC certificate and key go together.
func TestValidateAgentAuth(t *testing.T) {
	secret := strings.Repeat("s", 40)
	signed := func(c *config.Config) {
		c.JWTSecret = ""
		c.AgentTokenPublicKeysFile, c.AgentTokenAudience = "keys.pem", "pool"
		c.GRPCTLSCertFile, c.GRPCTLSKeyFile = "tls.crt", "tls.key"
	}
	cases := []struct {
		name string
		edit func(*config.Config)
		ok   bool
	}{
		{"JWT secret", func(c *config.Config) { c.JWTSecret = secret }, true},
		{"no secret, no signed tokens", func(c *config.Config) { c.JWTSecret = "" }, false},
		{"short secret", func(c *config.Config) { c.JWTSecret = "short" }, false},
		{"audience without keys", func(c *config.Config) { c.JWTSecret, c.AgentTokenAudience = secret, "pool" }, false},
		{"gRPC cert without key", func(c *config.Config) { c.JWTSecret, c.GRPCTLSCertFile = secret, "tls.crt" }, false},
		// Agents with the JWT secret pin the derived certificate: one from
		// files would lock every one of them out.
		{"gRPC cert from files with the secret", func(c *config.Config) {
			c.JWTSecret, c.GRPCTLSCertFile, c.GRPCTLSKeyFile = secret, "tls.crt", "tls.key"
		}, false},
		{"signed tokens, no JWT secret", signed, true},
		{"signed tokens without audience", func(c *config.Config) { signed(c); c.AgentTokenAudience = "" }, false},
		{"signed tokens without gRPC certificate", func(c *config.Config) { signed(c); c.GRPCTLSCertFile, c.GRPCTLSKeyFile = "", "" }, false},
		{"short prefix-hash key", func(c *config.Config) { signed(c); c.PrefixHashKey = "short" }, false},
		{"prefix-hash key", func(c *config.Config) { signed(c); c.PrefixHashKey = strings.Repeat("p", 32) }, true},
	}
	for _, c := range cases {
		cfg := config.DefaultConfig()
		c.edit(cfg)
		if err := router.ValidateAgentAuth(cfg); (err == nil) != c.ok {
			t.Errorf("%s: err %v, want ok=%v", c.name, err, c.ok)
		}
	}
}

// TestAgentTokenWarnings: multi-tenant without signed agent tokens, signed
// tokens without a prefix-hash key or with a JWT secret left set, and an
// advertised gRPC address the certificate does not cover, each warn.
func TestAgentTokenWarnings(t *testing.T) {
	has := func(ws []string, s string) bool {
		for _, w := range ws {
			if strings.Contains(w, s) {
				return true
			}
		}
		return false
	}
	cfg := config.DefaultConfig()
	cfg.MultiTenant = true
	if !has(router.AgentTokenWarnings(cfg, nil), "without --agent-token-public-keys-file") {
		t.Error("multi-tenant without signed agent tokens: no warning")
	}
	cfg.MultiTenant = false
	if ws := router.AgentTokenWarnings(cfg, nil); len(ws) != 0 {
		t.Errorf("single tenant with the JWT secret: %v", ws)
	}
	cfg.MultiTenant = true
	cfg.AgentTokenPublicKeysFile, cfg.JWTSecret = "keys.pem", strings.Repeat("s", 40)
	ws := router.AgentTokenWarnings(cfg, nil)
	if has(ws, "without --agent-token-public-keys-file") || !has(ws, "prefix-aware routing is off") || !has(ws, "JWT secret is set but unused") {
		t.Errorf("signed tokens, no prefix key, secret left: %v", ws)
	}

	dir := t.TempDir()
	tls := testutil.NewTLSFiles(t, dir, "router-0.pool.svc")
	certs, err := api.NewLabeledCertReloader("gRPC", tls.CertFile, tls.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg = config.DefaultConfig()
	cfg.AdvertiseGRPCAddr = "router-0.pool.svc:50051"
	if ws := router.AgentTokenWarnings(cfg, certs); len(ws) != 0 {
		t.Errorf("advertised name in the certificate: %v", ws)
	}
	cfg.AdvertiseGRPCAddr = "10.0.0.7:50051"
	if !has(router.AgentTokenWarnings(cfg, certs), "is not valid for") {
		t.Error("advertised IP not in the certificate: no warning")
	}
}
