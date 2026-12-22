// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hivenet_router/internal/config"
	"hivenet_router/internal/router"
)

// TestAdminListener_Validate: the certificate and key go together and need
// --admin-addr, and the admin listener cannot share the HTTP API port.
func TestAdminListener_Validate(t *testing.T) {
	for _, tc := range []struct {
		name              string
		addr, cert, key   string
		httpPort, wantErr string
	}{
		{name: "nothing set"},
		{name: "admin listener", addr: ":8443"},
		{name: "admin listener with TLS", addr: ":8443", cert: "c", key: "k"},
		{name: "loopback admin, same port number elsewhere", addr: "127.0.0.1:8080", httpPort: "10.0.0.1:8080"},
		{name: "cert without key", addr: ":8443", cert: "c", wantErr: "go together"},
		{name: "key without cert", addr: ":8443", key: "k", wantErr: "go together"},
		{name: "TLS without admin listener", cert: "c", key: "k", wantErr: "needs --admin-addr"},
		{name: "same as HTTP port", addr: ":8080", wantErr: "its own port"},
		{name: "all interfaces vs one", addr: "127.0.0.1:8080", wantErr: "its own port"},
		{name: "same host and port", addr: "10.0.0.1:9000", httpPort: "10.0.0.1:9000", wantErr: "its own port"},
		{name: "localhost and 127.0.0.1", addr: "localhost:18080", httpPort: "127.0.0.1:18080", wantErr: "its own port"},
		{name: "two loopback addresses", addr: "[::1]:9000", httpPort: "127.0.0.1:9000", wantErr: "its own port"},
		{name: "IPv4-mapped IPv6", addr: "[::ffff:10.0.0.1]:9000", httpPort: "10.0.0.1:9000", wantErr: "its own port"},
		{name: "IPv6 all interfaces", addr: "[::]:9000", httpPort: "10.0.0.1:9000", wantErr: "its own port"},
		{name: "host names differ in case", addr: "Router.local:9000", httpPort: "router.local:9000", wantErr: "its own port"},
		{name: "port with a leading zero", addr: ":08080", wantErr: "its own port"},
		{name: "free ports on both", addr: ":0", httpPort: ":0"},
		{name: "free ports on loopback", addr: "127.0.0.1:0", httpPort: "127.0.0.1:0"},
		{name: "different hosts", addr: "10.0.0.2:9000", httpPort: "10.0.0.1:9000"},
		{name: "loopback and another address", addr: "localhost:9000", httpPort: "10.0.0.1:9000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.DefaultConfig() // HTTP API on :8080
			if tc.httpPort != "" {
				cfg.HTTPPort = tc.httpPort
			}
			cfg.AdminAddr, cfg.AdminTLSCertFile, cfg.AdminTLSKeyFile = tc.addr, tc.cert, tc.key
			err := router.ValidateAdminListener(cfg)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("got %v, want an error containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestAdminListener_MultiTenantWarnsWithoutTLS: a multi-tenant router warns,
// but starts, when the admin token can cross the network in clear: the admin
// API on the HTTP API port, or an admin listener without TLS on a network
// address. TLS, a loopback admin listener, the admin API on a loopback HTTP
// API port, or a single-tenant router: no warning.
func TestAdminListener_MultiTenantWarnsWithoutTLS(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*config.Config)
		warns  bool
	}{
		{"admin on the HTTP API port", func(*config.Config) {}, true},
		{"admin listener without TLS", func(c *config.Config) { c.AdminAddr = ":8443" }, true},
		{"admin listener with TLS", func(c *config.Config) { c.AdminAddr, c.AdminTLSCertFile, c.AdminTLSKeyFile = ":8443", "c", "k" }, false},
		{"loopback admin listener", func(c *config.Config) { c.AdminAddr = "127.0.0.1:8443" }, false},
		{"admin on a loopback HTTP API port", func(c *config.Config) { c.HTTPPort = "localhost:8080" }, false},
		{"admin listener without TLS, loopback HTTP API port", func(c *config.Config) { c.HTTPPort, c.AdminAddr = "127.0.0.1:8080", "10.0.0.1:8443" }, true},
		{"single-tenant", func(c *config.Config) { c.MultiTenant = false }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.MultiTenant = true
			cfg.AdminTokensFile = "tokens.yaml" // scoped admin tokens: only the TLS warning is tested
			tc.mutate(cfg)
			warnings := router.IsolationWarnings(cfg)
			got := false
			for _, w := range warnings {
				got = got || strings.Contains(w, "admin")
			}
			if got != tc.warns {
				t.Errorf("warnings %v, want an admin warning %v", warnings, tc.warns)
			}
		})
	}
}

// TestAdminKeyFileWarning: a TLS key file readable by every user is warned
// about (the router still starts); an owner-only key, one readable by its
// group (what a Secret volume with fsGroup gives a non-root pod), no TLS, or
// a file that cannot be read (loading it reports that) is not.
func TestAdminKeyFileWarning(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(key, []byte("key"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	if w := router.AdminKeyFileWarning(cfg); w != "" {
		t.Errorf("without TLS: %q", w)
	}
	cfg.AdminAddr, cfg.AdminTLSCertFile, cfg.AdminTLSKeyFile = ":8443", filepath.Join(dir, "tls.crt"), key
	for mode, warns := range map[os.FileMode]bool{0o600: false, 0o400: false, 0o440: false, 0o640: false, 0o644: true, 0o604: true} {
		if err := os.Chmod(key, mode); err != nil {
			t.Fatal(err)
		}
		if w := router.AdminKeyFileWarning(cfg); (w != "") != warns {
			t.Errorf("mode %04o: warning %q, want one %v", mode, w, warns)
		}
	}
	cfg.AdminTLSKeyFile = filepath.Join(dir, "missing.key")
	if w := router.AdminKeyFileWarning(cfg); w != "" {
		t.Errorf("missing file: %q", w)
	}
}
