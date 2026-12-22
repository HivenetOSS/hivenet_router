// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
)

func sha(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func writeTokens(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func tokenEntry(name, token string, scopes ...string) string {
	return fmt.Sprintf("  - name: %s\n    sha256: %s\n    scopes: [%s]\n", name, sha(token), strings.Join(scopes, ", "))
}

func adminCall(p auth.Provider, token string) (*auth.AuthResult, error) {
	r := httptest.NewRequest("GET", "/admin/health", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return p.Authenticate(r)
}

// TestAdminTokens_Authenticate checks that a token of the file gets its
// scopes and its name as key ID, and that a token not in the file, or none,
// is refused.
func TestAdminTokens_Authenticate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "tok-keys", "keys")+tokenEntry("watcher", "tok-read", "read", "relay", "read"))
	p, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	res, err := adminCall(p, "tok-read")
	if err != nil {
		t.Fatal(err)
	}
	if res.KeyID != "admin-watcher" || res.TenantID != auth.AdminTenantID || !slices.Equal(res.AdminScopes, []string{"read", "relay"}) {
		t.Fatalf("result %+v, want admin-watcher with scopes [read relay]", res)
	}
	if _, err := adminCall(p, "tok-other"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("unknown token: %v, want ErrInvalidCredentials", err)
	}
	if _, err := adminCall(p, ""); !errors.Is(err, auth.ErrMissingCredentials) {
		t.Fatalf("no token: %v, want ErrMissingCredentials", err)
	}
}

// TestAdminTokens_FileChecks checks every refusal of the file.
func TestAdminTokens_FileChecks(t *testing.T) {
	ok := tokenEntry("keysync", "tok-keys", "keys")
	for name, body := range map[string]string{
		"no token":           "tokens: []\n",
		"the token in clear": "tokens:\n  - name: keysync\n    sha256: tok-keys\n    scopes: [keys]\n",
		"uppercase hex":      "tokens:\n  - name: keysync\n    sha256: " + strings.ToUpper(sha("tok-keys")) + "\n    scopes: [keys]\n",
		"unknown scope":      "tokens:\n" + tokenEntry("keysync", "tok-keys", "everything"),
		"no scope":           "tokens:\n  - name: keysync\n    sha256: " + sha("tok-keys") + "\n    scopes: []\n",
		"name used twice":    "tokens:\n" + ok + tokenEntry("keysync", "tok-other", "read"),
		"token listed twice": "tokens:\n" + ok + tokenEntry("watcher", "tok-keys", "read"),
		"unsafe name":        "tokens:\n" + tokenEntry("key sync", "tok-keys", "keys"),
		"name too long":      "tokens:\n" + tokenEntry(strings.Repeat("k", 65), "tok-keys", "keys"),
		"unknown field":      "tokens:\n" + ok + "    token: tok-keys\n",
		"not yaml":           "tokens: [",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tokens.yaml")
			writeTokens(t, path, body)
			if _, err := auth.NewScopedAdminProvider(path); err == nil {
				t.Fatal("accepted, want an error")
			}
		})
	}
	if _, err := auth.NewScopedAdminProvider(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("missing file accepted")
	}
}

// TestAdminTokens_Reload checks rotation without a restart: a token added to
// the file works after Reload, a token removed stops working, and an invalid
// file is refused while the tokens in use stay.
func TestAdminTokens_Reload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "tok-old", "keys"))
	p, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := p.Reload(); err != nil || changed {
		t.Fatalf("Reload of an unchanged file: changed %v, err %v", changed, err)
	}
	// Rotation, step 1: the new token next to the old one.
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "tok-old", "keys")+tokenEntry("keysync-2", "tok-new", "keys"))
	if changed, err := p.Reload(); err != nil || !changed {
		t.Fatalf("Reload: changed %v, err %v", changed, err)
	}
	for _, tok := range []string{"tok-old", "tok-new"} {
		if _, err := adminCall(p, tok); err != nil {
			t.Fatalf("%s during the rotation: %v", tok, err)
		}
	}
	// Step 2: the old one removed.
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync-2", "tok-new", "keys"))
	if _, err := p.Reload(); err != nil {
		t.Fatal(err)
	}
	if _, err := adminCall(p, "tok-old"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("removed token: %v, want refused", err)
	}
	// A broken file keeps the tokens in use.
	writeTokens(t, path, "tokens:\n  - name: x\n    sha256: plain-token\n    scopes: [all]\n")
	if _, err := p.Reload(); err == nil {
		t.Fatal("invalid file accepted on reload")
	}
	if _, err := adminCall(p, "tok-new"); err != nil {
		t.Fatalf("token in use after a refused reload: %v", err)
	}
	if p.Count() != 1 {
		t.Fatalf("Count() = %d, want 1", p.Count())
	}
}

// TestAdminTokens_NotWithTheOldKeys checks that the file is refused with
// HIVENET_ROUTER_ADMIN_API_KEYS (whose keys reach every route) or with
// admin.mode none, and used alone otherwise.
func TestAdminTokens_NotWithTheOldKeys(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.yaml")
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "tok-keys", "keys"))
	cfg := config.DefaultConfig()
	cfg.AdminTokensFile = path

	t.Setenv("HIVENET_ROUTER_ADMIN_API_KEYS", "old-admin-key")
	if _, _, _, err := auth.ProvidersFromConfig(cfg); err == nil || !strings.Contains(err.Error(), "HIVENET_ROUTER_ADMIN_API_KEYS") {
		t.Fatalf("with the old keys: %v, want a refusal naming HIVENET_ROUTER_ADMIN_API_KEYS", err)
	}

	t.Setenv("HIVENET_ROUTER_ADMIN_API_KEYS", "")
	authYAML := filepath.Join(dir, "auth.yaml")
	writeTokens(t, authYAML, "api:\n  mode: none\nadmin:\n  mode: none\n")
	cfg.AuthConfigFile = authYAML
	if _, _, _, err := auth.ProvidersFromConfig(cfg); err == nil {
		t.Fatal("admin.mode none with the tokens file accepted")
	}

	writeTokens(t, authYAML, "api:\n  mode: none\nadmin:\n  mode: apikey\n") // a typo
	if _, _, _, err := auth.ProvidersFromConfig(cfg); err == nil || !strings.Contains(err.Error(), "unknown admin auth mode") {
		t.Fatalf("unknown admin.mode with the tokens file: %v, want refused", err)
	}

	cfg.AuthConfigFile = ""
	_, admin, _, err := auth.ProvidersFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := admin.(*auth.ScopedAdminProvider); !ok {
		t.Fatalf("admin provider %T, want *auth.ScopedAdminProvider", admin)
	}
	if res, err := adminCall(admin, "tok-keys"); err != nil || !slices.Equal(res.AdminScopes, []string{"keys"}) {
		t.Fatalf("token: %+v %v", res, err)
	}
}

// TestAdminTokens_ParseErrorsNeverQuoteTheFile checks that a file the parser
// refuses gives an error, logged at every reload, that does not repeat the
// file's content: a token written in clear by mistake stays out of the logs.
func TestAdminTokens_ParseErrorsNeverQuoteTheFile(t *testing.T) {
	const secret = "tok-SECRET-in-clear-7f3a"
	cases := map[string]string{
		"unknown field":      "tokens:\n  - name: keysync\n    token: " + secret + "\n    scopes: [keys]\n",
		"unclosed quote":     "tokens:\n  - name: keysync\n    sha256: \"" + secret + "\n    scopes: [keys]\n",
		"bad indentation":    "tokens:\n  - name: keysync\n   sha256: " + secret + "\n    scopes: [keys]\n",
		"list where string":  "tokens:\n  - name: keysync\n    sha256: [" + secret + "]\n    scopes: [keys]\n",
		"map where list":     "tokens:\n  - name: keysync\n    sha256: " + sha("x") + "\n    scopes: {" + secret + ": 1}\n",
		"tab in indentation": "tokens:\n  - name: keysync\n\tsha256: " + secret + "\n",
		"stray colon":        "tokens:\n  - name: keysync\n    sha256: " + secret + ": x\n    scopes: [keys]\n",
		"unknown top key":    secret + ": 1\ntokens:\n" + tokenEntry("keysync", "tok", "keys"),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tokens.yaml")
			writeTokens(t, path, body)
			_, err := auth.NewScopedAdminProvider(path)
			if err == nil {
				t.Fatal("invalid file accepted")
			}
			if strings.Contains(err.Error(), "SECRET") {
				t.Fatalf("the error quotes the file: %v", err)
			}
		})
	}
}

// TestLoadAuthConfig_ParseErrorsNeverQuoteTheFile: same for auth.yaml.
func TestLoadAuthConfig_ParseErrorsNeverQuoteTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.yaml")
	writeTokens(t, path, "api:\n  mode: api-key\n  keys:\n    - key_hash: \"SECRET-value\n")
	_, err := auth.LoadAuthConfig(path)
	if err == nil {
		t.Fatal("invalid auth.yaml accepted")
	}
	if strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("the error quotes the file: %v", err)
	}
}
