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

// TestAdminTokens_RotationKeepsTheName: during a rotation one name lists its
// token and the one that replaces it. Both are accepted with the same name
// and scopes, so the audit log and the alerts keep the name they know; once
// the old one is dropped only the new one is.
func TestAdminTokens_RotationKeepsTheName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	writeTokens(t, path, "tokens:\n"+
		fmt.Sprintf("  - name: keysync\n    sha256: %s\n    sha256_next: %s\n    scopes: [keys]\n", sha("old-token"), sha("new-token"))+
		tokenEntry("watcher", "watcher-token", "read"))
	p, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"old-token", "new-token"} {
		res, err := adminCall(p, token)
		if err != nil || res.KeyID != "admin-keysync" || !slices.Equal(res.AdminScopes, []string{"keys"}) {
			t.Fatalf("%s: %+v, %v; want admin-keysync with scope keys", token, res, err)
		}
	}
	if n := p.Count(); n != 2 {
		t.Fatalf("Count = %d, want 2 names (a rotation in progress is one token)", n)
	}

	// The rotation ends: the new token becomes the only one.
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "new-token", "keys")+tokenEntry("watcher", "watcher-token", "read"))
	if changed, err := p.Reload(); err != nil || !changed {
		t.Fatalf("Reload: %v, %v", changed, err)
	}
	if _, err := adminCall(p, "old-token"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("the replaced token after the rotation: %v, want refused", err)
	}
	if res, err := adminCall(p, "new-token"); err != nil || res.KeyID != "admin-keysync" {
		t.Fatalf("the new token after the rotation: %+v, %v", res, err)
	}

	// A next token that is already in the file, under any name, is refused.
	for name, body := range map[string]string{
		"same as its own": fmt.Sprintf("tokens:\n  - name: a\n    sha256: %s\n    sha256_next: %s\n    scopes: [keys]\n", sha("x"), sha("x")),
		"another name's":  "tokens:\n" + tokenEntry("a", "x", "keys") + fmt.Sprintf("  - name: b\n    sha256: %s\n    sha256_next: %s\n    scopes: [read]\n", sha("y"), sha("x")),
		"not a hash":      fmt.Sprintf("tokens:\n  - name: a\n    sha256: %s\n    sha256_next: new-token-in-clear\n    scopes: [keys]\n", sha("x")),
	} {
		writeTokens(t, path, body)
		if _, err := p.Reload(); err == nil {
			t.Errorf("%s: accepted, want refused", name)
		} else if strings.Contains(err.Error(), "new-token-in-clear") {
			t.Errorf("%s: the error quotes the file: %v", name, err)
		}
	}
	if res, err := adminCall(p, "new-token"); err != nil || res.KeyID != "admin-keysync" {
		t.Fatalf("after refused files the tokens in use must stay: %+v, %v", res, err)
	}
}

// TestAdminTokens_ValidationErrorsNeverQuoteTheFile: a value that is not
// valid is named by its position, never written out: a token put in the
// wrong field by mistake must not end in the log at every reload.
func TestAdminTokens_ValidationErrorsNeverQuoteTheFile(t *testing.T) {
	const secret = "sk-admin-token-written-in-the-wrong-field-0123456789abcdefghijklmnopqrstuvwxyz"
	path := filepath.Join(t.TempDir(), "tokens.yaml")
	for name, body := range map[string]string{
		"name":  fmt.Sprintf("tokens:\n  - name: %s\n    sha256: %s\n    scopes: [keys]\n", secret, sha("x")),
		"scope": fmt.Sprintf("tokens:\n  - name: a\n    sha256: %s\n    scopes: [%s]\n", sha("x"), secret),
		"hash":  fmt.Sprintf("tokens:\n  - name: a\n    sha256: %s\n    scopes: [keys]\n", secret),
	} {
		writeTokens(t, path, body)
		_, err := auth.NewScopedAdminProvider(path)
		if err == nil {
			t.Errorf("%s: accepted", name)
		} else if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error quotes the value: %v", name, err)
		} else if !strings.Contains(err.Error(), "tokens[0]") {
			t.Errorf("%s: the error does not say where: %v", name, err)
		}
	}
}

// TestAdminTokens_Status: what a router holds of its file can be read: the
// number of names, a digest that is the same for the same file, when it was
// last read, and the reads that failed.
func TestAdminTokens_Status(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.yaml")
	body := "tokens:\n" + tokenEntry("keysync", "k", "keys") + tokenEntry("watcher", "w", "read")
	writeTokens(t, path, body)
	p, err := auth.NewScopedAdminProvider(path)
	if err != nil {
		t.Fatal(err)
	}
	first := p.Status()
	if first.Names != 2 || len(first.Digest) != 12 || first.LastRead.IsZero() || first.Failures != 0 {
		t.Fatalf("status after the first load: %+v", first)
	}
	// Another router with the same file shows the same digest.
	other := filepath.Join(dir, "copy.yaml")
	writeTokens(t, other, body)
	if q, err := auth.NewScopedAdminProvider(other); err != nil || q.Status().Digest != first.Digest {
		t.Fatalf("the same file gives another digest: %v", err)
	}

	// An unchanged file: read again, nothing changes but the time.
	if changed, err := p.Reload(); err != nil || changed {
		t.Fatalf("Reload of an unchanged file: %v, %v", changed, err)
	}
	if st := p.Status(); st.Digest != first.Digest || st.LastRead.Before(first.LastRead) || st.Failures != 0 {
		t.Fatalf("status after an unchanged read: %+v", st)
	}

	// A file that is refused, then one that is gone: counted, the tokens and
	// the digest in use stay, and the time of the last good read stops.
	good := p.Status().LastRead
	writeTokens(t, path, "tokens: []\n")
	if _, err := p.Reload(); err == nil {
		t.Fatal("an empty token list was accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reload(); err == nil {
		t.Fatal("a missing file was accepted")
	}
	if st := p.Status(); st.Failures != 2 || st.Digest != first.Digest || st.Names != 2 || !st.LastRead.Equal(good) {
		t.Fatalf("status after two failed reads: %+v (last good read %v)", st, good)
	}

	// A changed file: another digest.
	writeTokens(t, path, "tokens:\n"+tokenEntry("keysync", "k", "keys"))
	if changed, err := p.Reload(); err != nil || !changed {
		t.Fatalf("Reload: %v, %v", changed, err)
	}
	if st := p.Status(); st.Names != 1 || st.Digest == first.Digest {
		t.Fatalf("status after a change: %+v", st)
	}
}
