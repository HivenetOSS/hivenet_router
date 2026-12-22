// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/goccy/go-yaml"
)

// Admin scopes: what an admin token may do. Each admin route belongs to one
// scope (api.AdminRouteScope); a token reaches only the routes of its scopes.
const (
	ScopeKeys   = "keys"   // the API keys
	ScopeRead   = "read"   // health, routing table, registration feed, models
	ScopePolicy = "policy" // the routing policies
	ScopeMap    = "map"    // the sibling map
	ScopeRelay  = "relay"  // the demand feed
	ScopeOps    = "ops"    // storage, metric reset
	ScopeAll    = "all"    // every admin route
)

// AdminScopes lists every scope, sorted.
func AdminScopes() []string {
	s := []string{ScopeKeys, ScopeRead, ScopePolicy, ScopeMap, ScopeRelay, ScopeOps, ScopeAll}
	sort.Strings(s)
	return s
}

// AdminTokensFile is the admin tokens file: each token's name, the SHA-256
// of the token (never the token) and its scopes.
//
//	tokens:
//	  - name: keysync
//	    sha256: <the 64 hex digits of the token's SHA-256>
//	    scopes: [keys]
type AdminTokensFile struct {
	Tokens []AdminTokenEntry `yaml:"tokens"`
}

// AdminTokenEntry is one admin token of the file.
type AdminTokenEntry struct {
	Name   string   `yaml:"name"`
	SHA256 string   `yaml:"sha256"`
	Scopes []string `yaml:"scopes"`
}

type adminToken struct {
	keyID  string
	scopes []string
}

// ScopedAdminProvider authenticates admin calls with the tokens of an admin
// tokens file. The result carries the token's scopes (AuthResult.AdminScopes)
// and its name as key ID ("admin-" + name), for the audit log. Reload re-reads
// the file, so a token can be added or removed without a restart.
type ScopedAdminProvider struct {
	path string

	mu     sync.Mutex // serializes Reload
	last   []byte
	tokens atomic.Pointer[map[string]adminToken] // SHA-256 hex → token
}

// NewScopedAdminProvider loads the admin tokens file at path.
func NewScopedAdminProvider(path string) (*ScopedAdminProvider, error) {
	p := &ScopedAdminProvider{path: path}
	if _, err := p.Reload(); err != nil {
		return nil, err
	}
	return p, nil
}

// Reload re-reads the file and, if it changed and is valid, switches to its
// tokens. An invalid file is refused and the previous tokens stay in use.
// Returns whether the tokens changed.
func (p *ScopedAdminProvider) Reload() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	raw, err := os.ReadFile(p.path)
	if err != nil {
		return false, fmt.Errorf("auth: admin tokens file: %w", err)
	}
	if p.tokens.Load() != nil && bytes.Equal(raw, p.last) {
		return false, nil
	}
	tokens, err := parseAdminTokens(raw)
	if err != nil {
		return false, err
	}
	p.tokens.Store(&tokens)
	p.last = raw
	return true, nil
}

// Count returns how many tokens are in use.
func (p *ScopedAdminProvider) Count() int {
	if t := p.tokens.Load(); t != nil {
		return len(*t)
	}
	return 0
}

// parseAdminTokens parses and checks an admin tokens file: at least one
// token; each with a unique name (a safe identifier), a unique SHA-256 (64
// lowercase hex digits) and at least one known scope.
func parseAdminTokens(raw []byte) (map[string]adminToken, error) {
	var f AdminTokensFile
	if err := yaml.UnmarshalWithOptions(raw, &f, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("auth: admin tokens file: %s", yamlErrorAt(err))
	}
	if len(f.Tokens) == 0 {
		return nil, errors.New("auth: admin tokens file: no token")
	}
	known := AdminScopes()
	out := make(map[string]adminToken, len(f.Tokens))
	names := make(map[string]bool, len(f.Tokens))
	for i, t := range f.Tokens {
		label := fmt.Sprintf("admin tokens file: tokens[%d]", i)
		if !validTokenName(t.Name) {
			return nil, fmt.Errorf("auth: %s: name %q must be 1 to 64 letters, digits, '.', '_' or '-'", label, t.Name)
		}
		if names[t.Name] {
			return nil, fmt.Errorf("auth: %s: name %q is used twice", label, t.Name)
		}
		names[t.Name] = true
		if !isSHA256Hex(t.SHA256) {
			return nil, fmt.Errorf("auth: %s (%s): sha256 must be the 64 lowercase hex digits of the token's SHA-256, never the token", label, t.Name)
		}
		if _, dup := out[t.SHA256]; dup {
			return nil, fmt.Errorf("auth: %s (%s): the same token is listed twice", label, t.Name)
		}
		if len(t.Scopes) == 0 {
			return nil, fmt.Errorf("auth: %s (%s): no scope", label, t.Name)
		}
		scopes := make([]string, 0, len(t.Scopes))
		for _, s := range t.Scopes {
			if !slices.Contains(known, s) {
				return nil, fmt.Errorf("auth: %s (%s): unknown scope %q (known: %s)", label, t.Name, s, strings.Join(known, ", "))
			}
			if !slices.Contains(scopes, s) {
				scopes = append(scopes, s)
			}
		}
		sort.Strings(scopes)
		out[t.SHA256] = adminToken{keyID: adminKeyIDPrefix + t.Name, scopes: scopes}
	}
	return out, nil
}

// validTokenName reports whether name is 1 to 64 ASCII letters, digits, '.',
// '_' or '-': it is the key ID in the audit log ("admin-" + name).
func validTokenName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for _, c := range name {
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func isSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// Authenticate hashes the bearer token and looks it up in the tokens file.
func (p *ScopedAdminProvider) Authenticate(r *http.Request) (*AuthResult, error) {
	token := extractBearerToken(r)
	if token == "" {
		return nil, ErrMissingCredentials
	}
	h := sha256.Sum256([]byte(token))
	tokens := p.tokens.Load()
	if tokens == nil {
		return nil, ErrInvalidCredentials
	}
	t, ok := (*tokens)[hex.EncodeToString(h[:])]
	if !ok {
		return nil, ErrInvalidCredentials
	}
	return &AuthResult{TenantID: AdminTenantID, KeyID: t.keyID, AdminScopes: slices.Clone(t.scopes)}, nil
}

// yamlErrorAt describes a YAML parse error by its kind and position only.
// The parser's own message quotes the file (its lines, or a key's name),
// which may hold a token written in clear by mistake, and the error is
// logged at every reload.
func yamlErrorAt(err error) string {
	kind := "not valid YAML"
	var (
		unknown *yaml.UnknownFieldError
		dup     *yaml.DuplicateKeyError
		typ     *yaml.TypeError
		syn     *yaml.SyntaxError
	)
	switch {
	case errors.As(err, &unknown):
		kind = "unknown field"
	case errors.As(err, &dup):
		kind = "duplicate key"
	case errors.As(err, &typ):
		kind = "wrong type"
	case errors.As(err, &syn):
		kind = "YAML syntax error"
	}
	var ye yaml.Error
	if errors.As(err, &ye) {
		if tk := ye.GetToken(); tk != nil && tk.Position != nil {
			return fmt.Sprintf("%s at line %d, column %d", kind, tk.Position.Line, tk.Position.Column)
		}
	}
	return kind
}
