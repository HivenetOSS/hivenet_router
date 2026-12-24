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
	"time"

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
//	    sha256_next: <the same for the token that replaces it, during a rotation>
//	    scopes: [keys]
type AdminTokensFile struct {
	Tokens []AdminTokenEntry `yaml:"tokens"`
}

// AdminTokenEntry is one admin token of the file. SHA256Next is optional: the
// token that replaces this one. While both are listed both are accepted,
// under the same name and scopes, so a rotation does not change the name the
// audit log and the alerts know.
type AdminTokenEntry struct {
	Name       string   `yaml:"name"`
	SHA256     string   `yaml:"sha256"`
	SHA256Next string   `yaml:"sha256_next"`
	Scopes     []string `yaml:"scopes"`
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
	status atomic.Pointer[AdminTokensStatus]
	failed atomic.Uint64
}

// AdminTokensStatus is what a router holds of its admin tokens file, for the
// metrics: without it a file that one router of a site did not pick up (a
// removed token that it still accepts) cannot be seen from outside.
type AdminTokensStatus struct {
	// Names is how many tokens (names) are in use.
	Names int
	// Digest is the first 12 hex digits of the SHA-256 of the file in use.
	// The file holds no secret (hashes only). Routers that hold the same
	// file show the same digest.
	Digest string
	// LastRead is when the file was last read and found valid (changed or
	// not). It stops moving while the file cannot be read or is refused.
	LastRead time.Time
	// Failures counts the reads that failed or found a file that is not
	// valid: the tokens in use then stayed.
	Failures uint64
}

// Status returns what the provider holds of its file.
func (p *ScopedAdminProvider) Status() AdminTokensStatus {
	st := AdminTokensStatus{Failures: p.failed.Load()}
	if s := p.status.Load(); s != nil {
		st.Names, st.Digest, st.LastRead = s.Names, s.Digest, s.LastRead
	}
	return st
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
		p.failed.Add(1)
		return false, fmt.Errorf("auth: admin tokens file: %w", err)
	}
	if p.tokens.Load() != nil && bytes.Equal(raw, p.last) {
		if s := p.status.Load(); s != nil {
			p.status.Store(&AdminTokensStatus{Names: s.Names, Digest: s.Digest, LastRead: time.Now()})
		}
		return false, nil
	}
	tokens, names, err := parseAdminTokens(raw)
	if err != nil {
		p.failed.Add(1)
		return false, err
	}
	p.tokens.Store(&tokens)
	p.last = raw
	sum := sha256.Sum256(raw)
	p.status.Store(&AdminTokensStatus{Names: names, Digest: hex.EncodeToString(sum[:6]), LastRead: time.Now()})
	return true, nil
}

// Count returns how many tokens (names) are in use.
func (p *ScopedAdminProvider) Count() int { return p.Status().Names }

// parseAdminTokens parses and checks an admin tokens file: at least one
// token; each with a unique name (a safe identifier), a SHA-256 (64
// lowercase hex digits) listed once in the file, optionally the SHA-256 of
// the token that replaces it, and at least one known scope. It returns the
// tokens by SHA-256 and how many names there are. Its errors give the
// position of what is wrong, and a name only once it was checked: never a
// value as written, which may be a token put there in clear by mistake.
func parseAdminTokens(raw []byte) (map[string]adminToken, int, error) {
	var f AdminTokensFile
	if err := yaml.UnmarshalWithOptions(raw, &f, yaml.Strict()); err != nil {
		return nil, 0, fmt.Errorf("auth: admin tokens file: %s", yamlErrorAt(err))
	}
	if len(f.Tokens) == 0 {
		return nil, 0, errors.New("auth: admin tokens file: no token")
	}
	known := AdminScopes()
	out := make(map[string]adminToken, len(f.Tokens))
	names := make(map[string]bool, len(f.Tokens))
	for i, t := range f.Tokens {
		label := fmt.Sprintf("admin tokens file: tokens[%d]", i)
		if !validTokenName(t.Name) {
			return nil, 0, fmt.Errorf("auth: %s: name must be 1 to 64 letters, digits, '.', '_' or '-'", label)
		}
		if names[t.Name] {
			return nil, 0, fmt.Errorf("auth: %s (%s): this name is used twice", label, t.Name)
		}
		names[t.Name] = true
		if len(t.Scopes) == 0 {
			return nil, 0, fmt.Errorf("auth: %s (%s): no scope", label, t.Name)
		}
		scopes := make([]string, 0, len(t.Scopes))
		for k, s := range t.Scopes {
			if !slices.Contains(known, s) {
				return nil, 0, fmt.Errorf("auth: %s (%s): scopes[%d] is not a known scope (known: %s)", label, t.Name, k, strings.Join(known, ", "))
			}
			if !slices.Contains(scopes, s) {
				scopes = append(scopes, s)
			}
		}
		sort.Strings(scopes)
		token := adminToken{keyID: adminKeyIDPrefix + t.Name, scopes: scopes}
		for _, h := range []struct{ field, sum string }{{"sha256", t.SHA256}, {"sha256_next", t.SHA256Next}} {
			if h.field == "sha256_next" && h.sum == "" {
				continue // no rotation in progress
			}
			if !isSHA256Hex(h.sum) {
				return nil, 0, fmt.Errorf("auth: %s (%s): %s must be the 64 lowercase hex digits of the token's SHA-256, never the token", label, t.Name, h.field)
			}
			if _, dup := out[h.sum]; dup {
				return nil, 0, fmt.Errorf("auth: %s (%s): %s lists a token that is already in the file", label, t.Name, h.field)
			}
			out[h.sum] = token
		}
	}
	return out, len(names), nil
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
