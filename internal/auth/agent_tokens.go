// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

// Signed agent tokens: an agent presents a token that was signed for it,
// with an Ed25519 private key it never holds, and the router checks it with
// the matching public key. The token names the replica, its model, its
// reservation and its country, so an agent cannot declare another tenant's
// reservation or another country: the router refuses any declared value that
// differs from the token's.

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hivenet_router/internal/domain"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jws"
	"github.com/lestrrat-go/jwx/v3/jwt"
)

// Claims of a signed agent token, besides the registered sub, aud, exp, iat.
const (
	AgentClaimModel       = "model"
	AgentClaimReservedFor = "reserved_for"
	AgentClaimCountry     = "country"
)

const (
	// MaxAgentPublicKeys is how many public keys the router accepts at once:
	// the key in use and the next one, during a rotation.
	MaxAgentPublicKeys = 2

	// MaxAgentTokenLifetime bounds how far in the future a token's expiry may
	// be: a token signed by mistake for a long time is refused.
	MaxAgentTokenLifetime = 25 * time.Hour

	// MinAgentTokenRemaining is the least time a token must have left to be
	// accepted, so the session it opens lasts long enough for the agent to
	// renew it (agents re-authenticate 5 minutes before the session ends).
	MinAgentTokenRemaining = 10 * time.Minute

	// agentTokenSkew is the clock difference accepted between the signer
	// and the router, on exp, iat and nbf.
	agentTokenSkew = 2 * time.Minute
)

// Reasons an agent token is refused, the label of
// hivenet_agent_auth_refused_total.
const (
	RefusedMalformed        = "malformed"
	RefusedSignature        = "signature"
	RefusedExpired          = "expired"
	RefusedAudience         = "audience"
	RefusedClaims           = "claims"
	RefusedClaimMismatch    = "claim_mismatch"
	RefusedReplicaMismatch  = "replica_mismatch"
	RefusedDuplicateReplica = "duplicate_replica"
	RefusedRevoked          = "revoked"
	// RefusedMetadata: a valid token, with metadata the router refuses
	// (missing fields, a malformed country or reservation).
	RefusedMetadata = "metadata"
)

// AgentTokenError is a refused agent token, with the reason counted in
// hivenet_agent_auth_refused_total.
type AgentTokenError struct {
	Reason string
	Err    error
}

func (e *AgentTokenError) Error() string { return e.Err.Error() }
func (e *AgentTokenError) Unwrap() error { return e.Err }

func refused(reason, format string, args ...any) error {
	return &AgentTokenError{Reason: reason, Err: fmt.Errorf(format, args...)}
}

// RefusalReason returns the reason of a refused agent token, "" for another
// error.
func RefusalReason(err error) string {
	var te *AgentTokenError
	if errors.As(err, &te) {
		return te.Reason
	}
	return ""
}

// AgentClaims is what a verified agent token says.
type AgentClaims struct {
	Replica     string // sub
	Model       string
	ReservedFor string // "" for a shared replica
	Country     string // "" for an agent without a country
	Expires     time.Time
	KeyID       string // the public key that verified it
}

type agentPublicKey struct {
	id  string
	key ed25519.PublicKey
}

// AgentTokenVerifier checks agent tokens with the public keys of a file.
// The file is re-read on Reload; a file that cannot be used is refused and
// the keys in use stay.
type AgentTokenVerifier struct {
	path     string
	audience string
	now      func() time.Time

	mu   sync.Mutex // serialises Reload
	last []byte
	keys atomic.Pointer[[]agentPublicKey]
}

// NewAgentTokenVerifier reads the public keys file. audience is the name the
// tokens must be issued for (the router pool): a token for another pool is
// refused.
func NewAgentTokenVerifier(path, audience string) (*AgentTokenVerifier, error) {
	if strings.TrimSpace(audience) == "" {
		return nil, errors.New("auth: agent tokens: an audience (the pool name) is required")
	}
	v := &AgentTokenVerifier{path: path, audience: audience, now: time.Now}
	if _, _, err := v.Reload(); err != nil {
		return nil, err
	}
	return v, nil
}

// SetClock replaces the verifier's clock (tests).
func (v *AgentTokenVerifier) SetClock(now func() time.Time) { v.now = now }

// Audience returns the audience tokens must carry.
func (v *AgentTokenVerifier) Audience() string { return v.audience }

// KeyIDs returns the IDs of the keys in use.
func (v *AgentTokenVerifier) KeyIDs() []string {
	keys := v.keys.Load()
	if keys == nil {
		return nil
	}
	ids := make([]string, len(*keys))
	for i, k := range *keys {
		ids[i] = k.id
	}
	return ids
}

// Reload re-reads the public keys file. It reports whether the keys changed,
// and the IDs of the keys that were removed: the sessions their tokens
// opened must end. On error the keys in use stay.
func (v *AgentTokenVerifier) Reload() (changed bool, removed []string, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	raw, err := os.ReadFile(v.path)
	if err != nil {
		return false, nil, fmt.Errorf("auth: agent token public keys %s: %w", v.path, err)
	}
	old := v.keys.Load()
	if old != nil && bytes.Equal(raw, v.last) {
		return false, nil, nil
	}
	keys, err := ParseAgentPublicKeys(raw)
	if err != nil {
		return false, nil, fmt.Errorf("auth: agent token public keys %s: %w", v.path, err)
	}
	if old != nil {
		for _, o := range *old {
			if !hasKey(keys, o.id) {
				removed = append(removed, o.id)
			}
		}
	}
	v.keys.Store(&keys)
	v.last = raw
	return true, removed, nil
}

func hasKey(keys []agentPublicKey, id string) bool {
	for _, k := range keys {
		if k.id == id {
			return true
		}
	}
	return false
}

// ParseAgentPublicKeys parses a public keys file: PEM "PUBLIC KEY" blocks
// (PKIX, as openssl writes them), or one key per line as the base64 of the
// 32 raw bytes (as a Vault transit key exports it). Lines starting with '#'
// are comments. One or two Ed25519 keys, each listed once.
func ParseAgentPublicKeys(raw []byte) ([]agentPublicKey, error) {
	var pubs []ed25519.PublicKey
	if bytes.Contains(raw, []byte(pemBegin)) {
		rest := raw
		for {
			i := bytes.Index(rest, []byte(pemBegin))
			if i < 0 {
				break
			}
			if !onlyComments(rest[:i]) {
				return nil, fmt.Errorf("text before PEM block %d", len(pubs)+1)
			}
			// pem.Decode skips a damaged block and returns the next one: a
			// block must be decoded where it starts, or the file is refused
			// (a damaged key would otherwise count as removed).
			block, after := pem.Decode(rest[i:])
			if block == nil || bytes.Count(rest[i:], []byte(pemBegin))-bytes.Count(after, []byte(pemBegin)) != 1 {
				return nil, fmt.Errorf("PEM block %d is malformed", len(pubs)+1)
			}
			rest = after
			if block.Type != "PUBLIC KEY" {
				return nil, fmt.Errorf("PEM block %q: want PUBLIC KEY (never a private key)", block.Type)
			}
			k, err := x509.ParsePKIXPublicKey(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("public key %d: %w", len(pubs)+1, err)
			}
			ek, ok := k.(ed25519.PublicKey)
			if !ok {
				return nil, fmt.Errorf("public key %d: %T, want Ed25519", len(pubs)+1, k)
			}
			pubs = append(pubs, ek)
		}
		if !onlyComments(rest) {
			return nil, errors.New("text after the last PEM block")
		}
	} else {
		for i, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			b, err := base64.StdEncoding.DecodeString(line)
			if err != nil || len(b) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("line %d: want the base64 of a 32-byte Ed25519 public key, or PEM", i+1)
			}
			pubs = append(pubs, ed25519.PublicKey(b))
		}
	}
	if len(pubs) == 0 {
		return nil, errors.New("no public key")
	}
	if len(pubs) > MaxAgentPublicKeys {
		return nil, fmt.Errorf("%d public keys: at most %d (the key in use and the next one)", len(pubs), MaxAgentPublicKeys)
	}
	keys := make([]agentPublicKey, 0, len(pubs))
	for _, p := range pubs {
		id := AgentKeyID(p)
		if hasKey(keys, id) {
			return nil, fmt.Errorf("public key %s is listed twice", id)
		}
		keys = append(keys, agentPublicKey{id: id, key: p})
	}
	return keys, nil
}

const pemBegin = "-----BEGIN"

// onlyComments reports whether b holds only blank lines and lines starting
// with '#'.
func onlyComments(b []byte) bool {
	for _, line := range strings.Split(string(b), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			return false
		}
	}
	return true
}

// AgentKeyID names a public key in logs: the first 16 hex digits of the
// SHA-256 of its raw bytes.
func AgentKeyID(pub ed25519.PublicKey) string {
	h := sha256.Sum256(pub)
	return hex.EncodeToString(h[:8])
}

// MaxAgentTokenBytes is the longest agent token the router looks at.
const MaxAgentTokenBytes = 8 << 10

// Verify checks a token: an Ed25519 signature by one of the keys in use
// (only alg EdDSA or Ed25519, never HS256 or none), the audience, a subject,
// an expiry no further than MaxAgentTokenLifetime and at least
// MinAgentTokenRemaining away, and the claims' types and values.
func (v *AgentTokenVerifier) Verify(token string) (*AgentClaims, error) {
	keys := v.keys.Load()
	if keys == nil || len(*keys) == 0 {
		return nil, refused(RefusedSignature, "no agent token public key")
	}
	// A real token is a few hundred bytes: a longer one is refused before
	// anything parses it or checks a signature over it.
	if len(token) > MaxAgentTokenBytes {
		return nil, refused(RefusedMalformed, "agent token: longer than %d bytes", MaxAgentTokenBytes)
	}
	compact := []byte(strings.TrimSpace(token))
	if bytes.Count(compact, []byte(".")) != 2 {
		return nil, refused(RefusedMalformed, "agent token: not a compact JWS")
	}
	var keyID string
	for _, k := range *keys {
		for _, alg := range []jwa.SignatureAlgorithm{jwa.EdDSA(), jwa.EdDSAEd25519()} {
			if _, err := jws.VerifyCompactFast(k.key, compact, alg); err == nil {
				keyID = k.id
				break
			}
		}
		if keyID != "" {
			break
		}
	}
	if keyID == "" {
		return nil, refused(RefusedSignature, "agent token: signature not valid for any public key in use (only EdDSA is accepted)")
	}

	tok, err := jwt.Parse(compact, jwt.WithVerify(false), jwt.WithValidate(false))
	if err != nil {
		return nil, refused(RefusedClaims, "agent token: claims: %v", err)
	}
	now := v.now()
	err = jwt.Validate(tok,
		jwt.WithClock(jwt.ClockFunc(func() time.Time { return now })),
		jwt.WithAcceptableSkew(agentTokenSkew),
		jwt.WithRequiredClaim(jwt.ExpirationKey),
		jwt.WithRequiredClaim(jwt.SubjectKey),
		jwt.WithRequiredClaim(jwt.AudienceKey),
	)
	switch {
	case err == nil:
	case errors.Is(err, jwt.TokenExpiredError()):
		return nil, refused(RefusedExpired, "agent token: expired")
	case errors.Is(err, jwt.TokenNotYetValidError()), errors.Is(err, jwt.InvalidIssuedAtError()):
		return nil, refused(RefusedClaims, "agent token: not valid yet")
	default:
		return nil, refused(RefusedClaims, "agent token: %v", err)
	}
	aud, _ := tok.Audience()
	if len(aud) != 1 || aud[0] != v.audience {
		return nil, refused(RefusedAudience, "agent token: audience %q, want %q", strings.Join(aud, ","), v.audience)
	}
	exp, _ := tok.Expiration()
	if exp.Sub(now) > MaxAgentTokenLifetime {
		return nil, refused(RefusedClaims, "agent token: expires in %v, more than %v", exp.Sub(now).Round(time.Minute), MaxAgentTokenLifetime)
	}
	if exp.Sub(now) < MinAgentTokenRemaining {
		return nil, refused(RefusedExpired, "agent token: expires in %v, less than %v: renew it", exp.Sub(now).Round(time.Second), MinAgentTokenRemaining)
	}
	sub, _ := tok.Subject()
	c := &AgentClaims{Replica: sub, Expires: exp, KeyID: keyID}
	for _, f := range []struct {
		name string
		dst  *string
	}{{AgentClaimModel, &c.Model}, {AgentClaimReservedFor, &c.ReservedFor}, {AgentClaimCountry, &c.Country}} {
		if !tok.Has(f.name) {
			continue
		}
		if err := tok.Get(f.name, f.dst); err != nil {
			return nil, refused(RefusedClaims, "agent token: claim %q must be a string", f.name)
		}
		// A claim that is present and empty is a signer's mistake (an empty
		// template variable), not a choice: read as absent, an empty
		// reserved_for would put a replica meant for one client into the
		// shared pool, with no refusal anywhere.
		if *f.dst == "" {
			return nil, refused(RefusedClaims, "agent token: claim %q is present and empty: leave it out, or give it a value", f.name)
		}
	}
	if err := c.check(); err != nil {
		return nil, err
	}
	return c, nil
}

// check validates the claims' values with the rules of the declared ones.
func (c *AgentClaims) check() error {
	switch {
	case !ValidReplicaID(c.Replica):
		return refused(RefusedClaims, "agent token: sub %q must be 1-128 letters, digits, '.', '_', ':' or '-'", c.Replica)
	case c.Model == "":
		return refused(RefusedClaims, "agent token: claim %q is required", AgentClaimModel)
	case c.ReservedFor != "" && !domain.ValidReservation(c.ReservedFor):
		return refused(RefusedClaims, "agent token: %s %q must be 1-64 letters, digits, '.', '_' or '-'", AgentClaimReservedFor, c.ReservedFor)
	case c.Country != "" && !domain.ValidCountry(c.Country):
		return refused(RefusedClaims, "agent token: %s %q must be an upper-case ISO 3166-1 alpha-2 code such as FR", AgentClaimCountry, c.Country)
	}
	return nil
}

// ValidReplicaID reports whether id is a usable replica ID (a token's sub).
func ValidReplicaID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-', r == ':':
		default:
			return false
		}
	}
	return true
}

// MatchDeclared refuses declared metadata that differs from the token: the
// model, the reservation and the country must be exactly the token's (a
// claim the token does not carry must not be declared either).
func (c *AgentClaims) MatchDeclared(model, reservedFor, country string) error {
	for _, f := range []struct{ name, claim, declared string }{
		{AgentClaimModel, c.Model, model},
		{AgentClaimReservedFor, c.ReservedFor, reservedFor},
		{AgentClaimCountry, c.Country, country},
	} {
		if f.claim != f.declared {
			return refused(RefusedClaimMismatch, "declared %s %q differs from the token's %q", f.name, f.declared, f.claim)
		}
	}
	return nil
}

// AgentTokenRequest is what CreateAgentToken signs.
type AgentTokenRequest struct {
	Replica     string
	Audience    string
	Model       string
	ReservedFor string
	Country     string
	TTL         time.Duration
}

// CreateAgentToken signs an agent token with an Ed25519 private key.
func CreateAgentToken(req AgentTokenRequest, key ed25519.PrivateKey, now time.Time) (string, error) {
	c := &AgentClaims{Replica: req.Replica, Model: req.Model, ReservedFor: req.ReservedFor, Country: req.Country}
	if err := c.check(); err != nil {
		return "", err
	}
	if req.Audience == "" {
		return "", errors.New("an audience (the pool name) is required")
	}
	if req.TTL < MinAgentTokenRemaining || req.TTL > MaxAgentTokenLifetime {
		return "", fmt.Errorf("lifetime %v: between %v and %v", req.TTL, MinAgentTokenRemaining, MaxAgentTokenLifetime)
	}
	b := jwt.NewBuilder().
		Subject(req.Replica).
		Audience([]string{req.Audience}).
		IssuedAt(now).
		Expiration(now.Add(req.TTL)).
		Claim(AgentClaimModel, req.Model)
	if req.ReservedFor != "" {
		b = b.Claim(AgentClaimReservedFor, req.ReservedFor)
	}
	if req.Country != "" {
		b = b.Claim(AgentClaimCountry, req.Country)
	}
	tok, err := b.Build()
	if err != nil {
		return "", err
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), key))
	if err != nil {
		return "", err
	}
	return string(signed), nil
}

// ParseAgentPrivateKey reads an Ed25519 private key in PEM (PKCS#8, as
// `openssl genpkey -algorithm ed25519` writes it).
func ParseAgentPrivateKey(raw []byte) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, errors.New("want a PEM PRIVATE KEY block (PKCS#8)")
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	ek, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%T, want Ed25519", k)
	}
	return ek, nil
}

// PeekAgentClaims reads a token's claims WITHOUT verifying its signature,
// for an agent to check its own settings against its token at startup (the
// router verifies it). Never use it to trust a token.
func PeekAgentClaims(token string) (*AgentClaims, error) {
	tok, err := jwt.Parse([]byte(strings.TrimSpace(token)), jwt.WithVerify(false), jwt.WithValidate(false))
	if err != nil {
		return nil, fmt.Errorf("agent token: %w", err)
	}
	c := &AgentClaims{}
	c.Replica, _ = tok.Subject()
	c.Expires, _ = tok.Expiration()
	for _, f := range []struct {
		name string
		dst  *string
	}{{AgentClaimModel, &c.Model}, {AgentClaimReservedFor, &c.ReservedFor}, {AgentClaimCountry, &c.Country}} {
		if tok.Has(f.name) {
			if err := tok.Get(f.name, f.dst); err != nil {
				return nil, fmt.Errorf("agent token: claim %q must be a string", f.name)
			}
		}
	}
	return c, nil
}
