// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwt"
	"github.com/libp2p/go-libp2p/core/peer"

	"hivenet_router/internal/auth"
	pb "hivenet_router/proto"
	"hivenet_router/test/testutil"
)

const pool = "pool-a"

func acmeReq() auth.AgentTokenRequest {
	return auth.AgentTokenRequest{Replica: "acme-0", Audience: pool, Model: "m", ReservedFor: "acme", Country: "FR"}
}

func verifierWith(t *testing.T, keys ...testutil.AgentSigningKey) (*auth.AgentTokenVerifier, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "agent-keys.pem")
	testutil.WritePublicKeys(t, path, keys...)
	v, err := auth.NewAgentTokenVerifier(path, pool)
	if err != nil {
		t.Fatal(err)
	}
	return v, path
}

// signClaims signs arbitrary claims with alg and key, to build tokens that
// CreateAgentToken would refuse to make.
func signClaims(t *testing.T, alg jwa.SignatureAlgorithm, key any, claims map[string]any) string {
	t.Helper()
	b := jwt.NewBuilder()
	for k, v := range claims {
		b = b.Claim(k, v)
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	s, err := jwt.Sign(tok, jwt.WithKey(alg, key))
	if err != nil {
		t.Fatal(err)
	}
	return string(s)
}

func baseClaims() map[string]any {
	now := time.Now()
	return map[string]any{"sub": "acme-0", "aud": []string{pool}, "iat": now, "exp": now.Add(24 * time.Hour), "model": "m", "reserved_for": "acme", "country": "FR"}
}

// TestAgentTokens_VerifyGivesTheClaims: a token signed with a key in use
// gives its replica, model, reservation, country, expiry and key.
func TestAgentTokens_VerifyGivesTheClaims(t *testing.T) {
	k := testutil.NewAgentSigningKey(t)
	v, _ := verifierWith(t, k)
	c, err := v.Verify(k.Sign(t, acmeReq()))
	if err != nil {
		t.Fatal(err)
	}
	if c.Replica != "acme-0" || c.Model != "m" || c.ReservedFor != "acme" || c.Country != "FR" || c.KeyID != auth.AgentKeyID(k.Public) {
		t.Fatalf("claims %+v", c)
	}
	if left := time.Until(c.Expires); left < 23*time.Hour || left > 24*time.Hour {
		t.Fatalf("expires in %v, want about 24h", left)
	}
	// A shared replica without a country: both claims empty.
	c, err = v.Verify(k.Sign(t, auth.AgentTokenRequest{Replica: "shared-0", Audience: pool, Model: "m"}))
	if err != nil || c.ReservedFor != "" || c.Country != "" {
		t.Fatalf("shared token: %+v, %v", c, err)
	}
}

// TestAgentTokens_Refused: every token the router must refuse, with the
// reason counted in hivenet_agent_auth_refused_total.
func TestAgentTokens_Refused(t *testing.T) {
	k := testutil.NewAgentSigningKey(t)
	other := testutil.NewAgentSigningKey(t)
	v, _ := verifierWith(t, k)
	good := k.Sign(t, acmeReq())
	parts := strings.Split(good, ".")

	// The payload of acme's token rewritten to another reservation, the
	// signature kept.
	var payload map[string]any
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	_ = json.Unmarshal(raw, &payload)
	payload["reserved_for"] = "beta"
	forged, _ := json.Marshal(payload)
	tampered := parts[0] + "." + base64.RawURLEncoding.EncodeToString(forged) + "." + parts[2]

	// alg none: the same claims without a signature.
	noneHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	unsigned := noneHdr + "." + parts[1] + "."

	with := func(edit func(map[string]any)) map[string]any {
		c := baseClaims()
		edit(c)
		return c
	}
	now := time.Now()
	cases := []struct {
		name, token, reason string
	}{
		{"modified payload", tampered, auth.RefusedSignature},
		{"another key", other.Sign(t, acmeReq()), auth.RefusedSignature},
		{"HS256 with the public key as secret", signClaims(t, jwa.HS256(), []byte(k.Public), baseClaims()), auth.RefusedSignature},
		{"HS256 with a shared secret", signClaims(t, jwa.HS256(), []byte(strings.Repeat("s", 40)), baseClaims()), auth.RefusedSignature},
		{"alg none", unsigned, auth.RefusedSignature},
		{"not a JWS", "abc", auth.RefusedMalformed},
		{"expired", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["exp"] = now.Add(-5 * time.Minute) })), auth.RefusedExpired},
		{"expires too soon", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["exp"] = now.Add(5 * time.Minute) })), auth.RefusedExpired},
		{"lives too long", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["exp"] = now.Add(48 * time.Hour) })), auth.RefusedClaims},
		{"no expiry", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { delete(c, "exp") })), auth.RefusedClaims},
		{"not valid yet", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["nbf"] = now.Add(10 * time.Minute) })), auth.RefusedClaims},
		{"another pool", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["aud"] = []string{"pool-b"} })), auth.RefusedAudience},
		{"two audiences", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["aud"] = []string{pool, "pool-b"} })), auth.RefusedAudience},
		{"no audience", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { delete(c, "aud") })), auth.RefusedClaims},
		{"no subject", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { delete(c, "sub") })), auth.RefusedClaims},
		{"bad subject", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["sub"] = "a b" })), auth.RefusedClaims},
		{"no model", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { delete(c, "model") })), auth.RefusedClaims},
		{"reservation not a string", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["reserved_for"] = []string{"acme"} })), auth.RefusedClaims},
		{"bad reservation", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["reserved_for"] = "ac me" })), auth.RefusedClaims},
		{"bad country", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["country"] = "fr" })), auth.RefusedClaims},
		// Present and empty is a signer's mistake, not "no reservation": read as
		// absent it would put a dedicated replica into the shared pool.
		{"empty reservation", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["reserved_for"] = "" })), auth.RefusedClaims},
		{"empty country", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["country"] = "" })), auth.RefusedClaims},
		{"empty model", signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["model"] = "" })), auth.RefusedClaims},
		// Refused before anything parses it, however it is signed.
		{"too long", good + strings.Repeat("A", auth.MaxAgentTokenBytes), auth.RefusedMalformed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := v.Verify(c.token)
			if err == nil {
				t.Fatal("accepted")
			}
			if got := auth.RefusalReason(err); got != c.reason {
				t.Fatalf("reason %q (%v), want %q", got, err, c.reason)
			}
		})
	}
	// A small clock difference with the signer is accepted.
	skewed := signClaims(t, jwa.EdDSA(), k.Private, with(func(c map[string]any) { c["iat"] = now.Add(time.Minute) }))
	if _, err := v.Verify(skewed); err != nil {
		t.Fatalf("iat 1 minute ahead: %v", err)
	}
}

// TestAgentTokens_MatchDeclared: the declared model, reservation and country
// must be the token's; a claim the token lacks must not be declared.
func TestAgentTokens_MatchDeclared(t *testing.T) {
	c := &auth.AgentClaims{Model: "m", ReservedFor: "acme", Country: "FR"}
	if err := c.MatchDeclared("m", "acme", "FR"); err != nil {
		t.Fatal(err)
	}
	for _, d := range [][3]string{{"m2", "acme", "FR"}, {"m", "beta", "FR"}, {"m", "", "FR"}, {"m", "acme", "DE"}, {"m", "acme", ""}} {
		err := c.MatchDeclared(d[0], d[1], d[2])
		if auth.RefusalReason(err) != auth.RefusedClaimMismatch {
			t.Errorf("declared %v: %v, want claim_mismatch", d, err)
		}
	}
	shared := &auth.AgentClaims{Model: "m"}
	if err := shared.MatchDeclared("m", "acme", ""); auth.RefusalReason(err) != auth.RefusedClaimMismatch {
		t.Errorf("a shared replica's token declaring a reservation: %v", err)
	}
	if err := shared.MatchDeclared("m", "", "FR"); auth.RefusalReason(err) != auth.RefusedClaimMismatch {
		t.Errorf("a token without a country declaring one: %v", err)
	}
}

// TestAgentTokens_Rotation: with the next key added, tokens of both keys are
// accepted; with the old key removed, its tokens are refused, and Reload
// names it so its sessions can end. A file that cannot be used keeps the
// keys in use.
func TestAgentTokens_Rotation(t *testing.T) {
	cur, next := testutil.NewAgentSigningKey(t), testutil.NewAgentSigningKey(t)
	v, path := verifierWith(t, cur)
	oldTok, newTok := cur.Sign(t, acmeReq()), next.Sign(t, acmeReq())
	if _, err := v.Verify(newTok); err == nil {
		t.Fatal("token of a key not yet in the file accepted")
	}
	testutil.WritePublicKeys(t, path, cur, next)
	if changed, removed, err := v.Reload(); err != nil || !changed || len(removed) != 0 {
		t.Fatalf("add the next key: changed %v removed %v err %v", changed, removed, err)
	}
	for _, tok := range []string{oldTok, newTok} {
		if _, err := v.Verify(tok); err != nil {
			t.Fatalf("during the rotation: %v", err)
		}
	}
	testutil.WritePublicKeys(t, path, next)
	_, removed, err := v.Reload()
	if err != nil || !slices.Equal(removed, []string{auth.AgentKeyID(cur.Public)}) {
		t.Fatalf("drop the old key: removed %v err %v", removed, err)
	}
	if _, err := v.Verify(oldTok); auth.RefusalReason(err) != auth.RefusedSignature {
		t.Fatalf("token of the removed key: %v", err)
	}
	// One of the two keys damaged: refused, and no key counts as removed.
	testutil.WritePublicKeys(t, path, cur, next)
	if _, _, err := v.Reload(); err != nil {
		t.Fatal(err)
	}
	testutil.WriteFileAtomic(t, path, append(damagedPEM(cur.PublicPEM(t)), next.PublicPEM(t)...))
	if _, removed, err := v.Reload(); err == nil || len(removed) != 0 {
		t.Fatalf("file with a damaged key: removed %v err %v", removed, err)
	}
	if _, err := v.Verify(oldTok); err != nil {
		t.Fatalf("the damaged key's tokens refused: %v", err)
	}
	testutil.WritePublicKeys(t, path, next)
	if _, _, err := v.Reload(); err != nil {
		t.Fatal(err)
	}
	// Broken file: refused, the keys in use stay.
	testutil.WriteFileAtomic(t, path, []byte("not a key\n"))
	if _, _, err := v.Reload(); err == nil {
		t.Fatal("broken file accepted")
	}
	if _, err := v.Verify(newTok); err != nil {
		t.Fatalf("keys in use after a refused reload: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, _, err := v.Reload(); err == nil {
		t.Fatal("missing file accepted")
	}
	if _, err := v.Verify(newTok); err != nil {
		t.Fatalf("keys in use after the file was deleted: %v", err)
	}
}

// TestAgentTokens_KeysFile: the file formats accepted, and the files refused.
func TestAgentTokens_KeysFile(t *testing.T) {
	a, b, c := testutil.NewAgentSigningKey(t), testutil.NewAgentSigningKey(t), testutil.NewAgentSigningKey(t)
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	rsaDER, _ := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	rsaPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: rsaDER})
	b64 := func(k testutil.AgentSigningKey) string { return base64.StdEncoding.EncodeToString(k.Public) }

	good := map[string][]byte{
		"one PEM":            a.PublicPEM(t),
		"two PEM":            append(a.PublicPEM(t), b.PublicPEM(t)...),
		"base64 lines (raw)": []byte("# current\n" + b64(a) + "\n\n# next\n" + b64(b) + "\n"),
		"PEM with comments":  []byte("# current\n" + string(a.PublicPEM(t)) + "\n# next\n" + string(b.PublicPEM(t)) + "# end\n"),
	}
	for name, body := range good {
		if _, err := auth.ParseAgentPublicKeys(body); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := map[string][]byte{
		"empty":         nil,
		"three keys":    append(append(a.PublicPEM(t), b.PublicPEM(t)...), c.PublicPEM(t)...),
		"same key ×2":   append(a.PublicPEM(t), a.PublicPEM(t)...),
		"a private key": a.PrivatePEM(t),
		"an RSA key":    rsaPEM,
		"bad base64":    []byte("not-base64!\n"),
		"wrong length":  []byte(base64.StdEncoding.EncodeToString([]byte("short")) + "\n"),
		"text after":    append(a.PublicPEM(t), []byte("junk")...),
		"text before":   append([]byte("junk\n"), a.PublicPEM(t)...),
		// pem.Decode would skip the damaged block and return the next one.
		"a damaged PEM block, then a good one": append(damagedPEM(a.PublicPEM(t)), b.PublicPEM(t)...),
		"a good PEM block, then a damaged one": append(a.PublicPEM(t), damagedPEM(b.PublicPEM(t))...),
	}
	for name, body := range bad {
		if _, err := auth.ParseAgentPublicKeys(body); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	path := filepath.Join(t.TempDir(), "k.pem")
	testutil.WritePublicKeys(t, path, a)
	if _, err := auth.NewAgentTokenVerifier(path, ""); err == nil {
		t.Error("verifier without an audience accepted")
	}
}

// TestCreateAgentToken_Checks: token create refuses what the router would
// refuse.
func TestCreateAgentToken_Checks(t *testing.T) {
	k := testutil.NewAgentSigningKey(t)
	for name, edit := range map[string]func(*auth.AgentTokenRequest){
		"no replica":      func(r *auth.AgentTokenRequest) { r.Replica = "" },
		"no audience":     func(r *auth.AgentTokenRequest) { r.Audience = "" },
		"no model":        func(r *auth.AgentTokenRequest) { r.Model = "" },
		"lower country":   func(r *auth.AgentTokenRequest) { r.Country = "fr" },
		"bad reservation": func(r *auth.AgentTokenRequest) { r.ReservedFor = "a/b" },
		"ttl too short":   func(r *auth.AgentTokenRequest) { r.TTL = time.Minute },
		"ttl too long":    func(r *auth.AgentTokenRequest) { r.TTL = 72 * time.Hour },
	} {
		req := acmeReq()
		req.TTL = 24 * time.Hour
		edit(&req)
		if _, err := auth.CreateAgentToken(req, k.Private, time.Now()); err == nil {
			t.Errorf("%s: token created", name)
		}
	}
	priv, err := auth.ParseAgentPrivateKey(k.PrivatePEM(t))
	if err != nil || !priv.Equal(k.Private) {
		t.Fatalf("ParseAgentPrivateKey: %v", err)
	}
	if _, err := auth.ParseAgentPrivateKey(k.PublicPEM(t)); err == nil {
		t.Error("a public key parsed as private")
	}
	c, err := auth.PeekAgentClaims(k.Sign(t, acmeReq()))
	if err != nil || c.Replica != "acme-0" || c.ReservedFor != "acme" || c.Country != "FR" || c.Model != "m" {
		t.Fatalf("PeekAgentClaims: %+v %v", c, err)
	}
}

// TestSignedSessions: a session never outlives its token, and removing a
// key ends the sessions its tokens opened, giving the peers to disconnect.
func TestSignedSessions(t *testing.T) {
	m := auth.NewSessionManager(time.Hour)
	m.SetAgentKeys([]string{"k1", "k2"})
	meta := &pb.AgentMetadata{Model: "m"}
	open := func(replica, key string, exp time.Duration) (string, time.Duration) {
		t.Helper()
		tok, ttl, err := m.CreateSignedSession(replica, meta, auth.SignedSession{Replica: replica, KeyID: key, Expires: time.Now().Add(exp)})
		if err != nil {
			t.Fatal(err)
		}
		return tok, ttl
	}
	if _, ttl := open("a", "k1", 20*time.Minute); ttl > 20*time.Minute || ttl < 19*time.Minute {
		t.Fatalf("session TTL %v, want the token's 20m", ttl)
	}
	if _, ttl := open("b", "k1", 24*time.Hour); ttl != time.Hour {
		t.Fatalf("session TTL %v, want the configured 1h", ttl)
	}
	t1, _ := open("c", "k1", 24*time.Hour)
	t2, _ := open("d", "k2", 24*time.Hour)
	legacy := m.CreateSession("e", meta)
	p1 := peer.ID("peer-c")
	if !m.LinkPeerID(t1, p1) {
		t.Fatal("link")
	}
	peers := m.SetAgentKeys([]string{"k2"})
	if !slices.Equal(peers, []peer.ID{p1}) {
		t.Fatalf("revoked peers %v, want [peer-c] (unlinked sessions end too, without a peer)", peers)
	}
	if _, ok := m.ValidateSession(t1); ok {
		t.Fatal("session of a removed key still valid")
	}
	for _, tok := range []string{t2, legacy} {
		if _, ok := m.ValidateSession(tok); !ok {
			t.Fatal("session of another key, or of the JWT secret, ended")
		}
	}
}

// TestSignedSessions_KeyRemovedDuringAuthentication: a token verified with a
// key that is removed before its session is opened gets no session, so a
// removal leaves no session of that key, whatever the interleaving.
func TestSignedSessions_KeyRemovedDuringAuthentication(t *testing.T) {
	m := auth.NewSessionManager(time.Hour)
	meta := &pb.AgentMetadata{Model: "m"}
	signed := auth.SignedSession{Replica: "a", KeyID: "k1", Expires: time.Now().Add(time.Hour)}
	if _, _, err := m.CreateSignedSession("a", meta, signed); !errors.Is(err, auth.ErrAgentKeyRemoved) {
		t.Fatalf("session opened before any key is in use: %v", err)
	}
	m.SetAgentKeys([]string{"k1"})
	// The token was verified with k1; k1 is removed; then the session opens.
	m.SetAgentKeys([]string{"k2"})
	if _, _, err := m.CreateSignedSession("a", meta, signed); !errors.Is(err, auth.ErrAgentKeyRemoved) {
		t.Fatalf("session opened with a removed key: %v", err)
	}

	// Concurrently: whatever the order, no session of k1 survives its removal.
	for i := 0; i < 200; i++ {
		m.SetAgentKeys([]string{"k1"})
		var tok string
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); tok, _, _ = m.CreateSignedSession("a", meta, signed) }()
		go func() { defer wg.Done(); m.SetAgentKeys([]string{"k2"}) }()
		wg.Wait()
		if tok != "" {
			if _, ok := m.ValidateSession(tok); ok {
				t.Fatalf("round %d: a session of the removed key survived", i)
			}
		}
	}
}

// TestSignedSessions_NothingStoredBeforeRegistration: an agent with a valid
// signed token can authenticate as often as it likes: the router keeps
// nothing until the agent registers. The session token itself carries the
// replica, the key and the agent token's expiry, and cannot be altered. A key
// removed, or an agent token that expires, between the authentication and the
// registration gives no session.
func TestSignedSessions_NothingStoredBeforeRegistration(t *testing.T) {
	m := auth.NewSessionManager(time.Hour)
	m.SetAgentKeys([]string{"k1"})
	meta := &pb.AgentMetadata{Model: "m", ReservedFor: "acme"}
	exp := time.Now().Add(20 * time.Hour)
	var tokens []string
	for i := 0; i < 5000; i++ {
		tok, _, err := m.CreateSignedSession("acme-0", meta, auth.SignedSession{Replica: "acme-0", KeyID: "k1", Expires: exp})
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, tok)
	}
	if byKey, earliest := m.SignedSessions(); len(byKey) != 0 || !earliest.IsZero() {
		t.Fatalf("after 5,000 authentications and no registration the router holds %v sessions, want none", byKey)
	}

	s, ok := m.ValidateSession(tokens[0])
	if !ok || s.PeerID != "" || s.Replica != "acme-0" || s.KeyID != "k1" || !s.TokenExpires.Equal(exp) || s.Metadata.ReservedFor != "acme" {
		t.Fatalf("issued session: %+v, %v", s, ok)
	}
	if !m.LinkPeerID(tokens[0], "peer-a") {
		t.Fatal("the agent could not register with its session token")
	}
	if m.LinkPeerID(tokens[0], "peer-b") {
		t.Fatal("another peer registered with the same session token")
	}
	byKey, earliest := m.SignedSessions()
	if byKey["k1"] != 1 || len(byKey) != 1 || !earliest.Equal(exp) {
		t.Fatalf("after one registration: %v, earliest %v; want one session of k1 expiring at %v", byKey, earliest, exp)
	}
	if s, ok := m.ValidateSession(tokens[0]); !ok || s.PeerID != "peer-a" || s.Replica != "acme-0" || s.ExpiresAt.After(time.Now().Add(time.Hour+time.Second)) {
		t.Fatalf("registered session: %+v, %v", s, ok)
	}

	// A session token that was altered is not one this router issued.
	body := []byte(tokens[1])
	body[10] ^= 1
	if _, ok := m.ValidateSession(string(body)); ok || m.LinkPeerID(string(body), "peer-c") {
		t.Fatal("an altered session token was accepted")
	}

	// The key is removed after the authentication, before the registration.
	if peers := m.SetAgentKeys([]string{"k2"}); !slices.Equal(peers, []peer.ID{"peer-a"}) {
		t.Fatalf("removing the key ended the sessions of %v, want [peer-a]", peers)
	}
	if _, ok := m.ValidateSession(tokens[2]); ok || m.LinkPeerID(tokens[2], "peer-d") {
		t.Fatal("a session token of a removed key was accepted at registration")
	}

	// The agent token expires after the authentication, before the registration.
	m.SetAgentKeys([]string{"k1"})
	short, _, err := m.CreateSignedSession("acme-1", meta, auth.SignedSession{Replica: "acme-1", KeyID: "k1", Expires: time.Now().Add(40 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if m.LinkPeerID(short, "peer-e") {
		t.Fatal("a session was opened for an agent token that had expired")
	}
}

// TestDeletePeerSessions ends the sessions of one peer only.
func TestDeletePeerSessions(t *testing.T) {
	m := auth.NewSessionManager(time.Hour)
	meta := &pb.AgentMetadata{Model: "m"}
	a1, a2, b := m.CreateSession("a", meta), m.CreateSession("a", meta), m.CreateSession("b", meta)
	for tok, p := range map[string]peer.ID{a1: "peer-a", a2: "peer-a", b: "peer-b"} {
		m.LinkPeerID(tok, p)
	}
	m.DeletePeerSessions("peer-a")
	for tok, want := range map[string]bool{a1: false, a2: false, b: true} {
		if _, ok := m.ValidateSession(tok); ok != want {
			t.Fatalf("session valid=%v, want %v", ok, want)
		}
	}
}

// damagedPEM breaks the base64 inside a PEM block, keeping its frame.
func damagedPEM(p []byte) []byte {
	lines := strings.Split(string(p), "\n")
	lines[1] = "!!!" + lines[1][3:]
	return []byte(strings.Join(lines, "\n"))
}

// TestSignedSessions_RetiringAfterTheEnd: a session that ended (its agent
// token expired) is no longer valid, so it gets no request and cannot
// register, but for the retire grace it is still known as retiring: the
// router answers its agent's heartbeats meanwhile, or the agent would take
// the router for lost and drop the requests it is finishing. A removed key
// is a revocation: no grace. Without a grace nothing changes.
func TestSignedSessions_RetiringAfterTheEnd(t *testing.T) {
	meta := &pb.AgentMetadata{Model: "m", ReservedFor: "acme"}
	open := func(m *auth.SessionManager, peerID string) string {
		t.Helper()
		// The agent token expires in 150 ms: the session ends then.
		tok, _, err := m.CreateSignedSession("acme-0", meta, auth.SignedSession{Replica: "acme-0", KeyID: "k1", Expires: time.Now().Add(150 * time.Millisecond)})
		if err != nil {
			t.Fatal(err)
		}
		if !m.LinkPeerID(tok, peer.ID(peerID)) {
			t.Fatal("the agent could not register")
		}
		return tok
	}

	m := auth.NewSessionManager(time.Hour)
	m.SetAgentKeys([]string{"k1"})
	m.SetRetireGrace(400 * time.Millisecond)
	tok := open(m, "peer-a")
	if _, ok := m.RetiringSession(tok); ok {
		t.Fatal("a session that has not ended is reported as retiring")
	}
	time.Sleep(200 * time.Millisecond) // the session has ended
	if _, ok := m.ValidateSession(tok); ok {
		t.Fatal("an ended session is still valid")
	}
	if byKey, _ := m.SignedSessions(); len(byKey) != 0 {
		t.Fatalf("an ended session is still counted: %v", byKey)
	}
	if m.LinkPeerID(tok, "peer-a") {
		t.Fatal("an agent registered again with an ended session")
	}
	s, ok := m.RetiringSession(tok)
	if !ok || s.PeerID != "peer-a" {
		t.Fatalf("within the grace: retiring = %v (%+v), want the session of peer-a", ok, s)
	}
	m.CleanupExpired()
	if _, ok := m.RetiringSession(tok); !ok {
		t.Fatal("the cleanup removed a session within its grace")
	}
	time.Sleep(450 * time.Millisecond) // the grace is over
	if _, ok := m.RetiringSession(tok); ok {
		t.Fatal("a session is still retiring after its grace")
	}

	// The router ends the grace itself once the agent's requests are done.
	tok = open(m, "peer-b")
	time.Sleep(200 * time.Millisecond)
	m.DeleteSession(tok)
	if _, ok := m.RetiringSession(tok); ok {
		t.Fatal("a deleted session is still retiring")
	}

	// A key removed during the grace: a revocation, the grace ends at once.
	tok = open(m, "peer-c")
	time.Sleep(200 * time.Millisecond)
	m.SetAgentKeys([]string{"k2"})
	if _, ok := m.RetiringSession(tok); ok {
		t.Fatal("a session of a removed key is still retiring")
	}

	// No grace set: an ended session is gone, as before.
	plain := auth.NewSessionManager(time.Hour)
	plain.SetAgentKeys([]string{"k1"})
	tok = open(plain, "peer-d")
	time.Sleep(200 * time.Millisecond)
	if _, ok := plain.RetiringSession(tok); ok {
		t.Fatal("with no grace an ended session is retiring")
	}
}
