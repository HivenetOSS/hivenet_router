// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	rpc "hivenet_router/internal/transport/grpc"
	pb "hivenet_router/proto"
	"hivenet_router/test/testutil"
)

const tokenPool = "pool-e2e"

// countingBackend is a stub backend that counts the chat requests it serves.
func countingBackend(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var n atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"x","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, stubModel)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, &n
}

// signedStack is a router with signed agent tokens: its public keys file,
// the signing key, the CA its gRPC certificate chains to.
type signedStack struct {
	t        *testing.T
	cfg      *config.Config
	base     string
	r        *syncedRouter
	key      testutil.AgentSigningKey
	keysFile string
	tls      *testutil.TLSFiles
	metrics  string
}

func startSignedStack(t *testing.T) *signedStack {
	t.Helper()
	return startSignedStackWith(t, nil)
}

// startSignedStackWith is startSignedStack with more router settings.
func startSignedStackWith(t *testing.T, mutate func(*config.Config)) *signedStack {
	t.Helper()
	dir := t.TempDir()
	s := &signedStack{t: t, key: testutil.NewAgentSigningKey(t), keysFile: filepath.Join(dir, "agent-keys.pem")}
	testutil.WritePublicKeys(t, s.keysFile, s.key)
	s.tls = testutil.NewTLSFiles(t, dir, "127.0.0.1", "localhost")
	s.cfg = routerConfig(t, routerOpts{AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.AuthMode = "dynamic"
		c.JWTSecret = "" // agents hold no secret, and the router needs none
		c.AgentTokenPublicKeysFile = s.keysFile
		c.AgentTokenAudience = tokenPool
		c.GRPCTLSCertFile, c.GRPCTLSKeyFile = s.tls.CertFile, s.tls.KeyFile
		c.PrefixHashKey = strings.Repeat("p", 40)
		if mutate != nil {
			mutate(c)
		}
	}})
	base, rt, stop := launchRouter(t, s.cfg)
	s.base = base
	s.r = &syncedRouter{t: t, base: base, r: rt, stop: stop}
	s.metrics = "http://127.0.0.1" + s.cfg.MetricsPort + "/metrics"
	key := func(owner string) map[string]any {
		h := sha256.Sum256([]byte("tok-" + owner))
		return map[string]any{"id": "k-" + owner, "key_hash": hex.EncodeToString(h[:]), "owner": owner, "name": "n", "enabled": true, "reservation": owner}
	}
	keys, _ := json.Marshal(map[string]any{"version": "rev_00000001", "keys": []any{key("acme"), key("beta")}})
	s.r.push("/admin/api-keys/replace", string(keys))
	return s
}

// token signs a token for replica, reserved for reservation, in FR.
func (s *signedStack) token(k testutil.AgentSigningKey, replica, reservation string) string {
	return k.Sign(s.t, auth.AgentTokenRequest{Replica: replica, Audience: tokenPool, Model: stubModel, ReservedFor: reservation, Country: "FR"})
}

// agent starts an agent with the token in a file of its own (returned, to
// renew it), declaring reservation and replica.
func (s *signedStack) agent(backend, token, replica, reservation string) string {
	s.t.Helper()
	file, _ := s.agentIn(s.t.TempDir(), backend, token, replica, reservation)
	return file
}

// agentIn is agent with the agent's files (identity, token) in dir: an agent
// started again in the same dir has the same libp2p identity.
func (s *signedStack) agentIn(dir, backend, token, replica, reservation string) (string, *agent.Agent) {
	s.t.Helper()
	tokenFile := filepath.Join(dir, "token")
	testutil.WriteFileAtomic(s.t, tokenFile, []byte(token))
	a := startAgentWith(s.t, s.cfg, backend, filepath.Join(dir, "id.key"), func(c *config.AgentConfig) {
		c.JWTSecret = ""
		c.AgentTokenFile = tokenFile
		c.RouterCAFile = s.tls.CAFile
		c.ReplicaID = replica
		c.ReservedFor = reservation
		c.Country = "FR"
		c.PrefixHashKey = strings.Repeat("p", 40)
	})
	return tokenFile, a
}

func (s *signedStack) refused(reason string) int {
	line := fmt.Sprintf(`hivenet_agent_auth_refused_total{reason=%q} `, reason)
	v, _ := strconv.Atoi(strings.TrimPrefix(metricLine(s.metrics, line), line))
	return v
}

func (s *signedStack) healthy(pool string) string {
	line := fmt.Sprintf(`hivenet_pool_healthy_agents{model=%q,pool=%q} `, stubModel, pool)
	return strings.TrimPrefix(metricLine(s.metrics, line), line)
}

func (s *signedStack) chat(owner string) int {
	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)
	req, _ := http.NewRequest(http.MethodPost, s.base+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-"+owner)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close() //nolint:errcheck
	return resp.StatusCode
}

// TestSignedAgentTokens_E2E is K-D31's validation on a real router and real
// agents with signed agent tokens: an agent with another org's token, with a
// modified token, registering as another replica or with a copied token is
// refused, and the target org's requests never reach it; a key removed from
// the public keys file ends its agents' sessions, and an agent whose token
// file was renewed with the next key comes back without a restart.
func TestSignedAgentTokens_E2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStack(t)
	acmeBackend, acmeHits := countingBackend(t)
	betaBackend, _ := countingBackend(t)
	acmeToken := s.token(s.key, "acme-0", "acme")
	betaToken := s.token(s.key, "beta-0", "beta")
	acmeFile := s.agent(acmeBackend.URL, acmeToken, "acme-0", "acme")
	s.agent(betaBackend.URL, betaToken, "beta-0", "beta")
	for _, pool := range []string{"acme", "beta"} {
		waitFor(t, 20*time.Second, "the agent of "+pool, func() bool { return s.healthy(pool) == "1" })
	}

	// The attackers, each on a backend of its own that must never be hit.
	var attackerHits []*atomic.Int64
	attacker := func() string {
		srv, n := countingBackend(t)
		attackerHits = append(attackerHits, n)
		return srv.URL
	}
	// Beta's token, declaring acme's reservation.
	s.agent(attacker(), betaToken, "beta-0", "acme")
	// Beta's token rewritten to acme's reservation, the signature kept.
	parts := strings.Split(betaToken, ".")
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	_ = json.Unmarshal(raw, &claims)
	claims["reserved_for"], claims["sub"] = "acme", "acme-9"
	forged, _ := json.Marshal(claims)
	s.agent(attacker(), parts[0]+"."+base64.RawURLEncoding.EncodeToString(forged)+"."+parts[2], "acme-9", "acme")
	// Acme's token copied, registering as another replica.
	s.agent(attacker(), acmeToken, "acme-1", "acme")
	// Acme's token copied, as acme's replica, while acme's agent is connected.
	s.agent(attacker(), acmeToken, "acme-0", "acme")

	for reason, want := range map[string]int{auth.RefusedClaimMismatch: 1, auth.RefusedSignature: 1, auth.RefusedReplicaMismatch: 1, auth.RefusedDuplicateReplica: 1} {
		waitFor(t, 20*time.Second, "an agent refused with "+reason, func() bool { return s.refused(reason) >= want })
	}
	for i := 0; i < 10; i++ {
		if code := s.chat("acme"); code != http.StatusOK {
			t.Fatalf("acme request %d: %d", i, code)
		}
	}
	if acmeHits.Load() != 10 {
		t.Fatalf("acme's backend served %d of 10 requests", acmeHits.Load())
	}
	for i, n := range attackerHits {
		if n.Load() != 0 {
			t.Fatalf("attacker %d received %d of acme's requests", i, n.Load())
		}
	}
	if s.healthy("acme") != "1" {
		t.Fatalf("acme pool has %s healthy agents, want only acme's", s.healthy("acme"))
	}

	// Rotation: the next key added, acme's token renewed with it (in the
	// file the agent reads), then the old key removed. Every session the old
	// key's tokens opened ends: beta's agent, whose token was not renewed,
	// stays out; acme's agent authenticates again with the renewed token.
	next := testutil.NewAgentSigningKey(t)
	testutil.WritePublicKeys(t, s.keysFile, s.key, next)
	s.r.r.ReloadAgentTokenKeys()
	testutil.WriteFileAtomic(t, acmeFile, []byte(s.token(next, "acme-0", "acme")))
	testutil.WritePublicKeys(t, s.keysFile, next)
	s.r.r.ReloadAgentTokenKeys()
	// The revoked agents are disconnected at once, not at their next
	// heartbeat (5 s), so they receive no request meanwhile.
	waitFor(t, 2*time.Second, "sessions of the removed key ended", func() bool { return s.refused(auth.RefusedRevoked) >= 2 })
	waitFor(t, 2*time.Second, "beta's agent out", func() bool { return s.healthy("beta") == "0" })
	waitFor(t, 30*time.Second, "acme's agent back with the renewed token", func() bool { return s.healthy("acme") == "1" && s.chat("acme") == http.StatusOK })
	time.Sleep(2 * time.Second) // let a refused beta re-authentication happen
	if s.healthy("beta") != "0" {
		t.Fatal("beta's agent came back with a token of the removed key")
	}
	for i, n := range attackerHits {
		if n.Load() != 0 {
			t.Fatalf("attacker %d received %d of acme's requests", i, n.Load())
		}
	}
}

// TestSignedAgentTokens_GRPC: on a router with signed agent tokens, a token
// signed with a shared JWT secret (HS256) and a token for another pool are
// refused; an agent that does not trust the router's CA cannot connect.
func TestSignedAgentTokens_GRPC(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStack(t)
	roots, err := agent.ReadRouterCA(s.tls.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	addr := "127.0.0.1" + s.cfg.GRPCPort
	c, err := rpc.NewClientCA(addr, roots, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	meta := &pb.AgentMetadata{Model: stubModel, Version: "t", Engine: "custom", Region: "e2e", Organization: "o", ReservedFor: "acme", Country: "FR"}
	hs, err := auth.CreateToken("agent-x", time.Hour, []byte(jwtSecret))
	if err != nil {
		t.Fatal(err)
	}
	otherPool := s.key.Sign(t, auth.AgentTokenRequest{Replica: "acme-0", Audience: "pool-other", Model: stubModel, ReservedFor: "acme", Country: "FR"})
	for name, tok := range map[string]string{"HS256 (shared secret)": hs, "another pool": otherPool} {
		resp, err := c.AuthenticateWithTimeout(tok, meta, 10*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if resp.Success {
			t.Fatalf("%s: authenticated", name)
		}
	}
	if s.refused(auth.RefusedSignature) < 1 || s.refused(auth.RefusedAudience) < 1 {
		t.Fatal("refusals not counted")
	}
	good, err := c.AuthenticateWithTimeout(s.token(s.key, "acme-0", "acme"), meta, 10*time.Second)
	if err != nil || !good.Success {
		t.Fatalf("valid token: %v %v", good, err)
	}
	if ttl := good.GetConfig().GetSessionTtl(); ttl <= 0 || ttl > int32(s.cfg.SessionTTL/time.Second) {
		t.Fatalf("session TTL %d", ttl)
	}

	// Another CA: the handshake fails.
	other := testutil.NewTLSFiles(t, t.TempDir(), "127.0.0.1")
	otherRoots, _ := agent.ReadRouterCA(other.CAFile)
	c2, err := rpc.NewClientCA(addr, otherRoots, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close() //nolint:errcheck
	if _, err := c2.AuthenticateWithTimeout(s.token(s.key, "acme-0", "acme"), meta, 5*time.Second); err == nil {
		t.Fatal("connected to a router whose certificate chains to another CA")
	}
	// A name the certificate does not carry: refused too.
	c3, err := rpc.NewClientCA(addr, roots, "router.example")
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close() //nolint:errcheck
	if _, err := c3.AuthenticateWithTimeout(s.token(s.key, "acme-0", "acme"), meta, 5*time.Second); err == nil {
		t.Fatal("connected although the certificate does not carry the server name")
	}

	// The certificate renewed with that name, without a restart: the next
	// agents to connect get it.
	dir := t.TempDir()
	certFile, keyFile := s.tls.Issue(t, dir, "renewed", "127.0.0.1", "router.example")
	for src, dst := range map[string]string{certFile: s.tls.CertFile, keyFile: s.tls.KeyFile} {
		b, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		testutil.WriteFileAtomic(t, dst, b)
	}
	s.r.r.ReloadGRPCCertificate()
	c4, err := rpc.NewClientCA(addr, roots, "router.example")
	if err != nil {
		t.Fatal(err)
	}
	defer c4.Close() //nolint:errcheck
	if resp, err := c4.AuthenticateWithTimeout(s.token(s.key, "acme-0", "acme"), meta, 5*time.Second); err != nil || !resp.Success {
		t.Fatalf("renewed certificate not served: %v %v", resp, err)
	}
}

// TestSignedAgentTokens_Declared: a valid token with metadata the router
// refuses, or declaring another country or model than the token's, is
// refused and counted.
func TestSignedAgentTokens_Declared(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStack(t)
	roots, err := agent.ReadRouterCA(s.tls.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	c, err := rpc.NewClientCA("127.0.0.1"+s.cfg.GRPCPort, roots, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	tok := s.token(s.key, "acme-0", "acme")
	for _, tc := range []struct {
		name, reason string
		edit         func(*pb.AgentMetadata)
	}{
		{"another country", auth.RefusedClaimMismatch, func(m *pb.AgentMetadata) { m.Country = "DE" }},
		{"another model", auth.RefusedClaimMismatch, func(m *pb.AgentMetadata) { m.Model = "other-model" }},
		{"no country", auth.RefusedClaimMismatch, func(m *pb.AgentMetadata) { m.Country = "" }},
		{"no region", auth.RefusedMetadata, func(m *pb.AgentMetadata) { m.Region = "" }},
	} {
		before := s.refused(tc.reason)
		meta := &pb.AgentMetadata{Model: stubModel, Version: "t", Engine: "custom", Region: "e2e", Organization: "o", ReservedFor: "acme", Country: "FR"}
		tc.edit(meta)
		resp, err := c.AuthenticateWithTimeout(tok, meta, 10*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if resp.Success {
			t.Fatalf("%s: authenticated", tc.name)
		}
		if got := s.refused(tc.reason); got != before+1 {
			t.Fatalf("%s: %s refusals %d, want %d", tc.name, tc.reason, got, before+1)
		}
	}
}

// TestSignedAgentTokens_SameReplica: an agent that comes back with the same
// identity is not taken for a copy of itself. While the real replica is
// down, a copy of its token can register, as the replica; the real replica
// is then refused and counted until the copy is gone, and comes back after.
func TestSignedAgentTokens_SameReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStack(t)
	acmeBackend, acmeHits := countingBackend(t)
	copyBackend, copyHits := countingBackend(t)
	token := s.token(s.key, "acme-0", "acme")
	dir := t.TempDir()
	_, real := s.agentIn(dir, acmeBackend.URL, token, "acme-0", "acme")
	waitFor(t, 20*time.Second, "acme's agent", func() bool { return s.healthy("acme") == "1" })

	// Restarted with the same identity: its old entry is itself, not a copy.
	real.Stop()
	waitFor(t, 20*time.Second, "acme's agent down", func() bool { return s.healthy("acme") == "0" })
	_, real = s.agentIn(dir, acmeBackend.URL, token, "acme-0", "acme")
	waitFor(t, 20*time.Second, "acme's agent back", func() bool { return s.healthy("acme") == "1" })
	if n := s.refused(auth.RefusedDuplicateReplica); n != 0 {
		t.Fatalf("the restarted replica was counted as a duplicate (%d)", n)
	}

	// Down again; a copy of its token registers meanwhile.
	real.Stop()
	waitFor(t, 20*time.Second, "acme's agent down", func() bool { return s.healthy("acme") == "0" })
	_, copied := s.agentIn(t.TempDir(), copyBackend.URL, token, "acme-0", "acme")
	waitFor(t, 20*time.Second, "the copy registered", func() bool { return s.healthy("acme") == "1" })
	// The real replica is refused, and counted, while the copy is connected.
	_, real = s.agentIn(dir, acmeBackend.URL, token, "acme-0", "acme")
	waitFor(t, 20*time.Second, "the real replica refused", func() bool { return s.refused(auth.RefusedDuplicateReplica) >= 1 })
	if s.healthy("acme") != "1" {
		t.Fatalf("acme pool has %s healthy agents, want one", s.healthy("acme"))
	}
	// The copy gone, the real replica comes back and serves.
	copied.Stop()
	_ = real
	waitFor(t, 60*time.Second, "the real replica back", func() bool {
		before := acmeHits.Load()
		return s.chat("acme") == http.StatusOK && acmeHits.Load() == before+1
	})
	served := copyHits.Load()
	for i := 0; i < 5; i++ {
		if code := s.chat("acme"); code != http.StatusOK {
			t.Fatalf("acme request %d: %d", i, code)
		}
	}
	if copyHits.Load() != served {
		t.Fatal("the stopped copy still received requests")
	}
}

// TestSignedAgentTokens_SessionEnd: an agent whose session ends (here a 3 s
// session; in production its token expiring, not renewed) leaves the routing
// pool when it ends, not at its next heartbeat (30 s here) or after the
// missed-heartbeat timeout.
func TestSignedAgentTokens_SessionEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStackWith(t, func(c *config.Config) {
		c.SessionTTL = 3 * time.Second
		c.HeartbeatInterval = 30 * time.Second
		c.UnhealthyAfter = 90 * time.Second
		c.RemoveAfter = 180 * time.Second
	})
	backend, _ := countingBackend(t)
	s.agent(backend.URL, s.token(s.key, "acme-0", "acme"), "acme-0", "acme")
	waitFor(t, 20*time.Second, "acme's agent", func() bool { return s.healthy("acme") == "1" })
	waitFor(t, 8*time.Second, "acme's agent out when its session ends", func() bool { return s.healthy("acme") == "0" })
}
