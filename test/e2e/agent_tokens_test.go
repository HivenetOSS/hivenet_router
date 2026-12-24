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

	"github.com/alicebob/miniredis/v2"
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

// TestSignedAgentTokens_CopyRefusedOnEveryRouterOfTheSite: with a shared
// store, one agent serves a replica ID in the whole site. The real replica is
// connected to router 1 only; a copy of its token, from another identity, is
// refused on router 2 as well, where each router deciding alone would have
// accepted it, and none of the client's requests reaches the copy. Once the
// real replica is gone and its claim has ended, an agent with a new identity
// is accepted: a replica that was recreated comes back.
func TestSignedAgentTokens_CopyRefusedOnEveryRouterOfTheSite(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	mr := miniredis.RunT(t)
	mr.Set("hivenet:{default}:born", strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10)) //nolint:errcheck
	shared := func(id string) func(*config.Config) {
		return func(c *config.Config) {
			c.SyncStore, c.SyncValkeyAddrs, c.SyncInterval, c.RouterID = "valkey", mr.Addr(), 100*time.Millisecond, id
			c.ReplicaClaimTTL, c.ReplicaClaimRenew = 2*time.Second, 300*time.Millisecond
			c.HeartbeatInterval = time.Second
		}
	}
	s := startSignedStackWith(t, shared("r1"))
	// A second router of the same site: same public keys, audience, certificate.
	cfg2 := routerConfig(t, routerOpts{AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.AuthMode = "dynamic"
		c.JWTSecret = ""
		c.AgentTokenPublicKeysFile = s.keysFile
		c.AgentTokenAudience = tokenPool
		c.GRPCTLSCertFile, c.GRPCTLSKeyFile = s.tls.CertFile, s.tls.KeyFile
		c.PrefixHashKey = strings.Repeat("p", 40)
		shared("r2")(c)
	}})
	base2, rt2, stop2 := launchRouter(t, cfg2)
	r2 := &syncedRouter{t: t, base: base2, r: rt2, stop: stop2}
	h := sha256.Sum256([]byte("tok-acme"))
	keys, _ := json.Marshal(map[string]any{"version": "rev_00000001", "keys": []any{map[string]any{"id": "k-acme", "key_hash": hex.EncodeToString(h[:]), "owner": "acme", "name": "n", "enabled": true, "reservation": "acme"}}})
	r2.push("/admin/api-keys/replace", string(keys))
	metrics2 := "http://127.0.0.1" + cfg2.MetricsPort + "/metrics"
	healthy2 := func() string {
		line := fmt.Sprintf(`hivenet_pool_healthy_agents{model=%q,pool=%q} `, stubModel, "acme")
		return strings.TrimPrefix(metricLine(metrics2, line), line)
	}
	refused2 := func() int {
		line := fmt.Sprintf(`hivenet_agent_auth_refused_total{reason=%q} `, auth.RefusedDuplicateReplica)
		v, _ := strconv.Atoi(strings.TrimPrefix(metricLine(metrics2, line), line))
		return v
	}

	token := s.token(s.key, "acme-0", "acme")
	realBackend, realHits := countingBackend(t)
	_, real := s.agentIn(t.TempDir(), realBackend.URL, token, "acme-0", "acme") // connected to router 1 only
	waitFor(t, 20*time.Second, "the real replica on router 1", func() bool { return s.healthy("acme") == "1" })

	// The copy of the token, from another identity, on router 2.
	copyBackend, copyHits := countingBackend(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	testutil.WriteFileAtomic(t, tokenFile, []byte(token))
	startAgentWith(t, cfg2, copyBackend.URL, filepath.Join(t.TempDir(), "id.key"), func(c *config.AgentConfig) {
		c.JWTSecret = ""
		c.AgentTokenFile = tokenFile
		c.RouterCAFile = s.tls.CAFile
		c.ReplicaID, c.ReservedFor, c.Country = "acme-0", "acme", "FR"
		c.PrefixHashKey = strings.Repeat("p", 40)
	})
	waitFor(t, 20*time.Second, "the copy refused on router 2", func() bool { return refused2() >= 1 })
	time.Sleep(time.Second) // several renewals of the real replica's claim, and a retry of the copy
	if got := healthy2(); got == "1" {
		t.Fatal("the copy of the token registered on router 2 while the real replica is connected to router 1")
	}
	for i := 0; i < 5; i++ {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)
		req, _ := http.NewRequest(http.MethodPost, base2+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-acme")
		req.Header.Set("Content-Type", "application/json")
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close() //nolint:errcheck
		}
	}
	if n := copyHits.Load(); n != 0 {
		t.Fatalf("the copy's backend served %d of acme's requests sent to router 2, want none", n)
	}
	if s.healthy("acme") != "1" || s.chat("acme") != http.StatusOK || realHits.Load() == 0 {
		t.Fatal("the real replica must still serve on router 1")
	}

	// The real replica is gone: its claim ends, and another identity with a
	// valid token for the replica (a recreated one) is accepted.
	real.Stop()
	waitFor(t, 20*time.Second, "the real replica gone from router 1", func() bool { return s.healthy("acme") != "1" })
	time.Sleep(time.Second) // no router renews the claim any more
	// The test store does not let time pass by itself: move it past the
	// claim's lifetime, as two seconds without a renewal would on a real one.
	mr.FastForward(3 * time.Second)
	waitFor(t, 60*time.Second, "an agent with a new identity accepted once the claim ended", func() bool { return healthy2() == "1" })
}

// TestSignedAgentTokens_RequestInProgressAtExpiryFinishes: when an agent's
// session ends because its token was not renewed, the agent gets no new
// request, and the request it is serving finishes: an expiry is not a
// revocation. Before, the request was cut with the connection.
//
// The agent sends heartbeats all along, as a real one does: the router must
// go on answering them after the session ended, or the agent takes the
// router for lost and drops the request itself.
func TestSignedAgentTokens_RequestInProgressAtExpiryFinishes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStackWith(t, func(c *config.Config) {
		c.SessionTTL = 3 * time.Second
		c.HeartbeatInterval = time.Second // the agent takes it in whole seconds
		c.UnhealthyAfter = 90 * time.Second
		c.RemoveAfter = 180 * time.Second
		c.RequestTimeout = 30 * time.Second
	})
	backend := slowBackend(t, 5*time.Second) // longer than what is left of the session
	s.agent(backend.URL, s.token(s.key, "acme-0", "acme"), "acme-0", "acme")
	waitFor(t, 20*time.Second, "acme's agent", func() bool { return s.healthy("acme") == "1" })

	start := time.Now()
	done := make(chan int, 1)
	go func() { done <- s.chat("acme") }()
	waitFor(t, 8*time.Second, "acme's agent out of the pool when its session ends", func() bool { return s.healthy("acme") == "0" })
	if d := time.Since(start); d > 4500*time.Millisecond {
		t.Fatalf("the agent left the pool %v after the request started: the test cannot tell the expiry from the end of the request", d)
	}
	select {
	case code := <-done:
		if code != http.StatusOK {
			t.Fatalf("the request in progress when the session ended: %d after %v, want 200", code, time.Since(start).Round(100*time.Millisecond))
		}
		if d := time.Since(start); d < 4*time.Second {
			t.Fatalf("answered after %v, want after the backend's 5 s (the request was not cut)", d)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the request in progress never ended")
	}
}

// TestSignedAgentTokens_WhatTheRouterShows: with signed agent tokens the
// router exports how many sessions each key verified (0 on a key: it can be
// removed), when the first agent token expires (to see hours ahead that the
// signer stopped renewing), and what it holds of the public keys file. And
// an agent that registers again with another declared organization leaves no
// series of the old one behind.
func TestSignedAgentTokens_WhatTheRouterShows(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	s := startSignedStack(t)
	if got := metricLine(s.metrics, "hivenet_agent_token_earliest_expiry_timestamp_seconds "); !strings.HasSuffix(got, " 0") {
		t.Fatalf("with no agent: %q, want 0", got)
	}
	if got := metricLine(s.metrics, `hivenet_credential_file_entries{file="agent_token_keys"} `); !strings.HasSuffix(got, " 1") {
		t.Fatalf("public keys in use: %q, want 1", got)
	}
	if got := metricLine(s.metrics, `hivenet_credential_file_info{digest="`); !strings.Contains(got, `file="agent_token_keys"`) {
		t.Fatalf("no digest of the public keys in use: %q", got)
	}

	backend, _ := countingBackend(t)
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	testutil.WriteFileAtomic(t, tokenFile, []byte(s.token(s.key, "acme-0", "acme")))
	start := func(org string) *agent.Agent {
		return startAgentWith(t, s.cfg, backend.URL, filepath.Join(dir, "id.key"), func(c *config.AgentConfig) {
			c.JWTSecret = ""
			c.AgentTokenFile = tokenFile
			c.RouterCAFile = s.tls.CAFile
			c.ReplicaID, c.ReservedFor, c.Country = "acme-0", "acme", "FR"
			c.PrefixHashKey = strings.Repeat("p", 40)
			c.Organization = org
		})
	}
	first := start("org-one")
	waitFor(t, 20*time.Second, "acme's agent", func() bool { return s.healthy("acme") == "1" })

	keyID := auth.AgentKeyID(s.key.Public)
	if got := metricLine(s.metrics, fmt.Sprintf(`hivenet_agent_sessions{key_id=%q} `, keyID)); !strings.HasSuffix(got, " 1") {
		t.Fatalf("sessions of the key: %q, want 1", got)
	}
	line := metricLine(s.metrics, "hivenet_agent_token_earliest_expiry_timestamp_seconds ")
	exp, _ := strconv.ParseFloat(strings.TrimPrefix(line, "hivenet_agent_token_earliest_expiry_timestamp_seconds "), 64)
	if left := time.Until(time.Unix(int64(exp), 0)); left < 20*time.Hour || left > 25*time.Hour {
		t.Fatalf("soonest token expiry in %v (%q), want about the token's 24 h", left.Round(time.Minute), line)
	}

	infoSeries := func(org string) int {
		resp, err := http.Get(s.metrics)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		raw, _ := io.ReadAll(resp.Body)
		n := 0
		for _, l := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(l, "hivenet_routing_agent_info{") && strings.Contains(l, fmt.Sprintf(`organization=%q`, org)) {
				n++
			}
		}
		return n
	}
	if infoSeries("org-one") != 1 {
		t.Fatalf("series of the first registration: %d, want 1", infoSeries("org-one"))
	}
	// The same agent (same identity) comes back declaring another organization.
	first.Stop()
	start("org-two")
	waitFor(t, 30*time.Second, "the agent registered again with the other organization", func() bool { return infoSeries("org-two") == 1 })
	if n := infoSeries("org-one"); n != 0 {
		t.Fatalf("%d series of the organization the agent declared before are still exported, want none", n)
	}
}
