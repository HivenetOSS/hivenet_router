// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

// Signed agent tokens on the router: settings, the gRPC certificate from
// files, the reload of the public keys (a removed key ends the sessions its
// tokens opened) and the checks at registration (the replica the token
// names, one live agent per replica).

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"

	"github.com/libp2p/go-libp2p/core/peer"
)

// jwtSecretMinLen is the least length of the JWT secret (HS256, RFC 7518
// §3.2), and of the prefix-hash key.
const jwtSecretMinLen = 32

// ValidateAgentAuth checks the settings of agent authentication: the JWT
// secret, or signed agent tokens with their audience and the gRPC
// certificate from files; the gRPC certificate and key are set together;
// a prefix-hash key is long enough.
func ValidateAgentAuth(cfg *config.Config) error {
	if (cfg.GRPCTLSCertFile == "") != (cfg.GRPCTLSKeyFile == "") {
		return errors.New("--grpc-tls-cert-file and --grpc-tls-key-file must be set together")
	}
	if cfg.PrefixHashKey != "" && len(cfg.PrefixHashKey) < jwtSecretMinLen {
		return fmt.Errorf("prefix-hash key too short (%d bytes): minimum %d", len(cfg.PrefixHashKey), jwtSecretMinLen)
	}
	if !cfg.SignedAgentTokens() {
		if cfg.GRPCTLSCertFile != "" {
			return errors.New("--grpc-tls-cert-file needs --agent-token-public-keys-file: agents that authenticate with the JWT secret pin the certificate derived from it, and would refuse this one")
		}
		if cfg.AgentTokenAudience != "" {
			return errors.New("--agent-token-audience needs --agent-token-public-keys-file")
		}
		if cfg.JWTSecret == "" {
			return errors.New("JWT secret is not configured — set --jwt-secret-file or HIVENET_ROUTER_JWT_SECRET, or use signed agent tokens (--agent-token-public-keys-file)")
		}
		if len(cfg.JWTSecret) < jwtSecretMinLen {
			return fmt.Errorf("JWT secret too short (%d bytes): minimum %d bytes required for HS256 (RFC 7518 §3.2)", len(cfg.JWTSecret), jwtSecretMinLen)
		}
		return nil
	}
	if cfg.AgentTokenAudience == "" {
		return errors.New("--agent-token-public-keys-file needs --agent-token-audience (the pool name the tokens are issued for)")
	}
	if cfg.GRPCTLSCertFile == "" {
		return errors.New("--agent-token-public-keys-file needs --grpc-tls-cert-file and --grpc-tls-key-file: the certificate derived from the JWT secret would let anyone holding that secret pose as the router")
	}
	return nil
}

// AgentTokenWarnings is what the router logs about agent authentication,
// without refusing to start.
func AgentTokenWarnings(cfg *config.Config, grpcCert *api.CertReloader) []string {
	var out []string
	if cfg.MultiTenant && !cfg.SignedAgentTokens() {
		out = append(out, "--multi-tenant without --agent-token-public-keys-file: every agent holds the JWT secret and declares its own reservation and country, so whoever controls one agent can register as another tenant's replica and receive its requests; use signed agent tokens")
	}
	if cfg.SignedAgentTokens() && cfg.PrefixHashKey == "" {
		out = append(out, "signed agent tokens without --prefix-hash-key-file: prefix-aware routing is off (agents no longer hold the JWT secret that keyed the block hashes); give router and agents the same prefix-hash key")
	}
	if cfg.SignedAgentTokens() && cfg.JWTSecret != "" {
		out = append(out, "signed agent tokens: the JWT secret is set but unused; agents' tokens signed with it are refused")
	}
	if grpcCert != nil && cfg.AdvertiseGRPCAddr != "" {
		host, _, err := net.SplitHostPort(cfg.AdvertiseGRPCAddr)
		if err != nil {
			host = cfg.AdvertiseGRPCAddr
		}
		if c, _ := grpcCert.GetCertificate(nil); c != nil && c.Leaf != nil {
			if err := c.Leaf.VerifyHostname(host); err != nil {
				out = append(out, fmt.Sprintf("--advertise-grpc-addr %s: the gRPC certificate %s is not valid for %q, so agents that verify it will refuse this router (add the name to the certificate, or set --router-tls-server-name on the agents)", cfg.AdvertiseGRPCAddr, cfg.GRPCTLSCertFile, host))
			}
		}
	}
	return out
}

// grpcCertificate returns how the gRPC endpoint gets its certificate: from
// files, reloaded when renewed (the reloader is returned), or derived from
// the JWT secret.
func grpcCertificate(cfg *config.Config) (func(*tls.ClientHelloInfo) (*tls.Certificate, error), *api.CertReloader, error) {
	if cfg.GRPCTLSCertFile != "" {
		r, err := api.NewLabeledCertReloader("gRPC", cfg.GRPCTLSCertFile, cfg.GRPCTLSKeyFile)
		if err != nil {
			return nil, nil, err
		}
		return r.GetCertificate, r, nil
	}
	cert, _, err := auth.DeriveGRPCCredentials([]byte(cfg.JWTSecret))
	if err != nil {
		return nil, nil, fmt.Errorf("derive gRPC TLS credentials: %w", err)
	}
	return func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &cert, nil }, nil, nil
}

// prefixHashSecret is the secret the prefix block hashes are keyed with:
// the prefix-hash key, or the JWT secret as before. With signed agent tokens
// and no prefix-hash key, agents report no block hashes, and a random key
// keeps the router from keying anything with a known value.
func prefixHashSecret(cfg *config.Config) []byte {
	switch {
	case cfg.PrefixHashKey != "":
		return []byte(cfg.PrefixHashKey)
	case !cfg.SignedAgentTokens():
		return []byte(cfg.JWTSecret)
	}
	b := make([]byte, jwtSecretMinLen)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	return b
}

// watchAgentTokens re-reads the agent token public keys every
// AgentTokenReload. Does nothing without signed agent tokens.
func (r *Router) watchAgentTokens(ctx context.Context) {
	if r.agentTokens == nil {
		return
	}
	every := r.cfg.AgentTokenReload
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.ReloadAgentTokenKeys()
		}
	}
}

// ReloadAgentTokenKeys re-reads the agent token public keys now (also done
// every minute and on SIGHUP). A file that cannot be used is refused and the
// keys in use stay. A key removed from the file ends every session its
// tokens opened: the agents' connections are closed, and they cannot
// authenticate again with a token that key signed. No-op without signed
// agent tokens.
func (r *Router) ReloadAgentTokenKeys() {
	if r.agentTokens == nil {
		return
	}
	r.agentKeysMu.Lock()
	defer r.agentKeysMu.Unlock()
	changed, removed, err := r.agentTokens.Reload()
	switch {
	case err != nil:
		r.agentKeysFailed.Add(1)
		log.Errorf("%v — keeping the public keys in use (%v)", err, r.agentTokens.KeyIDs())
		return
	case !changed:
		r.agentKeysRead.Store(time.Now())
		return
	}
	r.agentKeysRead.Store(time.Now())
	log.Infof("agent token public keys reloaded from %s: %v", r.cfg.AgentTokenPublicKeysFile, r.agentTokens.KeyIDs())
	// From now on the session manager refuses a session for a token that a
	// removed key verified (even one verified just before this reload), and
	// it ends the sessions such tokens opened.
	peers := r.sessionManager.SetAgentKeys(r.agentTokens.KeyIDs())
	for _, p := range peers {
		r.metrics.AgentAuthRefused(auth.RefusedRevoked)
		r.takeOutOfPool(p, "", "its token's key was removed")
	}
	if len(removed) > 0 || len(peers) > 0 {
		log.Warnf("agent token keys %v removed: %d agent session(s) ended", removed, len(peers))
	}
}

// ReloadGRPCCertificate re-reads the gRPC certificate files now (also done
// every minute and on SIGHUP): agents that connect next get the renewed
// certificate. No-op when the certificate is derived from the JWT secret.
func (r *Router) ReloadGRPCCertificate() {
	if r.grpcCerts != nil {
		r.grpcCerts.ReloadAndLog()
	}
}

// errDuplicateReplica refuses a registration whose replica is already
// served by another connected agent.
var errDuplicateReplica = errors.New("replica already registered by another connected agent")

// checkSignedRegistration checks, for a session opened with a signed agent
// token, that the agent registers as the replica its token names.
func (r *Router) checkSignedRegistration(session *domain.Session, replicaID string) error {
	if session.Replica == "" || replicaID == session.Replica {
		return nil
	}
	r.metrics.AgentAuthRefused(auth.RefusedReplicaMismatch)
	return fmt.Errorf("replica_id %q differs from the token's %q", replicaID, session.Replica)
}

// takeOutOfPool takes a registered agent out of the routing pool and closes
// its connection, which also ends its requests in progress: its session was
// revoked (the key that signed its token was removed). With token set, only
// while the agent is still registered with that session (a renewed session
// is left alone).
func (r *Router) takeOutOfPool(id peer.ID, token, why string) {
	if r.stopRoutingTo(id, token, why) {
		r.closeAgent(id)
	}
}

// stopRoutingTo marks a registered agent unhealthy, so no new request is sent
// to it, and reports whether it did (false when the agent is gone, or is
// registered with another session than token). It holds connHealthMu, as a
// heartbeat does when it marks an agent healthy, and a heartbeat re-checks its
// session under that lock, so an agent taken out cannot come back on the
// session it lost.
func (r *Router) stopRoutingTo(id peer.ID, token, why string) bool {
	r.connHealthMu.Lock()
	defer r.connHealthMu.Unlock()
	a := r.agents.Get(id)
	if a == nil {
		return token == "" // nothing registered: with no session to compare, still close the connection
	}
	if token != "" {
		a.RLock()
		same := a.SessionToken == token
		a.RUnlock()
		if !same {
			return false
		}
	}
	if a.IsHealthy() {
		a.SetHealthy(false)
		if r.storage != nil {
			r.storage.UpdateAgentStatus(id, false, time.Now()) //nolint:errcheck // best-effort, the in-memory registry is authoritative
		}
	}
	log.Warnf("agent %s out of the routing pool: %s", shortID(id), why)
	return true
}

// closeAgent closes the connection to an agent, which ends what it serves.
func (r *Router) closeAgent(id peer.ID) {
	if r.p2pHost != nil {
		if err := r.p2pHost.Network().ClosePeer(id); err != nil {
			log.Warnf("agent %s: closing its connection: %v", shortID(id), err)
		}
	}
}

// retireAtExpiry takes an agent with a signed agent token out of the pool
// when its session ends (at the latest when its token expires), unless it
// registered again with a renewed session by then. Without this an agent
// whose token expired would stay in the pool until its next heartbeat, or
// until the missed-heartbeat timeout if it sends none.
//
// An expiry is not a revocation: the requests the agent serves were sent to
// it while its token was valid. So the agent gets no new request from the
// expiry on, and its connection is closed once its requests in progress are
// done, or after the request timeout at the latest. A removed key still cuts
// at once (takeOutOfPool).
func (r *Router) retireAtExpiry(id peer.ID, token string, expires time.Time) {
	time.AfterFunc(time.Until(expires), func() {
		if _, ok := r.sessionManager.ValidateSession(token); ok {
			return
		}
		if !r.stopRoutingTo(id, token, "its session ended (token expired, not renewed): no new request, its requests in progress may finish") {
			return
		}
		deadline := time.Now().Add(expiryGrace(r.cfg))
		for {
			a := r.agents.Get(id)
			if a == nil {
				return // removed meanwhile
			}
			// What this router sent it and is not done: a stream counts
			// until it has fully drained. What other routers sent it is
			// theirs to wait for.
			a.RLock()
			same, busy := a.SessionToken == token, a.ActiveRequests
			a.RUnlock()
			if !same {
				return // registered again with a renewed session: leave it alone
			}
			if busy <= 0 || !time.Now().Before(deadline) {
				break
			}
			time.Sleep(expiryIdleCheck)
		}
		// From here the agent's heartbeats are refused again, and its
		// connection goes.
		r.sessionManager.DeleteSession(token)
		r.closeAgent(id)
	})
}

// expiryGrace is how long an agent whose session ended may take to finish
// the requests it is serving: the longest a request lives.
func expiryGrace(cfg *config.Config) time.Duration {
	if cfg.RequestTimeout > 0 {
		return cfg.RequestTimeout
	}
	return time.Minute
}

// expiryIdleCheck is how often an agent whose session ended is checked for
// requests still in progress.
const expiryIdleCheck = 250 * time.Millisecond

// Replica claims: a replica ID is served by one agent in the whole site, not
// only on each router. Each router sees only the agents connected to itself,
// so a copy of a token would be refused where the real replica is connected
// and accepted on a router where it is not yet, one that just restarted for
// example. With a shared store the routers ask it: the agent that serves a
// replica holds a claim on it there, renewed by every router it sends
// heartbeats to, and an agent with another identity is refused while the
// claim lives. A claim that is no longer renewed ends by itself, so a replica
// recreated with a new identity is accepted once the old one has gone silent
// for the claim's lifetime. Without a shared store, or while it does not answer,
// each router decides alone, as before.
//
// The claim lives config.ReplicaClaimTTL (30 s) and is renewed every
// config.ReplicaClaimRenew (10 s).
const (
	defaultReplicaClaimTTL   = 30 * time.Second
	defaultReplicaClaimRenew = 10 * time.Second
)

func (r *Router) replicaClaimTTL() time.Duration {
	if r.cfg.ReplicaClaimTTL > 0 {
		return r.cfg.ReplicaClaimTTL
	}
	return defaultReplicaClaimTTL
}

func (r *Router) replicaClaimRenew() time.Duration {
	if r.cfg.ReplicaClaimRenew > 0 {
		return r.cfg.ReplicaClaimRenew
	}
	return defaultReplicaClaimRenew
}

// claimReplica claims the replica for the agent id in the site, and returns
// the other agent that holds it when one does ("" when id holds it, and when
// the site cannot be asked).
func (r *Router) claimReplica(replica string, id peer.ID) (other string) {
	if r.shared == nil || replica == "" {
		return ""
	}
	holder, err := r.shared.Claim(context.Background(), "replica", replica, id.String(), r.replicaClaimTTL())
	if err != nil {
		log.Debugf("replica %s: the site could not be asked who serves it (%v): this router decides alone", replica, err)
		return ""
	}
	if holder == id.String() {
		return ""
	}
	return holder
}

// registerAgentTokenMetrics exports what the router holds of the agent token
// public keys file (as of any credential file it re-reads), how many
// sessions each key verified, and the soonest agent token expiry. Does
// nothing without signed agent tokens.
func (r *Router) registerAgentTokenMetrics() {
	if r.agentTokens == nil {
		return
	}
	r.agentKeysRead.Store(time.Now())
	r.metrics.RegisterCredentialFile("agent_token_keys", func() metrics.CredentialFileSample {
		ids := r.agentTokens.KeyIDs()
		sort.Strings(ids)
		// The key IDs are fingerprints of public keys: no secret. Routers
		// that accept the same keys show the same digest.
		sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
		last, _ := r.agentKeysRead.Load().(time.Time)
		return metrics.CredentialFileSample{Loaded: true, Entries: len(ids), Digest: hex.EncodeToString(sum[:6]), LastRead: last, Failures: r.agentKeysFailed.Load()}
	})
	r.metrics.RegisterAgentTokenSessions(r.sessionManager.SignedSessions)
}

// renewReplicaClaims renews, every ReplicaClaimRenew, the claim of each
// replica this router serves, for as long as its agent sends heartbeats. A
// claim held by another agent is reported (and counted as a duplicate
// replica): it means two agents serve one replica ID in the site, on
// different routers, which only a copied token or a store that lost its data
// explains. Neither is put out here: this router cannot tell which is the
// real one. Does nothing without signed agent tokens or a shared store.
func (r *Router) renewReplicaClaims(ctx context.Context) {
	if r.agentTokens == nil || r.shared == nil {
		return
	}
	t := time.NewTicker(r.replicaClaimRenew())
	defer t.Stop()
	// An agent whose heartbeats stopped is not renewed: its connection can
	// look open for a while after it died, and its claim must end.
	alive := 2 * r.cfg.HeartbeatInterval
	if alive < 2*r.replicaClaimRenew() {
		alive = 2 * r.replicaClaimRenew()
	}
	warned := map[string]time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for _, a := range r.agents.List() {
			a.RLock()
			replica, seen := a.Metadata.ReplicaID, a.LastSeen
			a.RUnlock()
			if replica == "" || time.Since(seen) > alive || !r.peerConnected(a.ID) {
				continue
			}
			other := r.claimReplica(replica, a.ID)
			if other == "" {
				continue
			}
			r.metrics.AgentAuthRefused(auth.RefusedDuplicateReplica)
			if time.Since(warned[replica]) > 5*time.Minute {
				warned[replica] = time.Now()
				log.Warnf("replica %s is served here by agent %s, and the site says another agent (%.16s) holds it: two agents serve one replica ID (a copied token?)", replica, shortID(a.ID), other)
			}
		}
	}
}

// errSessionEnded refuses a registration whose session ended (revoked or
// expired) while it was being handled.
var errSessionEnded = errors.New("session ended")

// installSignedAgent is installAgent for an agent with a signed agent token:
// it refuses the agent while another agent with the same replica ID is
// registered and connected (a copied token), and installs it otherwise. The
// check and the install hold connHealthMu together, so two agents with one
// replica ID cannot both pass.
//
// An agent with the same replica ID that is registered but disconnected
// loses its sessions and leaves the routing pool. If it was the real replica
// on a short network cut, it must authenticate again when it comes back, and
// it is then refused (and counted) while this agent is connected, instead of
// serving next to it on its old session.
//
// The session is checked again under connHealthMu: a session revoked while
// the registration was handled never installs a healthy agent.
func (r *Router) installSignedAgent(a *domain.Agent) (connected bool, err error) {
	r.connHealthMu.Lock()
	defer r.connHealthMu.Unlock()
	if _, ok := r.sessionManager.ValidateSession(a.SessionToken); !ok {
		return false, errSessionEnded
	}
	replica := a.Metadata.ReplicaID
	var stale []*domain.Agent
	for _, other := range r.agents.List() {
		if other.ID == a.ID {
			continue
		}
		other.RLock()
		same := other.Metadata.ReplicaID == replica
		other.RUnlock()
		if !same {
			continue
		}
		if r.peerConnected(other.ID) {
			r.metrics.AgentAuthRefused(auth.RefusedDuplicateReplica)
			return false, fmt.Errorf("%w (%s)", errDuplicateReplica, shortID(other.ID))
		}
		stale = append(stale, other)
	}
	for _, other := range stale {
		other.SetHealthy(false)
		r.sessionManager.DeletePeerSessions(other.ID)
		log.Infof("replica %s registered by agent %s: the disconnected agent %s with the same replica leaves the pool and must authenticate again", replica, shortID(a.ID), shortID(other.ID))
	}
	return r.installAgentLocked(a), nil
}

// refuseRegistration undoes what a refused registration left behind: the
// session it presented, and the connection protection of an agent that is
// not registered.
func (r *Router) refuseRegistration(id peer.ID, sessionToken string) {
	r.sessionManager.DeleteSession(sessionToken)
	if r.p2pHost != nil && r.agents.Get(id) == nil {
		r.p2pHost.ConnManager().Unprotect(id, connProtectTag)
	}
}
