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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"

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
		log.Errorf("%v — keeping the public keys in use (%v)", err, r.agentTokens.KeyIDs())
		return
	case !changed:
		return
	}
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
// its connection: its session was revoked or has expired. With token set,
// only while the agent is still registered with that session (a renewed
// session is left alone). It holds connHealthMu, as a heartbeat does when it
// marks an agent healthy, and a heartbeat re-checks its session under that
// lock, so an agent taken out cannot come back on the session it lost.
func (r *Router) takeOutOfPool(id peer.ID, token, why string) {
	r.connHealthMu.Lock()
	a := r.agents.Get(id)
	if a != nil && token != "" {
		a.RLock()
		same := a.SessionToken == token
		a.RUnlock()
		if !same {
			r.connHealthMu.Unlock()
			return
		}
	}
	if a != nil && a.IsHealthy() {
		a.SetHealthy(false)
		if r.storage != nil {
			r.storage.UpdateAgentStatus(id, false, time.Now()) //nolint:errcheck // best-effort, the in-memory registry is authoritative
		}
	}
	r.connHealthMu.Unlock()
	if a != nil {
		log.Warnf("agent %s out of the routing pool: %s", shortID(id), why)
	}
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
func (r *Router) retireAtExpiry(id peer.ID, token string, expires time.Time) {
	time.AfterFunc(time.Until(expires), func() {
		if _, ok := r.sessionManager.ValidateSession(token); ok {
			return
		}
		r.takeOutOfPool(id, token, "its session ended (token expired, not renewed)")
	})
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
