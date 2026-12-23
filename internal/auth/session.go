// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"hivenet_router/internal/domain"

	"github.com/libp2p/go-libp2p/core/peer"
	pb "hivenet_router/proto"
)

// SessionManager manages in-memory sessions for authenticated agents.
// Provides creation, validation, expiration, and cleanup of sessions.
type SessionManager struct {
	sessions map[string]*domain.Session // Map of sessionToken -> Session
	pending  map[string]struct{}        // tokens of the sessions not yet registered
	mu       sync.RWMutex               // Protects concurrent access to sessions
	ttl      time.Duration              // Default time-to-live for each session
}

// PendingSessionTTL is how long a session lives until the agent registers
// with it (LinkPeerID). An agent registers right after it authenticates, so
// an unregistered session costs memory only briefly, whatever the session TTL.
const PendingSessionTTL = 2 * time.Minute

// MaxPendingSessions bounds the sessions not yet registered. Above it the
// oldest pending session is dropped; a real agent registers a few
// milliseconds after it authenticates, so it is not the one dropped.
//
// There is no limit per agent ID on purpose: with a shared secret an agent
// can sign any ID, so a per-ID rule (replace, or refuse at a cap) would let
// one agent cancel or lock out another's session. Refusing at the total cap
// would likewise let one agent block every new registration.
const MaxPendingSessions = 4096

// NewSessionManager creates a new session manager with a TTL for sessions.
func NewSessionManager(ttl time.Duration) *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*domain.Session),
		pending:  make(map[string]struct{}),
		ttl:      ttl,
	}
}

// CreateSession generates a new session for the given agent and metadata.
// Returns the session token string which will be used for authentication.
//
// The session expires after PendingSessionTTL until LinkPeerID binds it,
// and at most MaxPendingSessions wait for that, so authenticating again and
// again does not pile sessions up. Sessions of one agent ID coexist.
func (m *SessionManager) CreateSession(agentID string, metadata *pb.AgentMetadata) string {

	// Generate a random, 32-byte session token
	token := generateSessionToken()

	session := domain.NewSession(agentID, metadata, m.ttl)
	if pendingEnd := session.CreatedAt.Add(PendingSessionTTL); pendingEnd.Before(session.ExpiresAt) {
		session.ExpiresAt = pendingEnd
	}

	// Store the session in-memory
	m.mu.Lock()
	if len(m.pending) >= MaxPendingSessions {
		m.dropOldestPendingLocked()
	}
	m.sessions[token] = session
	m.pending[token] = struct{}{}
	m.mu.Unlock()

	return token
}

// dropOldestPendingLocked removes the oldest session not yet registered.
// It scans the pending sessions: it runs only when MaxPendingSessions is
// reached, which a working site never does.
func (m *SessionManager) dropOldestPendingLocked() {
	var oldTok string
	var oldAt time.Time
	for tok := range m.pending {
		s := m.sessions[tok]
		if s == nil {
			delete(m.pending, tok)
			continue
		}
		if oldTok == "" || s.CreatedAt.Before(oldAt) {
			oldTok, oldAt = tok, s.CreatedAt
		}
	}
	if oldTok != "" {
		delete(m.pending, oldTok)
		delete(m.sessions, oldTok)
	}
}

// ValidateSession checks whether a session token is valid and not expired.
// If expired, the session is deleted. Returns the session object if valid.
// The entire check-and-delete runs under a single write lock to prevent a
// TOCTOU race where CleanupExpired could delete the session between the
// existence check and the expiry-triggered delete.
func (m *SessionManager) ValidateSession(token string) (*domain.Session, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	session, exists := m.sessions[token]
	if !exists {
		return nil, false
	}
	if session.IsExpired() {
		delete(m.pending, token)
		delete(m.sessions, token)
		return nil, false
	}
	return session, true
}

// LinkPeerID binds a libp2p peer ID to an existing session.
// Called from handleAgentRegister with the authenticated libp2p peer of the
// registration request. After this call, ValidateSession returns a session with
// a non-zero PeerID, enabling O(1) agent lookup in the hot heartbeat and
// routing-signal handlers without scanning the entire agent registry.
// Returns false if the token is unknown, already expired, or already bound to a
// different peer.
func (m *SessionManager) LinkPeerID(token string, id peer.ID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	session, exists := m.sessions[token]
	if !exists || session.IsExpired() {
		return false
	}
	// A session belongs to the first peer that registers with it. Re-linking
	// the same peer is fine; switching to a different peer is refused.
	if session.PeerID != "" && session.PeerID != id {
		return false
	}
	if session.PeerID == "" {
		// Registered: the session now lives its full TTL.
		session.ExpiresAt = session.CreatedAt.Add(m.ttl)
		delete(m.pending, token)
	}
	session.PeerID = id
	return true
}

// DeleteSession removes a session
func (m *SessionManager) DeleteSession(token string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.pending, token)
	delete(m.sessions, token)
}

// CleanupExpired iterates over all sessions and deletes any that have expired.
func (m *SessionManager) CleanupExpired() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	count := 0
	for token, session := range m.sessions {
		if session.IsExpired() {
			delete(m.pending, token)
			delete(m.sessions, token)
			count++
		}
	}
	return count
}

// generateSessionToken creates a cryptographically random 32-byte hexadecimal session token.
// Panics if the OS CSPRNG is unavailable — a broken entropy source is not a recoverable
// condition and issuing a weak or duplicate token would be a silent security failure.
func generateSessionToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	return hex.EncodeToString(b)
}
