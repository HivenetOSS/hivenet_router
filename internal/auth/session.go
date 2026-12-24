// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"hivenet_router/internal/domain"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	pb "hivenet_router/proto"
)

// SessionManager issues session tokens to authenticated agents and keeps the
// sessions of the agents that registered.
//
// It keeps nothing for an agent that authenticated and has not registered
// yet: the token it issues carries the agent's ID and metadata (and, for a
// signed agent token, its replica, the key that verified it and its expiry),
// signed with a key only this process has, and the session is created when
// the agent registers with it (LinkPeerID), over a libp2p connection that
// proves who the agent is. So authenticating again and again costs the router
// no memory, whatever the agent authenticates with, and there is no table of
// waiting sessions to bound: a bound would have to drop someone or refuse
// someone.
type SessionManager struct {
	sessions map[string]*domain.Session // session token -> session of a registered agent
	// revoked holds the hash of each deleted session's token until the token
	// could no longer be used to register anyway, so a deleted session stays
	// deleted. Only the deletion of a registered session adds to it.
	revoked map[[sha256.Size]byte]time.Time
	mu      sync.RWMutex  // Protects concurrent access to sessions and revoked
	ttl     time.Duration // Default time-to-live for each session
	key     [32]byte      // signs the tokens this manager issues
	// agentKeys are the IDs of the agent token keys in use: a signed session
	// is opened only with a token one of them verified (see SetAgentKeys).
	agentKeys map[string]bool
	// retireGrace is how long after its end a signed session still answers
	// the control messages of the agent that registered with it (see
	// SetRetireGrace).
	retireGrace time.Duration
}

// PendingSessionTTL is how long an issued token can be used to register (or
// the session TTL, when that is shorter). An agent registers right after it
// authenticates.
const PendingSessionTTL = 2 * time.Minute

// tokenPrefix marks a session token issued with the shared JWT secret,
// signedTokenPrefix one issued for a signed agent token; maxTokenLen bounds
// what is checked: a real token is well under it (the metadata is validated
// and bounded before a token is issued).
const (
	tokenPrefix       = "s1."
	signedTokenPrefix = "s2."
	maxTokenLen       = 32 << 10
)

// NewSessionManager creates a new session manager with a TTL for sessions.
func NewSessionManager(ttl time.Duration) *SessionManager {
	m := &SessionManager{sessions: make(map[string]*domain.Session), revoked: make(map[[sha256.Size]byte]time.Time), ttl: ttl}
	if _, err := rand.Read(m.key[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	return m
}

// CreateSession issues the session token of an authenticated agent: the
// agent's ID, its metadata and an expiry (PendingSessionTTL), signed. The
// manager stores nothing until the agent registers with it (LinkPeerID).
// Fields the schema does not know are not kept.
func (m *SessionManager) CreateSession(agentID string, metadata *pb.AgentMetadata) string {
	return m.issue(tokenPrefix, agentID, metadata, nil)
}

// issue builds a session token: expiry | nonce | fields | metadata, signed.
// The fields are the agent ID and, for a signed agent token, the token's
// expiry, its replica and the key that verified it; each string is preceded
// by its length.
func (m *SessionManager) issue(prefix, agentID string, metadata *pb.AgentMetadata, signed *SignedSession) string {
	if metadata == nil {
		metadata = &pb.AgentMetadata{}
	}
	clean := proto.Clone(metadata).(*pb.AgentMetadata)
	clean.ProtoReflect().SetUnknown(nil)
	meta, err := proto.MarshalOptions{Deterministic: true}.Marshal(clean)
	if err != nil { // a message of plain fields always marshals
		panic(fmt.Sprintf("auth: marshal agent metadata: %v", err))
	}
	payload := make([]byte, 0, 64+len(agentID)+len(meta))
	payload = binary.BigEndian.AppendUint64(payload, uint64(time.Now().Add(m.pendingTTL()).UnixNano()))
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	payload = append(payload, nonce[:]...)
	str := func(v string) {
		v = v[:min(len(v), 1<<16-1)]
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(v)))
		payload = append(payload, v...)
	}
	str(agentID)
	if signed != nil {
		payload = binary.BigEndian.AppendUint64(payload, uint64(signed.Expires.UnixNano()))
		str(signed.Replica)
		str(signed.KeyID)
	}
	payload = append(payload, meta...)
	enc := base64.RawURLEncoding
	return prefix + enc.EncodeToString(payload) + "." + enc.EncodeToString(m.sign(payload))
}

// pendingTTL is how long an issued token can be used to register.
func (m *SessionManager) pendingTTL() time.Duration { return min(PendingSessionTTL, m.ttl) }

func (m *SessionManager) sign(payload []byte) []byte {
	h := hmac.New(sha256.New, m.key[:])
	h.Write(payload)
	return h.Sum(nil)
}

// issued checks a token this manager issued and that can still be used to
// register, and returns the session it describes (not stored, no peer).
func (m *SessionManager) issued(token string) (*domain.Session, bool) {
	if len(token) > maxTokenLen {
		return nil, false
	}
	signed := strings.HasPrefix(token, signedTokenPrefix)
	if !signed && !strings.HasPrefix(token, tokenPrefix) {
		return nil, false
	}
	body, sig, ok := strings.Cut(token[len(tokenPrefix):], ".") // both prefixes have this length
	if !ok {
		return nil, false
	}
	enc := base64.RawURLEncoding
	payload, err := enc.DecodeString(body)
	if err != nil {
		return nil, false
	}
	mac, err := enc.DecodeString(sig)
	if err != nil || !hmac.Equal(mac, m.sign(payload)) {
		return nil, false
	}
	if len(payload) < 16 {
		return nil, false
	}
	expires := time.Unix(0, int64(binary.BigEndian.Uint64(payload[:8])))
	if time.Now().After(expires) {
		return nil, false
	}
	rest := payload[16:]
	str := func() (string, bool) {
		if len(rest) < 2 {
			return "", false
		}
		n := int(binary.BigEndian.Uint16(rest))
		if len(rest) < 2+n {
			return "", false
		}
		v := string(rest[2 : 2+n])
		rest = rest[2+n:]
		return v, true
	}
	s := &domain.Session{CreatedAt: expires.Add(-m.pendingTTL()), ExpiresAt: expires}
	if s.AgentID, ok = str(); !ok {
		return nil, false
	}
	if signed {
		if len(rest) < 8 {
			return nil, false
		}
		s.TokenExpires = time.Unix(0, int64(binary.BigEndian.Uint64(rest)))
		rest = rest[8:]
		if s.Replica, ok = str(); !ok {
			return nil, false
		}
		if s.KeyID, ok = str(); !ok || s.KeyID == "" {
			return nil, false
		}
	}
	s.Metadata = &pb.AgentMetadata{}
	if err := proto.Unmarshal(rest, s.Metadata); err != nil {
		return nil, false
	}
	return s, true
}

// SignedSession is what a session opened with a signed agent token keeps:
// the token's replica, the key that verified it, and the token's expiry,
// which the session never outlives.
type SignedSession struct {
	Replica string
	KeyID   string
	Expires time.Time
}

// ErrAgentKeyRemoved refuses a signed session whose token was verified by
// a key that is no longer in use.
var ErrAgentKeyRemoved = errors.New("the key that signed this token was removed")

// CreateSignedSession issues the session token of an agent that presented a
// signed agent token. As with CreateSession nothing is stored until the agent
// registers: the session token carries the agent token's replica, its key
// and its expiry, signed, which the checks at registration and a key removal
// need. It returns the session token and the session's lifetime: the
// configured TTL, or less when the agent token expires sooner. It refuses a
// token verified by a key that is not in use (SetAgentKeys); a key removed
// between here and the registration is refused there (LinkPeerID).
func (m *SessionManager) CreateSignedSession(agentID string, metadata *pb.AgentMetadata, signed SignedSession) (string, time.Duration, error) {
	m.mu.RLock()
	inUse := m.agentKeys[signed.KeyID]
	m.mu.RUnlock()
	if !inUse {
		return "", 0, ErrAgentKeyRemoved
	}
	return m.issue(signedTokenPrefix, agentID, metadata, &signed), min(m.ttl, time.Until(signed.Expires)), nil
}

// TTL returns the configured session lifetime.
func (m *SessionManager) TTL() time.Duration { return m.ttl }

// SetAgentKeys records the agent token keys in use, and ends every session
// opened with a token that another key verified. It returns the peers those
// sessions were linked to, to disconnect. A session is only opened with a
// key in use (LinkPeerID checks it under the same lock) and only ended here,
// so a session opened while a key is being removed ends too.
func (m *SessionManager) SetAgentKeys(keyIDs []string) []peer.ID {
	live := make(map[string]bool, len(keyIDs))
	for _, id := range keyIDs {
		live[id] = true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.agentKeys = live
	var peers []peer.ID
	for token, s := range m.sessions {
		if s.KeyID == "" || live[s.KeyID] {
			continue
		}
		if s.PeerID != "" {
			peers = append(peers, s.PeerID)
		}
		delete(m.sessions, token)
	}
	return peers
}

// SignedSessions returns, for the sessions of registered agents that were
// opened with a signed agent token, how many each key verified and the
// soonest expiry among their agent tokens (zero when there is none).
func (m *SessionManager) SignedSessions() (byKey map[string]int, earliest time.Time) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byKey = map[string]int{}
	for _, s := range m.sessions {
		if s.KeyID == "" || s.IsExpired() {
			continue
		}
		byKey[s.KeyID]++
		if earliest.IsZero() || s.TokenExpires.Before(earliest) {
			earliest = s.TokenExpires
		}
	}
	return byKey, earliest
}

// DeletePeerSessions ends every session linked to the peer. As with
// DeleteSession, the token of a session ended here cannot be used to register
// again.
func (m *SessionManager) DeletePeerSessions(id peer.ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for token, s := range m.sessions {
		if s.PeerID == id {
			delete(m.sessions, token)
			if issued, young := m.issued(token); young {
				m.revoked[sha256.Sum256([]byte(token))] = issued.ExpiresAt
			}
		}
	}
}

// ValidateSession checks whether a session token is valid and not expired:
// the session of a registered agent, or a token this manager issued that can
// still be used to register (its session then has no PeerID, and is not
// stored). An expired session is deleted. The check-and-delete of a stored
// session runs under one write lock, so CleanupExpired cannot delete it in
// between.
func (m *SessionManager) ValidateSession(token string) (*domain.Session, bool) {
	m.mu.Lock()
	session, exists := m.sessions[token]
	if exists {
		if session.IsExpired() {
			if !m.retiringLocked(session) {
				delete(m.sessions, token)
			}
			m.mu.Unlock()
			return nil, false
		}
		m.mu.Unlock()
		return session, true
	}
	_, revoked := m.revoked[sha256.Sum256([]byte(token))]
	m.mu.Unlock()
	if revoked {
		return nil, false
	}
	s, ok := m.issued(token)
	if !ok || !m.keyInUse(s) {
		return nil, false
	}
	return s, true
}

// SetRetireGrace sets how long after its end the session of a signed agent
// token is still known as retiring (RetiringSession). An agent whose session
// ended may be finishing requests it got while the session was valid; it
// goes on sending heartbeats meanwhile, and an agent whose heartbeat is
// refused takes the router for lost and drops what it serves for it. 0, the
// default, ends a session at once. Call before the manager is used.
func (m *SessionManager) SetRetireGrace(d time.Duration) {
	m.mu.Lock()
	m.retireGrace = d
	m.mu.Unlock()
}

// retiringLocked reports whether an ended session is within its retire
// grace: a signed agent token's, registered, with its key still in use (a
// removed key is a revocation, with no grace). The caller holds m.mu.
func (m *SessionManager) retiringLocked(s *domain.Session) bool {
	return m.retireGrace > 0 && s.KeyID != "" && s.PeerID != "" && m.agentKeys[s.KeyID] &&
		time.Now().Before(s.ExpiresAt.Add(m.retireGrace))
}

// RetiringSession returns the session of token when it has ended (it is no
// longer valid: ValidateSession refuses it, and it cannot register) but is
// within its retire grace. The router answers such an agent's control
// messages without acting on them until it closes the agent's connection
// (DeleteSession then ends the grace).
func (m *SessionManager) RetiringSession(token string) (*domain.Session, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[token]
	if !ok || !s.IsExpired() || !m.retiringLocked(s) {
		return nil, false
	}
	return s, true
}

// keyInUse reports whether the key that verified a signed session's agent
// token is still in use; true for a session without one.
func (m *SessionManager) keyInUse(s *domain.Session) bool {
	if s.KeyID == "" {
		return true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.agentKeys[s.KeyID]
}

// LinkPeerID creates the session of an issued token for the libp2p peer that
// registers with it, or confirms that an existing session is that peer's.
// Called from handleAgentRegister with the authenticated libp2p peer of the
// registration request. After this call, ValidateSession returns a session
// with a non-zero PeerID, enabling O(1) agent lookup in the hot heartbeat and
// routing-signal handlers without scanning the entire agent registry.
// Returns false if the token is unknown or expired, its session is bound to
// a different peer, or, for a signed agent token, its key was removed or the
// agent token has expired.
func (m *SessionManager) LinkPeerID(token string, id peer.ID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if session, exists := m.sessions[token]; exists {
		// A session belongs to the first peer that registers with it.
		// Re-linking the same peer is fine; another peer is refused.
		return !session.IsExpired() && session.PeerID == id
	}
	if _, revoked := m.revoked[sha256.Sum256([]byte(token))]; revoked {
		return false
	}
	issued, ok := m.issued(token)
	if !ok {
		return false
	}
	ttl := m.ttl
	if issued.KeyID != "" {
		// Under the lock SetAgentKeys takes: a session is never opened with
		// a key that was just removed.
		if !m.agentKeys[issued.KeyID] {
			return false
		}
		if ttl = min(ttl, time.Until(issued.TokenExpires)); ttl <= 0 {
			return false
		}
	}
	session := domain.NewSession(issued.AgentID, issued.Metadata, ttl)
	session.Replica, session.KeyID, session.TokenExpires = issued.Replica, issued.KeyID, issued.TokenExpires
	session.PeerID = id
	m.sessions[token] = session
	return true
}

// DeleteSession removes a session. Its token cannot be used again, not even
// to register anew while it is still young enough for that.
func (m *SessionManager) DeleteSession(token string) {
	issued, young := m.issued(token)
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, token)
	if young {
		m.revoked[sha256.Sum256([]byte(token))] = issued.ExpiresAt
	}
}

// CleanupExpired iterates over all sessions and deletes any that have expired.
func (m *SessionManager) CleanupExpired() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	count := 0
	for token, session := range m.sessions {
		if session.IsExpired() && !m.retiringLocked(session) {
			delete(m.sessions, token)
			count++
		}
	}
	now := time.Now()
	for h, until := range m.revoked {
		if now.After(until) {
			delete(m.revoked, h)
		}
	}
	return count
}
