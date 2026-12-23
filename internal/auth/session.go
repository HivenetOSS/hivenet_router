// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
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
// yet: the token it issues carries the agent's ID and metadata, signed with
// a key only this process has, and the session is created when the agent
// registers with it (LinkPeerID), over a libp2p connection that proves who
// the agent is. So authenticating again and again costs the router no memory,
// and there is no table of waiting sessions to bound: a bound would have to
// drop someone or refuse someone, and with one shared secret any agent can
// make that someone another agent.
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
}

// PendingSessionTTL is how long an issued token can be used to register (or
// the session TTL, when that is shorter). An agent registers right after it
// authenticates.
const PendingSessionTTL = 2 * time.Minute

// tokenPrefix marks a token of this format; maxTokenLen bounds what is
// checked: a real token is well under it (the metadata is validated and
// bounded before a token is issued).
const (
	tokenPrefix = "s1."
	maxTokenLen = 32 << 10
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
	if metadata == nil {
		metadata = &pb.AgentMetadata{}
	}
	clean := proto.Clone(metadata).(*pb.AgentMetadata)
	clean.ProtoReflect().SetUnknown(nil)
	meta, err := proto.MarshalOptions{Deterministic: true}.Marshal(clean)
	if err != nil { // a message of plain fields always marshals
		panic(fmt.Sprintf("auth: marshal agent metadata: %v", err))
	}
	// expiry | nonce | len(agentID) | agentID | metadata
	payload := make([]byte, 0, 8+8+2+len(agentID)+len(meta))
	payload = binary.BigEndian.AppendUint64(payload, uint64(time.Now().Add(m.pendingTTL()).UnixNano()))
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	payload = append(payload, nonce[:]...)
	payload = binary.BigEndian.AppendUint16(payload, uint16(min(len(agentID), 1<<16-1)))
	payload = append(payload, agentID[:min(len(agentID), 1<<16-1)]...)
	payload = append(payload, meta...)
	enc := base64.RawURLEncoding
	return tokenPrefix + enc.EncodeToString(payload) + "." + enc.EncodeToString(m.sign(payload))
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
	if len(token) > maxTokenLen || !strings.HasPrefix(token, tokenPrefix) {
		return nil, false
	}
	body, sig, ok := strings.Cut(token[len(tokenPrefix):], ".")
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
	if len(payload) < 18 {
		return nil, false
	}
	expires := time.Unix(0, int64(binary.BigEndian.Uint64(payload[:8])))
	if time.Now().After(expires) {
		return nil, false
	}
	n := int(binary.BigEndian.Uint16(payload[16:18]))
	if len(payload) < 18+n {
		return nil, false
	}
	metadata := &pb.AgentMetadata{}
	if err := proto.Unmarshal(payload[18+n:], metadata); err != nil {
		return nil, false
	}
	return &domain.Session{
		AgentID:   string(payload[18 : 18+n]),
		Metadata:  metadata,
		CreatedAt: expires.Add(-m.pendingTTL()),
		ExpiresAt: expires,
	}, true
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

// CreateSignedSession opens the session of an agent that presented a signed
// token. Unlike CreateSession, the session is stored at once, before the
// agent registers: it carries the token's replica and key, which the checks
// at registration and a key removal need. It returns the session token and
// the session's lifetime: the configured TTL, or less when the agent token
// expires sooner. It refuses a token verified by a key that is not in use
// (SetAgentKeys): a key removed while the token was being verified never
// opens a session.
func (m *SessionManager) CreateSignedSession(agentID string, metadata *pb.AgentMetadata, signed SignedSession) (string, time.Duration, error) {
	token := generateSessionToken()
	ttl := m.ttl
	if left := time.Until(signed.Expires); left < ttl {
		ttl = left
	}
	s := domain.NewSession(agentID, metadata, ttl)
	s.Replica, s.KeyID = signed.Replica, signed.KeyID
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.agentKeys[signed.KeyID] {
		return "", 0, ErrAgentKeyRemoved
	}
	m.sessions[token] = s
	return token, ttl, nil
}

// TTL returns the configured session lifetime.
func (m *SessionManager) TTL() time.Duration { return m.ttl }

// SetAgentKeys records the agent token keys in use, and ends every session
// opened with a token that another key verified. It returns the peers those
// sessions were linked to, to disconnect. Sessions are only opened with a key
// in use and only ended here, under the same lock, so a session opened while
// a key is being removed ends too.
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
			delete(m.sessions, token)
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
	return m.issued(token)
}

// LinkPeerID creates the session of an issued token for the libp2p peer that
// registers with it, or confirms that an existing session is that peer's.
// Called from handleAgentRegister with the authenticated libp2p peer of the
// registration request. After this call, ValidateSession returns a session
// with a non-zero PeerID, enabling O(1) agent lookup in the hot heartbeat and
// routing-signal handlers without scanning the entire agent registry.
// Returns false if the token is unknown or expired, or its session is bound
// to a different peer.
func (m *SessionManager) LinkPeerID(token string, id peer.ID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if session, exists := m.sessions[token]; exists {
		if session.IsExpired() {
			return false
		}
		// A session belongs to the first peer that registers with it.
		// Re-linking the same peer is fine; another peer is refused. Only
		// a signed session (CreateSignedSession) is stored before a peer
		// registered with it.
		if session.PeerID == "" {
			session.PeerID = id
			return true
		}
		return session.PeerID == id
	}
	if _, revoked := m.revoked[sha256.Sum256([]byte(token))]; revoked {
		return false
	}
	issued, ok := m.issued(token)
	if !ok {
		return false
	}
	session := domain.NewSession(issued.AgentID, issued.Metadata, m.ttl)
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
		if session.IsExpired() {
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

// generateSessionToken creates a cryptographically random 32-byte hexadecimal
// session token, for a signed session (CreateSignedSession). Panics if the OS
// CSPRNG is unavailable: a broken entropy source is not a recoverable
// condition, and issuing a weak or duplicate token would be a silent security
// failure.
func generateSessionToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	return hex.EncodeToString(b)
}
