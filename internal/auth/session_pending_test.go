// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	pb "hivenet_router/proto"
)

// Authenticating keeps nothing on the router: the token carries the session,
// which is created only when the agent registers. So a flood of
// authentications, under any agent IDs, costs no memory and cannot push
// another agent's session out.
func TestSessions_NothingKeptBeforeRegistration(t *testing.T) {
	m := NewSessionManager(time.Hour)
	md := &pb.AgentMetadata{Model: "m", Region: "eu", Tags: []string{"a", "b"}}
	victim := m.CreateSession("agent-victim", md)

	// Another agent floods, also signing the victim's own ID.
	for i := 0; i < 20000; i++ {
		m.CreateSession(fmt.Sprintf("agent-flood-%d", i), md)
		m.CreateSession("agent-victim", md)
	}
	if n := len(m.sessions); n != 0 {
		t.Fatalf("%d sessions stored after 40,000 authentications and no registration, want 0", n)
	}

	// The victim's token is still good, whatever the flood did.
	s, ok := m.ValidateSession(victim)
	if !ok || s.AgentID != "agent-victim" || s.PeerID != "" || !proto.Equal(s.Metadata, md) {
		t.Fatalf("the victim's token after the flood: ok=%v session=%+v", ok, s)
	}
	if d := time.Until(s.ExpiresAt); d > PendingSessionTTL || d < PendingSessionTTL-5*time.Second {
		t.Fatalf("an unregistered token expires in %v, want about %v", d, PendingSessionTTL)
	}
	if !m.LinkPeerID(victim, peer.ID("victim-peer")) {
		t.Fatal("the victim cannot register after the flood")
	}
	s, ok = m.ValidateSession(victim)
	if !ok || s.PeerID != peer.ID("victim-peer") || len(m.sessions) != 1 {
		t.Fatalf("after registration: ok=%v peer=%q sessions=%d", ok, s.PeerID, len(m.sessions))
	}
	if d := time.Until(s.ExpiresAt); d < time.Hour-time.Minute {
		t.Fatalf("a registered session expires in %v, want about 1h", d)
	}
}

// A session belongs to the first peer that registers with its token; the
// same peer may register again with it, another peer may not.
func TestSessions_TokenBelongsToTheFirstPeer(t *testing.T) {
	m := NewSessionManager(time.Hour)
	token := m.CreateSession("agent-x", &pb.AgentMetadata{Model: "m"})
	if !m.LinkPeerID(token, peer.ID("p1")) {
		t.Fatal("the first peer cannot register")
	}
	if !m.LinkPeerID(token, peer.ID("p1")) {
		t.Fatal("the first peer cannot register again with its token")
	}
	if m.LinkPeerID(token, peer.ID("p2")) {
		t.Fatal("a second peer registered with the first peer's token")
	}
	// A deleted session stays deleted: its token, still young enough to
	// register, neither validates nor registers again.
	m.DeleteSession(token)
	if _, ok := m.ValidateSession(token); ok {
		t.Fatal("a deleted session's token still validates")
	}
	if m.LinkPeerID(token, peer.ID("p1")) {
		t.Fatal("a deleted session's token registers again")
	}
	if len(m.sessions) != 0 || len(m.revoked) != 1 {
		t.Fatalf("%d sessions, %d revoked tokens; want 0 and 1", len(m.sessions), len(m.revoked))
	}
}

// A registered session expires after the session TTL and is cleaned up; the
// note that a deleted token is revoked goes with it.
func TestSessions_RegisteredSessionsExpire(t *testing.T) {
	m := NewSessionManager(60 * time.Millisecond)
	a := m.CreateSession("a", &pb.AgentMetadata{Model: "m"})
	b := m.CreateSession("b", &pb.AgentMetadata{Model: "m"})
	c := m.CreateSession("c", &pb.AgentMetadata{Model: "m"})
	for i, tok := range []string{a, b, c} {
		if !m.LinkPeerID(tok, peer.ID(fmt.Sprintf("p%d", i))) {
			t.Fatal("LinkPeerID failed")
		}
	}
	m.DeleteSession(c)
	time.Sleep(90 * time.Millisecond)
	if _, ok := m.ValidateSession(a); ok {
		t.Error("an expired session validates")
	}
	if n := m.CleanupExpired(); n != 1 { // b; a was removed by its failed validation
		t.Errorf("CleanupExpired = %d, want 1", n)
	}
	if len(m.sessions) != 0 || len(m.revoked) != 0 {
		t.Errorf("%d sessions and %d revoked tokens left after expiry", len(m.sessions), len(m.revoked))
	}
}

// Only a token this manager issued, unchanged and not expired, is valid.
func TestSessions_ForgedTokensRefused(t *testing.T) {
	m := NewSessionManager(time.Hour)
	token := m.CreateSession("agent-x", &pb.AgentMetadata{Model: "m"})
	enc := base64.RawURLEncoding

	// From another router (another key).
	if _, ok := NewSessionManager(time.Hour).ValidateSession(token); ok {
		t.Error("a token signed by another manager is valid")
	}
	// A changed payload: the agent claims another ID.
	body, sig, _ := strings.Cut(strings.TrimPrefix(token, tokenPrefix), ".")
	payload, _ := enc.DecodeString(body)
	payload[len(payload)-1] ^= 1
	if _, ok := m.ValidateSession(tokenPrefix + enc.EncodeToString(payload) + "." + sig); ok {
		t.Error("a token with a changed payload is valid")
	}
	// Expired: signed by this manager, but past its time.
	old := binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(-time.Second).UnixNano()))
	old = append(old, make([]byte, 8)...)
	old = binary.BigEndian.AppendUint16(old, 1)
	old = append(old, 'a')
	expired := tokenPrefix + enc.EncodeToString(old) + "." + enc.EncodeToString(m.sign(old))
	if _, ok := m.ValidateSession(expired); ok {
		t.Error("an expired token is valid")
	}
	if m.LinkPeerID(expired, peer.ID("p")) {
		t.Error("an expired token registers")
	}
	// Garbage, the old random format, an oversized value.
	for _, bad := range []string{"", "s1.", "s1.a.b", strings.Repeat("ab", 32), tokenPrefix + strings.Repeat("A", maxTokenLen)} {
		if _, ok := m.ValidateSession(bad); ok {
			t.Errorf("token %.20q... is valid", bad)
		}
		if m.LinkPeerID(bad, peer.ID("p")) {
			t.Errorf("token %.20q... registers", bad)
		}
	}
	if len(m.sessions) != 0 {
		t.Fatalf("%d sessions stored by refused tokens", len(m.sessions))
	}
}

// Fields the schema does not know are not carried in the token nor kept in
// the session: only what was validated is.
func TestSessions_UnknownFieldsNotKept(t *testing.T) {
	m := NewSessionManager(time.Hour)
	md := &pb.AgentMetadata{Model: "m"}
	// Field 999, length-delimited, 60 kB.
	unknown := append([]byte{0xba, 0x3e, 0xe0, 0xd4, 0x03}, make([]byte, 60000)...)
	md.ProtoReflect().SetUnknown(unknown)
	token := m.CreateSession("agent-x", md)
	if len(token) > 512 {
		t.Fatalf("the token is %d bytes: unknown fields are carried", len(token))
	}
	if !m.LinkPeerID(token, peer.ID("p")) {
		t.Fatal("LinkPeerID failed")
	}
	s, _ := m.ValidateSession(token)
	if n := len(s.Metadata.ProtoReflect().GetUnknown()); n != 0 || s.Metadata.Model != "m" {
		t.Fatalf("the session keeps %d bytes of unknown fields (model %q)", n, s.Metadata.Model)
	}
	if len(md.ProtoReflect().GetUnknown()) == 0 {
		t.Fatal("the caller's message was changed")
	}
}
