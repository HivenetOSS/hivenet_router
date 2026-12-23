// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	pb "hivenet_router/proto"
)

// Sessions of one agent ID coexist: with a shared secret any agent can sign
// any ID, so a new authentication must not cancel an earlier token. An
// unregistered session lives PendingSessionTTL, a registered one the full TTL.
func TestPendingSessions_SameIDCoexist(t *testing.T) {
	m := NewSessionManager(time.Hour)
	md := &pb.AgentMetadata{Model: "m"}
	victim := m.CreateSession("agent-x", md)
	for i := 0; i < 150; i++ {
		m.CreateSession("agent-x", md) // another agent signing the same ID
	}
	s, ok := m.ValidateSession(victim)
	if !ok {
		t.Fatal("authentications under the same agent ID cancelled an earlier session")
	}
	if d := time.Until(s.ExpiresAt); d > PendingSessionTTL || d < PendingSessionTTL-time.Second {
		t.Fatalf("unregistered session expires in %v, want %v", d, PendingSessionTTL)
	}
	if !m.LinkPeerID(victim, peer.ID("p1")) {
		t.Fatal("LinkPeerID failed")
	}
	if d := time.Until(s.ExpiresAt); d < time.Hour-time.Minute {
		t.Fatalf("registered session expires in %v, want about 1h", d)
	}
	if len(m.pending) != 150 {
		t.Fatalf("%d pending, want 150", len(m.pending))
	}
}

// Agent IDs minted at will cannot grow the pending sessions past
// MaxPendingSessions: the oldest is dropped.
func TestPendingSessions_TotalCap(t *testing.T) {
	m := NewSessionManager(time.Hour)
	md := &pb.AgentMetadata{Model: "m"}
	first := m.CreateSession("agent-0", md)
	for i := 1; i < MaxPendingSessions+500; i++ {
		m.CreateSession(fmt.Sprintf("agent-%d", i), md)
	}
	if n := len(m.sessions); n != MaxPendingSessions {
		t.Fatalf("%d sessions, want %d", n, MaxPendingSessions)
	}
	if len(m.pending) != MaxPendingSessions {
		t.Fatalf("%d pending entries, want %d", len(m.pending), MaxPendingSessions)
	}
	if _, ok := m.ValidateSession(first); ok {
		t.Fatal("the oldest pending session was kept")
	}
	// Registered sessions are never dropped by the cap.
	reg := m.CreateSession("registered", md)
	if !m.LinkPeerID(reg, peer.ID("p")) {
		t.Fatal("LinkPeerID failed")
	}
	for i := 0; i < MaxPendingSessions+10; i++ {
		m.CreateSession(fmt.Sprintf("flood-%d", i), md)
	}
	if _, ok := m.ValidateSession(reg); !ok {
		t.Fatal("the cap dropped a registered session")
	}
}
