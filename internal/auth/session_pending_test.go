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

// An agent that authenticates again and again keeps one unregistered
// session, which lives PendingSessionTTL until it registers.
func TestPendingSessions_OnePerAgent(t *testing.T) {
	m := NewSessionManager(time.Hour)
	md := &pb.AgentMetadata{Model: "m"}
	var last string
	for i := 0; i < 150; i++ {
		last = m.CreateSession("agent-x", md)
	}
	if n := len(m.sessions); n != 1 {
		t.Fatalf("%d sessions after 150 authentications of one agent, want 1", n)
	}
	s, ok := m.ValidateSession(last)
	if !ok {
		t.Fatal("the last session is not valid")
	}
	if d := time.Until(s.ExpiresAt); d > PendingSessionTTL || d < PendingSessionTTL-time.Second {
		t.Fatalf("unregistered session expires in %v, want %v", d, PendingSessionTTL)
	}

	// Registering gives it the full TTL, and a new authentication no longer
	// replaces it (the agent renews its session before it expires).
	if !m.LinkPeerID(last, peer.ID("p1")) {
		t.Fatal("LinkPeerID failed")
	}
	if d := time.Until(s.ExpiresAt); d < time.Hour-time.Minute {
		t.Fatalf("registered session expires in %v, want about 1h", d)
	}
	renewed := m.CreateSession("agent-x", md)
	if _, ok := m.ValidateSession(last); !ok {
		t.Fatal("a new authentication removed the registered session")
	}
	if _, ok := m.ValidateSession(renewed); !ok {
		t.Fatal("the renewed session is not valid")
	}
	// Another agent's pending session is untouched.
	other := m.CreateSession("agent-y", md)
	m.CreateSession("agent-x", md)
	if _, ok := m.ValidateSession(other); !ok {
		t.Fatal("agent-x's authentication removed agent-y's pending session")
	}
	if _, ok := m.ValidateSession(renewed); ok {
		t.Fatal("agent-x's older pending session is still valid")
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
