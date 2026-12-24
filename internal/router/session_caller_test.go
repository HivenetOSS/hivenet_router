// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/prefixindex"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "hivenet_router/proto"
)

// A session token is accepted only from the peer that registered with it:
// from another peer, or from no libp2p peer at all, the routing signals and
// the prefix state are refused (403), so a session token that leaked cannot
// be used from another machine to speak for its agent. A token not
// registered yet is refused too: only /register takes one.
func TestSessionToken_OnlyFromThePeerThatRegistered(t *testing.T) {
	agentID, other := testPeerID(t), testPeerID(t)
	r := &Router{sessionManager: auth.NewSessionManager(time.Hour), agents: NewAgentRegistry(), prefixIndex: prefixindex.New(prefixindex.Config{})}
	token := r.sessionManager.CreateSession("agent-x", &pb.AgentMetadata{Model: "m", Capacity: 1})
	if !r.sessionManager.LinkPeerID(token, agentID) {
		t.Fatal("LinkPeerID failed")
	}
	a := domain.NewAgent(agentID, domain.AgentMetadata{Model: "m", Capacity: 1}, token)
	r.agents.Register(a)
	fresh := r.sessionManager.CreateSession("agent-y", &pb.AgentMetadata{Model: "m", Capacity: 1}) // authenticated, not registered

	signals := func(tok string, caller peer.ID) int {
		body, _ := json.Marshal(map[string]any{"session_token": tok, "routers": map[string]int64{testPeerID(t).String(): 1}})
		req := httptest.NewRequest(http.MethodPost, "/routing-signals", strings.NewReader(string(body)))
		if caller != "" {
			req = from(caller, req)
		}
		rec := httptest.NewRecorder()
		r.handleRoutingSignals(rec, req)
		return rec.Code
	}
	prefix := func(tok string, caller peer.ID) int {
		req := httptest.NewRequest(http.MethodPost, "/prefix-state", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		if caller != "" {
			req = from(caller, req)
		}
		rec := httptest.NewRecorder()
		r.handlePrefixState(rec, req)
		return rec.Code
	}
	for name, call := range map[string]func(string, peer.ID) int{"routing signals": signals, "prefix state": prefix} {
		if code := call(token, agentID); code == http.StatusForbidden || code == http.StatusUnauthorized {
			t.Errorf("%s from the agent itself: %d, want it accepted", name, code)
		}
		if code := call(token, other); code != http.StatusForbidden {
			t.Errorf("%s from another peer with the agent's session token: %d, want 403", name, code)
		}
		if code := call(token, ""); code != http.StatusForbidden {
			t.Errorf("%s from no libp2p peer: %d, want 403", name, code)
		}
		if code := call(fresh, other); code != http.StatusForbidden {
			t.Errorf("%s with a session token that never registered: %d, want 403", name, code)
		}
	}
	if got := len(r.reportedRouters()); got != 1 {
		t.Errorf("the routers reported by agents: %d, want the 1 the agent sent itself (the other peer's report must not count)", got)
	}
}
