// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	pb "hivenet_router/proto"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

func testPeerID(t *testing.T) peer.ID {
	t.Helper()
	k, _, err := crypto.GenerateEd25519Key(nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// An agent's router report keeps only libp2p peer IDs; one with more of
// them than a site may have routers is ignored whole, never trimmed.
func TestSanitizeRouterReport(t *testing.T) {
	in := map[string]int64{"fake-1": 1, "router\nINFO forged": 2, "": 3}
	for i := 0; i < maxSiteRouters; i++ {
		in[testPeerID(t).String()] = int64(i)
	}
	out, dropped := sanitizeRouterReport(in)
	if len(out) != maxSiteRouters || dropped != 3 {
		t.Fatalf("kept %d dropped %d, want %d and 3", len(out), dropped, maxSiteRouters)
	}
	in[testPeerID(t).String()] = 1
	if out, dropped := sanitizeRouterReport(in); out != nil || dropped == 0 {
		t.Fatalf("a report with %d peer IDs was trimmed to %d, want ignored", maxSiteRouters+1, len(out))
	}
}

// A report with too many routers leaves the agent's earlier report alone:
// a live router must not read as one the agent left.
func TestRoutingSignals_OversizedReportIgnored(t *testing.T) {
	agentID := testPeerID(t)
	r := &Router{sessionManager: auth.NewSessionManager(time.Hour), agents: NewAgentRegistry()}
	token := r.sessionManager.CreateSession("agent-x", &pb.AgentMetadata{Model: "m", Capacity: 1})
	if !r.sessionManager.LinkPeerID(token, agentID) {
		t.Fatal("LinkPeerID failed")
	}
	a := domain.NewAgent(agentID, domain.AgentMetadata{Model: "m", Capacity: 1}, token)
	r.agents.Register(a)
	live := testPeerID(t).String()
	a.SetRouterReport(map[string]int64{live: 1})

	routers := map[string]int64{}
	for i := 0; i < maxSiteRouters+5; i++ {
		routers[testPeerID(t).String()] = 1
	}
	body, _ := json.Marshal(map[string]any{"session_token": token, "routers": routers})
	rec := httptest.NewRecorder()
	r.handleRoutingSignals(rec, from(agentID, httptest.NewRequest(http.MethodPost, "/routing-signals", strings.NewReader(string(body)))))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if fresh, connected := a.ConnectedTo(live); !fresh || !connected {
		t.Fatalf("after an oversized report the live router reads fresh=%v connected=%v", fresh, connected)
	}
}

// A routing signal listing thousands of made-up routers is stored trimmed.
func TestRoutingSignals_RouterReportTrimmed(t *testing.T) {
	agentID := testPeerID(t)
	r := &Router{sessionManager: auth.NewSessionManager(time.Hour), agents: NewAgentRegistry()}
	token := r.sessionManager.CreateSession("agent-x", &pb.AgentMetadata{Model: "m", Capacity: 1})
	if !r.sessionManager.LinkPeerID(token, agentID) {
		t.Fatal("LinkPeerID failed")
	}
	a := domain.NewAgent(agentID, domain.AgentMetadata{Model: "m", Capacity: 1}, token)
	r.agents.Register(a)

	routers := map[string]int64{}
	for i := 0; i < 5000; i++ {
		routers[fmt.Sprintf("fake-%d", i)] = 1
	}
	real := testPeerID(t).String()
	routers[real] = 2
	body, _ := json.Marshal(map[string]any{"session_token": token, "routers": routers})
	rec := httptest.NewRecorder()
	r.handleRoutingSignals(rec, from(agentID, httptest.NewRequest(http.MethodPost, "/routing-signals", strings.NewReader(string(body)))))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	got := a.ReportedRouters()
	if len(got) != 1 || got[0] != real {
		t.Fatalf("stored routers %v, want only the peer ID %s", got, real)
	}
	if a.MarkRouterReportTrimmed() {
		t.Error("the trimmed report was not recorded on the agent (the warning would repeat)")
	}
}

// countingBody yields n bytes of 'a' and counts what was read.
type countingBody struct{ left, read int64 }

func (c *countingBody) Read(p []byte) (int, error) {
	if c.left == 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), c.left)
	for i := int64(0); i < n; i++ {
		p[i] = 'a'
	}
	c.left -= n
	c.read += n
	return int(n), nil
}

// The three agent control messages are read before the session check, so
// their size is bounded for any peer.
func TestAgentControlBodiesBounded(t *testing.T) {
	r := &Router{sessionManager: auth.NewSessionManager(time.Hour), agents: NewAgentRegistry()}
	for name, h := range map[string]http.HandlerFunc{
		"/register": r.handleAgentRegister, "/heartbeat": r.handleAgentHeartbeat, "/routing-signals": r.handleRoutingSignals,
	} {
		body := &countingBody{left: 64 << 20}
		in := io.MultiReader(strings.NewReader(`{"session_token":"`), body, strings.NewReader(`"}`))
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, name, in))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", name, rec.Code)
		}
		if body.read > 2*maxAgentControlBody {
			t.Errorf("%s: read %d bytes of a 64 MiB body, want at most about %d", name, body.read, maxAgentControlBody)
		}
	}
}

func TestValidAgentID(t *testing.T) {
	// What an operator may have chosen before the limits is still accepted.
	for _, v := range []string{"", "acme-0", "dep_1.2:3", "my deployment", "déploiement-1", strings.Repeat("x", maxAgentIDLen)} {
		if !validAgentID(v) {
			t.Errorf("%q refused", v)
		}
	}
	for _, v := range []string{strings.Repeat("x", maxAgentIDLen+1), "a\nb", "a\x00b", "bad\xffutf8"} {
		if validAgentID(v) {
			t.Errorf("%q accepted", v)
		}
	}
}

// A non-streaming agent answer above the cap is refused, not buffered; the
// cap may be the largest integer; the buffer is sized from the declared
// length, so an answer is not held in a buffer that doubled past it.
func TestReadAgentBodyCapped(t *testing.T) {
	p := &RequestProcessor{}
	WithMaxResponseBytes(1024)(p)
	if b, err := p.readAgentBody(strings.NewReader(strings.Repeat("a", 1024)), 1024); err != nil || len(b) != 1024 {
		t.Fatalf("1024 bytes at a 1024 cap: %d, %v", len(b), err)
	}
	body := &countingBody{left: 1 << 30}
	if _, err := p.readAgentBody(body, -1); err != errResponseTooLarge {
		t.Fatalf("1 GiB answer of unknown length: err %v, want errResponseTooLarge", err)
	}
	if body.read > 4096 {
		t.Fatalf("read %d bytes of a 1 GiB answer at a 1024 cap", body.read)
	}
	// A declared length above the cap is refused before anything is read.
	declared := &countingBody{left: 1 << 30}
	if _, err := p.readAgentBody(declared, 1<<30); err != errResponseTooLarge || declared.read != 0 {
		t.Fatalf("declared 1 GiB: err %v after reading %d bytes, want refused unread", err, declared.read)
	}
	// A declared length that lies low does not get the body past the cap.
	lying := &countingBody{left: 1 << 20}
	if _, err := p.readAgentBody(lying, 10); err != errResponseTooLarge {
		t.Fatalf("1 MiB declared as 10 bytes: err %v, want errResponseTooLarge", err)
	}
	var tl *responseTooLargeError
	if err := p.tooLargeError(); !errors.As(err, &tl) || tl.Code != domain.ErrCodeBackendError {
		t.Fatalf("too-large error %v, want backend_error (502)", err)
	}

	huge := &RequestProcessor{}
	WithMaxResponseBytes(math.MaxInt64)(huge)
	if b, err := huge.readAgentBody(strings.NewReader("hello"), 5); err != nil || string(b) != "hello" {
		t.Fatalf("cap at the largest integer: %q, %v", b, err)
	}

	// Sized from the declared length: no doubling past the answer.
	big := &RequestProcessor{}
	const n = 24 << 20
	b, err := big.readAgentBody(&countingBody{left: n}, n)
	if err != nil || len(b) != n {
		t.Fatalf("24 MiB answer: %d bytes, %v", len(b), err)
	}
	if cap(b) > n+n/8 {
		t.Fatalf("a %d MiB answer is held in a %d MiB buffer", n>>20, cap(b)>>20)
	}
}
