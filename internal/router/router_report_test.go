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
	"slices"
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
	r.handleRoutingSignals(rec, httptest.NewRequest(http.MethodPost, "/routing-signals", strings.NewReader(string(body))))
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
	r.handleRoutingSignals(rec, httptest.NewRequest(http.MethodPost, "/routing-signals", strings.NewReader(string(body))))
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

// A router the store does not know lowers every pool's share, so one pool's
// agents must not be able to report one alone; with a single pool they can,
// since they only lower their own share.
func TestReportedRouters_NeedTwoPools(t *testing.T) {
	r := &Router{agents: NewAgentRegistry()}
	realRouter, fake := testPeerID(t).String(), testPeerID(t).String()
	add := func(pool string, routers ...string) {
		a := domain.NewAgent(testPeerID(t), domain.AgentMetadata{Model: "m", ReservedFor: pool}, "tok")
		rep := map[string]int64{}
		for _, p := range routers {
			rep[p] = 0
		}
		a.SetRouterReport(rep)
		r.agents.Register(a)
	}

	add("orgA", realRouter)
	if got := r.reportedRouters(); !slices.Equal(got, []string{realRouter}) {
		t.Fatalf("one pool: got %v, want its router counted", got)
	}

	add("orgA", fake)
	add("orgB", realRouter)
	add("", realRouter)
	got := r.reportedRouters()
	if !slices.Contains(got, realRouter) {
		t.Errorf("a router reported by three pools is missing: %v", got)
	}
	if slices.Contains(got, fake) {
		t.Errorf("a router reported only by orgA's agent counts: %v", got)
	}

	add("orgB", fake) // a second pool reports it: it counts again
	if got := r.reportedRouters(); !slices.Contains(got, fake) {
		t.Errorf("a router reported by two pools is missing: %v", got)
	}
}

// A pool whose agents sent no fresh report still counts as a pool: else one
// reporting pool would look alone and its single report would count.
func TestReportedRouters_SilentPoolStillCounts(t *testing.T) {
	r := &Router{agents: NewAgentRegistry()}
	fake := testPeerID(t).String()
	a := domain.NewAgent(testPeerID(t), domain.AgentMetadata{Model: "m", ReservedFor: "orgA"}, "tok")
	a.SetRouterReport(map[string]int64{fake: 0})
	r.agents.Register(a)
	r.agents.Register(domain.NewAgent(testPeerID(t), domain.AgentMetadata{Model: "m", ReservedFor: "orgB"}, "tok")) // no report
	if got := r.reportedRouters(); slices.Contains(got, fake) {
		t.Errorf("orgA's report counts alone while orgB is registered without a report: %v", got)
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
	for _, v := range []string{"", "acme-0", "dep_1.2:3"} {
		if !validAgentID(v) {
			t.Errorf("%q refused", v)
		}
	}
	for _, v := range []string{strings.Repeat("x", maxAgentIDLen+1), "a b", "a\nb"} {
		if validAgentID(v) {
			t.Errorf("%q accepted", v)
		}
	}
}

// A non-streaming agent answer above the per-answer cap is refused, not
// buffered; the cap may be the largest integer.
func TestReadAgentBodyCapped(t *testing.T) {
	p := &RequestProcessor{}
	WithMaxResponseBytes(1024, 0)(p)
	if b, _, err := p.readAgentBody(strings.NewReader(strings.Repeat("a", 1024))); err != nil || len(b) != 1024 {
		t.Fatalf("1024 bytes at a 1024 cap: %d, %v", len(b), err)
	}
	body := &countingBody{left: 1 << 30}
	if _, _, err := p.readAgentBody(body); err != errResponseTooLarge {
		t.Fatalf("1 GiB answer: err %v, want errResponseTooLarge", err)
	}
	if body.read > 2048 {
		t.Fatalf("read %d bytes of a 1 GiB answer at a 1024 cap", body.read)
	}
	var fe *responseFinalError
	if err := p.bodyError(errResponseTooLarge); !errors.As(err, &fe) || fe.Code != domain.ErrCodeBackendError || !fe.Charge {
		t.Fatalf("too-large error %v, want a charged backend_error (502)", err)
	}

	huge := &RequestProcessor{}
	WithMaxResponseBytes(math.MaxInt64, math.MaxInt64)(huge)
	if b, _, err := huge.readAgentBody(strings.NewReader("hello")); err != nil || string(b) != "hello" {
		t.Fatalf("cap at the largest integer: %q, %v", b, err)
	}
}

// Large answers held at once are bounded in total: the one that would pass
// the total is refused, and room comes back when an answer is released.
func TestReadAgentBodyTotalCap(t *testing.T) {
	p := &RequestProcessor{}
	WithMaxResponseBytes(16<<20, 24<<20)(p)
	big := func() io.Reader { return &countingBody{left: 10 << 20} }

	b1, l1, err := p.readAgentBody(big())
	if err != nil || len(b1) != 10<<20 || l1 == nil {
		t.Fatalf("first: %d bytes, lease %v, err %v", len(b1), l1 != nil, err)
	}
	b2, l2, err := p.readAgentBody(big())
	if err != nil || len(b2) != 10<<20 {
		t.Fatalf("second: %d bytes, err %v", len(b2), err)
	}
	if _, _, err := p.readAgentBody(big()); err != errResponseBudget {
		t.Fatalf("third: err %v, want errResponseBudget", err)
	}
	var fe *responseFinalError
	if e := p.bodyError(errResponseBudget); !errors.As(e, &fe) || fe.Code != domain.ErrCodeNoCapacity || fe.Charge {
		t.Fatalf("budget error %v, want an uncharged no_capacity (503)", e)
	}
	// Small answers never touch the total.
	if _, l, err := p.readAgentBody(strings.NewReader("small")); err != nil || l != nil {
		t.Fatalf("small answer: lease %v, err %v", l != nil, err)
	}
	l1.release()
	l1.release() // idempotent
	if _, l3, err := p.readAgentBody(big()); err != nil {
		t.Fatalf("after a release: %v", err)
	} else {
		l3.release()
	}
	l2.release()
	if held := p.responseHeld.Load(); held != 0 {
		t.Fatalf("%d bytes still held after every release", held)
	}
}
