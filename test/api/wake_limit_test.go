// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

// The wake limits through the API: how many models an owner, and all owners
// together, may wake from zero per sliding hour. Only the request that
// starts a wake counts; joining one is free; a refused request wakes
// nothing; reserved pools are never limited.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/redirect"
	"hivenet_router/internal/wake"
)

// wakeLimitSite is a wake site with the wake limits on, recording the
// refusals by scope and the wakes started by model.
type wakeLimitSite struct {
	*wakeSite
	mu      sync.Mutex
	refused map[string]int
	started map[string]int
}

func newWakeLimitSite(t *testing.T, perOwner, total int, keys *auth.DynamicKeyProvider, edit ...func(*redirect.MapDoc)) *wakeLimitSite {
	t.Helper()
	ls := &wakeLimitSite{refused: map[string]int{}, started: map[string]int{}}
	var holder *wake.Holder
	cfg := noKeepAlive
	cfg.Gate = wake.NewGate(perOwner, total, nil, func(pool string) bool { return holder.Pending(pool) })
	cfg.OnWakeLimitRefused = func(scope string) { ls.mu.Lock(); ls.refused[scope]++; ls.mu.Unlock() }
	cfg.OnWakeStarted = func(model string) { ls.mu.Lock(); ls.started[model]++; ls.mu.Unlock() }
	// m, m2, m3 and m4 are placed here with scale_from_zero.
	doc := fleetDoc(1, placement("m2", redirect.KindChat, "b"), placement("m3", redirect.KindChat, "b"), placement("m4", redirect.KindChat, "b"))
	for _, e := range edit {
		e(&doc)
	}
	ls.wakeSite = newWakeSiteKeys(t, cfg, 10, doc, nil, nil, keys)
	holder = ls.holder
	return ls
}

func bodyFor(model string) []byte {
	return fmt.Appendf(nil, `{"model":%q,"messages":[{"role":"user","content":"hello"}],"max_tokens":5}`, model)
}

func otherBearer() map[string]string { return map[string]string{"Authorization": "Bearer " + otherKey} }

// assertWakeRefused checks a 429 wake_limit_exceeded with a Retry-After in
// the body and the header, between 30 s and an hour.
func assertWakeRefused(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429; body %s", w.Code, w.Body)
	}
	var env struct {
		Error struct {
			Code       string `json:"code"`
			RetryAfter int    `json:"retry_after"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != string(domain.ErrCodeWakeLimitExceeded) {
		t.Fatalf("body %s, want error code %s", w.Body, domain.ErrCodeWakeLimitExceeded)
	}
	ra, err := strconv.Atoi(w.Header().Get("Retry-After"))
	if err != nil || ra < 30 || ra > 3600 {
		t.Errorf("Retry-After %q, want 30..3600 seconds", w.Header().Get("Retry-After"))
	}
}

// One owner wakes models in turn and is stopped at its limit, with nothing
// held for the refused model, while another owner still wakes it.
func TestWakeLimit_PerOwner(t *testing.T) {
	s := newWakeLimitSite(t, 2, 0, testKeys(t))
	sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	s.waitHeld(t, "m", 1)
	sendAsync(s.testSite, chatPath, bodyFor("m2"), bearer())
	s.waitHeld(t, "m2", 1)

	w := send(s.testSite, chatPath, bodyFor("m3"), bearer())
	assertWakeRefused(t, w)
	if n := s.holder.Demand()["m3"]; n != 0 {
		t.Errorf("a refused request is in the demand for m3 (%d): it must wake nothing", n)
	}
	if s.recorded() != http.StatusTooManyRequests {
		t.Errorf("recorded status %d, want 429", s.recorded())
	}

	sendAsync(s.testSite, chatPath, bodyFor("m3"), otherBearer())
	s.waitHeld(t, "m3", 1)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refused[wake.ScopeOwner] != 1 || s.refused[wake.ScopeTotal] != 0 {
		t.Errorf("refusals %v, want one owner refusal", s.refused)
	}
	if s.started["m"] != 1 || s.started["m2"] != 1 || s.started["m3"] != 1 {
		t.Errorf("wakes started %v, want one each for m, m2, m3", s.started)
	}
}

// Requests that join a wake in progress are free, for any owner: the owner
// that started it can send more, and another owner joining keeps its own
// limit whole.
func TestWakeLimit_JoiningIsFree(t *testing.T) {
	s := newWakeLimitSite(t, 1, 0, testKeys(t))
	sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	s.waitHeld(t, "m", 1)
	for range 3 {
		sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	}
	sendAsync(s.testSite, chatPath, bodyFor("m"), otherBearer())
	s.waitHeld(t, "m", 5)
	// tenant-2 joined m for free: it can still wake m2.
	sendAsync(s.testSite, chatPath, bodyFor("m2"), otherBearer())
	s.waitHeld(t, "m2", 1)
	// tenant-1 used its one wake on m.
	assertWakeRefused(t, send(s.testSite, chatPath, bodyFor("m3"), bearer()))
}

// The limit for all owners together refuses whoever comes next.
func TestWakeLimit_Total(t *testing.T) {
	s := newWakeLimitSite(t, 0, 2, testKeys(t))
	sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	s.waitHeld(t, "m", 1)
	sendAsync(s.testSite, chatPath, bodyFor("m2"), otherBearer())
	s.waitHeld(t, "m2", 1)
	assertWakeRefused(t, send(s.testSite, chatPath, bodyFor("m3"), otherBearer()))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refused[wake.ScopeTotal] != 1 {
		t.Errorf("refusals %v, want one total refusal", s.refused)
	}
}

// Once the model woke, its next wake from zero counts again.
func TestWakeLimit_WakeCountsAgainAfterTheModelWoke(t *testing.T) {
	s := newWakeLimitSite(t, 2, 0, testKeys(t))
	done := sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	s.waitHeld(t, "m", 1)
	s.wakeUp("m")
	serveOne(t, s.testSite)
	if w := result(t, done); w.Code != http.StatusOK {
		t.Fatalf("first wake: %d %s", w.Code, w.Body)
	}
	// Back at zero: a new request starts (and counts) a new wake.
	s.mu.Lock()
	s.healthy["m"] = 0
	s.mu.Unlock()
	// The release ends the wake on a goroutine of its own; give it a moment.
	time.Sleep(50 * time.Millisecond)
	sendAsync(s.testSite, chatPath, bodyFor("m"), bearer())
	s.waitHeld(t, "m", 1)
	s.mu.Lock()
	n := s.started["m"]
	s.mu.Unlock()
	if n != 2 {
		t.Fatalf("wakes started for m = %d, want 2", n)
	}
	assertWakeRefused(t, send(s.testSite, chatPath, bodyFor("m2"), bearer()))
}

// A key with dedicated replicas is never limited: its owner pays for them.
func TestWakeLimit_ReservedPoolNeverLimited(t *testing.T) {
	s := newWakeLimitSite(t, 1, 1, reservedKeys(t)) // key-1 is reserved for acme
	for _, m := range []string{"m", "m2", "m3"} {
		sendAsync(s.testSite, chatPath, bodyFor(m), bearer())
		s.waitHeld(t, domain.PoolKey(m, "acme"), 1)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.refused) != 0 || len(s.started) != 0 {
		t.Errorf("a reserved pool was counted: refused %v, started %v", s.refused, s.started)
	}
}

// A request redirected to a warm sibling with a 307 is not counted here: it
// is counted where it is held.
func TestWakeLimit_RedirectedNotCounted(t *testing.T) {
	s := newWakeLimitSite(t, 1, 0, testKeys(t))
	if w := send(s.testSite, chatPath, chatBody, scoped("all")); w.Code != http.StatusTemporaryRedirect {
		t.Fatalf("status %d, want 307 to the sibling", w.Code)
	}
	sendAsync(s.testSite, chatPath, bodyFor("m2"), bearer())
	s.waitHeld(t, "m2", 1)
	// The control: the owner's one wake is m2's, so m3 is refused.
	assertWakeRefused(t, send(s.testSite, chatPath, bodyFor("m3"), bearer()))
}

// A cold start slower than the hold budget: the held request gets 503
// model_waking, and its client's retry, within the margin, joins the same
// wake instead of being refused (or counted) as a new one.
func TestWakeLimit_RetryAfterExpiredHoldJoins(t *testing.T) {
	s := newWakeLimitSite(t, 1, 0, testKeys(t), func(doc *redirect.MapDoc) {
		for i := range doc.Placements {
			if doc.Placements[i].Site == "b" && doc.Placements[i].Model == "m" {
				doc.Placements[i].HoldBudget = "100ms"
			}
		}
	})
	for attempt := 0; attempt < 2; attempt++ {
		w := send(s.testSite, chatPath, bodyFor("m"), bearer())
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), string(domain.ErrCodeModelWaking)) {
			t.Fatalf("attempt %d: %d %s, want 503 model_waking (held, then expired)", attempt, w.Code, w.Body)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started["m"] != 1 || len(s.refused) != 0 {
		t.Errorf("started %v refused %v, want one wake and no refusal", s.started, s.refused)
	}
}

// Without a limit the gate is off: the behaviour before wake limits.
func TestWakeLimit_OffByDefault(t *testing.T) {
	s := newWakeSite(t, api.WakeConfig{Budget: time.Minute, Gate: wake.NewGate(0, 0, nil, nil)}, 10,
		fleetDoc(1, placement("m2", redirect.KindChat, "b"), placement("m3", redirect.KindChat, "b")))
	for _, m := range []string{"m", "m2", "m3"} {
		sendAsync(s.testSite, chatPath, bodyFor(m), bearer())
		s.waitHeld(t, m, 1)
	}
}

// A request the hold limits refuse is not held, so it starts no wake: with
// room for one held request in all, another owner's request for a second
// model at zero gets 503 model_waking and its owner's single wake stays
// unused; once the slot frees, the same request starts its wake.
func TestWakeLimit_HoldFullStartsNoWake(t *testing.T) {
	s := newWakeLimitSite(t, 1, 0, testKeys(t))
	small := wake.NewHolder(wake.Limits{PerModel: 10, PerCaller: 10, Total: 1}, s.count, nil)
	small.SetPollInterval(time.Hour)
	cfg := noKeepAlive
	cfg.Gate = wake.NewGate(1, 0, nil, small.Pending)
	cfg.OnWakeLimitRefused = func(scope string) { s.mu.Lock(); s.refused[scope]++; s.mu.Unlock() }
	cfg.OnWakeStarted = func(model string) { s.mu.Lock(); s.started[model]++; s.mu.Unlock() }
	s.holder = small
	s.h.SetWake(small, cfg)

	sendAsync(s.testSite, chatPath, bodyFor("m"), otherBearer())
	s.waitHeld(t, "m", 1)

	w := send(s.testSite, chatPath, bodyFor("m2"), bearer())
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), string(domain.ErrCodeModelWaking)) {
		t.Fatalf("status %d body %s, want 503 model_waking (hold limit reached)", w.Code, w.Body)
	}
	s.mu.Lock()
	started := s.started["m2"]
	s.mu.Unlock()
	if started != 0 {
		t.Fatalf("a request the hold limits refused started a wake of m2 (%d)", started)
	}

	s.wakeUp("m")
	deadline := time.Now().Add(2 * time.Second)
	for small.Held() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the request held for m was not released")
		}
		time.Sleep(2 * time.Millisecond)
	}
	// tenant-1's one wake was not spent by the refused request.
	sendAsync(s.testSite, chatPath, bodyFor("m2"), bearer())
	s.waitHeld(t, "m2", 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started["m2"] != 1 || s.refused[wake.ScopeOwner] != 0 {
		t.Errorf("wakes started %v refusals %v, want m2 started once and no refusal", s.started, s.refused)
	}
}
