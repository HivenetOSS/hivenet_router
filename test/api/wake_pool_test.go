// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

// Hold at zero per pool: a reserved key's request is held for its own
// replicas and released only by them, and the holds of a model are shared
// fairly among the key owners waiting for it.

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/domain"
)

var acmeM = domain.PoolKey("m", "acme")

// TestWakeHold_ReservedHeldForItsOwnPool checks that a reserved request for
// a model scaled to zero is held (it used to fail at once), that a shared
// replica coming up does not release it, and that its own replica does.
func TestWakeHold_ReservedHeldForItsOwnPool(t *testing.T) {
	s := newWakeSiteKeys(t, noKeepAlive, 10, fleetDoc(1), nil, nil, reservedKeys(t))
	done := sendAsync(s.testSite, chatPath, chatBody, bearer()) // key-1, reserved for acme
	s.waitHeld(t, acmeM, 1)
	if n := s.holder.Demand()["m"]; n != 0 {
		t.Fatalf("shared pool demand = %d, want 0: the request is acme's", n)
	}

	s.wakeUp("m") // a shared replica: not acme's
	select {
	case p := <-s.queue:
		t.Fatalf("request %s released by a shared replica", p.ID)
	case <-time.After(100 * time.Millisecond):
	}

	s.wakeUp(acmeM)
	p := serveOne(t, s.testSite)
	if w := result(t, done); w.Code != http.StatusOK {
		t.Fatalf("got %d %s, want 200 from acme's woken replica", w.Code, w.Body)
	}
	if p.Pool != "acme" {
		t.Errorf("served in pool %q, want acme", p.Pool)
	}
	if d := s.holder.Demand(); len(d) != 0 {
		t.Errorf("demand after release = %v, want empty", d)
	}
}

// TestWakeHold_ReservedHeldWhileSharedIsUp checks that a healthy shared
// replica does not let a reserved request through to it: the reserved pool
// is at zero, so the request is held; the shared key is served at once.
func TestWakeHold_ReservedHeldWhileSharedIsUp(t *testing.T) {
	s := newWakeSiteKeys(t, noKeepAlive, 10, fleetDoc(1), nil, nil, reservedKeys(t))
	s.mu.Lock()
	s.healthy["m"] = 1
	s.mu.Unlock()

	shared := sendAsync(s.testSite, chatPath, chatBody, map[string]string{"Authorization": "Bearer " + otherKey})
	if p := serveOne(t, s.testSite); p.Pool != domain.SharedPool {
		t.Fatalf("shared request served in pool %q", p.Pool)
	}
	if w := result(t, shared); w.Code != http.StatusOK {
		t.Fatalf("shared request: %d %s", w.Code, w.Body)
	}

	reserved := sendAsync(s.testSite, chatPath, chatBody, bearer())
	s.waitHeld(t, acmeM, 1)
	s.wakeUp(acmeM)
	serveOne(t, s.testSite)
	if w := result(t, reserved); w.Code != http.StatusOK {
		t.Fatalf("reserved request: %d %s", w.Code, w.Body)
	}
}

// TestWakeHold_OwnersShareTheModel checks the fair share through the API:
// with two owners waiting, one owner cannot take more than half of the
// model's holds even while slots are free, and the other still gets in.
func TestWakeHold_OwnersShareTheModel(t *testing.T) {
	s := newWakeSite(t, noKeepAlive, 4, fleetDoc(1)) // key-1 tenant-1, key-2 tenant-2, both shared
	other := map[string]string{"Authorization": "Bearer " + otherKey}
	var dones []chan *httptest.ResponseRecorder
	dones = append(dones, sendAsync(s.testSite, chatPath, chatBody, bearer()))
	s.waitHeld(t, "m", 1)
	dones = append(dones, sendAsync(s.testSite, chatPath, chatBody, bearer()))
	s.waitHeld(t, "m", 2)
	dones = append(dones, sendAsync(s.testSite, chatPath, chatBody, other))
	s.waitHeld(t, "m", 3)

	// tenant-1 holds 2, its share of 4/2: refused although a slot is free.
	assertModelWaking(t, send(s.testSite, chatPath, chatBody, bearer()))
	// tenant-2 holds 1: the free slot is its own.
	dones = append(dones, sendAsync(s.testSite, chatPath, chatBody, other))
	s.waitHeld(t, "m", 4)

	s.wakeUp("m")
	for range 4 {
		serveOne(t, s.testSite)
	}
	for i, d := range dones {
		if w := result(t, d); w.Code != http.StatusOK {
			t.Fatalf("request %d: %d %s", i, w.Code, w.Body)
		}
	}
}
