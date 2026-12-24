// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

// Hold at zero per pool: a reserved key's request is held for its own
// replicas and released only by them, and the holds of a model are shared
// fairly among the key owners waiting for it.

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/auth"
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

// TestWakeHold_ReservedWithItsOwnProviderIsNotHeld checks that a dedicated
// request whose key names the client's own provider account (BYOK) is not
// held when its pool is empty: dedicated replicas do not scale to zero, so
// an empty pool means they are down, and the request goes to the processor
// at once, which sends it to the provider. The same key of the shared pool
// is still held: its model is waking.
func TestWakeHold_ReservedWithItsOwnProviderIsNotHeld(t *testing.T) {
	keys := func(reservation string) *auth.DynamicKeyProvider {
		k := auth.NewDynamicKeyProvider()
		h := sha256.Sum256([]byte(redirectKey))
		if err := k.Upsert("1", auth.DynamicKeyEntry{
			ID: "key-1", KeyHash: hex.EncodeToString(h[:]), Owner: "acme", Name: "k", Enabled: true,
			Quota: auth.QuotaLimits{RequestsPerMinute: 1000}, Reservation: reservation,
			ExternalFallback: &auth.ExternalFallback{Provider: "openai", Model: "gpt-x", APIKey: auth.NewSecret("sk-x")},
		}); err != nil {
			t.Fatal(err)
		}
		return k
	}

	s := newWakeSiteKeys(t, noKeepAlive, 10, fleetDoc(1), nil, nil, keys("acme"))
	done := sendAsync(s.testSite, chatPath, chatBody, bearer())
	p := serveOne(t, s.testSite) // fails when the request is held: it never gets here
	if p.ExternalFallback == nil || p.Pool != "acme" {
		t.Fatalf("reached the processor with fallback %v in pool %q, want acme's request with its provider", p.ExternalFallback != nil, p.Pool)
	}
	if w := result(t, done); w.Code != http.StatusOK {
		t.Fatalf("got %d %s, want 200", w.Code, w.Body)
	}
	if d := s.holder.Demand(); len(d) != 0 {
		t.Errorf("demand = %v, want none: the request was not held", d)
	}

	// The shared pool: the model is waking, the request waits for it.
	s = newWakeSiteKeys(t, noKeepAlive, 10, fleetDoc(1), nil, nil, keys(""))
	sendAsync(s.testSite, chatPath, chatBody, bearer())
	s.waitHeld(t, "m", 1)
}

// TestPoolKey_ModelNameCannotNameAnotherPool checks that a model name cannot
// carry the separator that builds a pool key: "m" + separator + "acme" in
// the shared pool would be the key of acme's own pool for model m, and its
// holds and slots would be counted there. Such a name is refused before
// anything is held, queued or counted for it.
func TestPoolKey_ModelNameCannotNameAnotherPool(t *testing.T) {
	s := newWakeSiteKeys(t, noKeepAlive, 10, fleetDoc(1), nil, nil, reservedKeys(t))
	shared := map[string]string{"Authorization": "Bearer " + otherKey} // key-2: no reservation, no allowlist
	for _, model := range []string{`m\u001facme`, `m\u001e`, `m\u0000`} {
		body := []byte(`{"model":"` + model + `","messages":[{"role":"user","content":"hello"}],"max_tokens":5}`)
		w := result(t, sendAsync(s.testSite, chatPath, body, shared))
		if w.Code != http.StatusBadRequest {
			t.Errorf("model %s: got %d %s, want 400", model, w.Code, w.Body)
		}
	}
	select {
	case p := <-s.queue:
		t.Fatalf("request %s for model %q reached the processor", p.ID, p.Request.Model)
	default:
	}
	if d := s.holder.Demand(); len(d) != 0 {
		t.Errorf("demand = %v, want none", d)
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
