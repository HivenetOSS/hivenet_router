// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"errors"
	"testing"
	"time"

	"hivenet_router/internal/storage"
)

// stuckStorage simulates a frozen storage volume: Close never returns.
type stuckStorage struct{ storage.RoutingStorage }

func (stuckStorage) Close() error {
	select {}
}

// errStorage returns a fixed error from Close.
type errStorage struct{ storage.RoutingStorage }

var errStorageClose = errors.New("storage close failed")

func (errStorage) Close() error { return errStorageClose }

// TestCloseWithTimeout_FaultedStorage: a close on a storage that does not
// answer within the budget must return ErrCloseTimeout promptly instead of
// blocking until the thaw — the SIGKILL-137 behaviour HAI-404 saw when a
// router whose store was faulted sat "Terminating" until the volume came
// back.
func TestCloseWithTimeout_FaultedStorage(t *testing.T) {
	r := &Router{storage: stuckStorage{}}
	start := time.Now()
	err := r.CloseWithTimeout(200 * time.Millisecond)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("want ErrCloseTimeout, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("close took %v — the budget did not bound the storage steps", elapsed)
	}
}

// TestCloseWithTimeout_HealthyStorage: a storage that answers within the
// budget closes as usual and its error propagates to the caller.
func TestCloseWithTimeout_HealthyStorage(t *testing.T) {
	r := &Router{storage: errStorage{}}
	err := r.CloseWithTimeout(5 * time.Second)
	if !errors.Is(err, errStorageClose) {
		t.Fatalf("want the storage error to propagate, got %v", err)
	}
}
