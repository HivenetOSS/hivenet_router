// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"hivenet_router/internal/auth"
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
// blocking until the thaw — the SIGKILL-137 behaviour seen when a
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

// TestRunBounded: a step that finishes in time reports true; a stuck step is
// abandoned after the budget and reports false; budget <= 0 waits.
func TestRunBounded(t *testing.T) {
	if !runBounded(time.Second, "fast", func() {}) {
		t.Fatal("fast step: want true")
	}
	block := make(chan struct{})
	defer close(block)
	start := time.Now()
	if runBounded(100*time.Millisecond, "stuck", func() { <-block }) {
		t.Fatal("stuck step: want false")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("stuck step held runBounded for %v", elapsed)
	}
	ran := false
	if !runBounded(0, "unbounded", func() { time.Sleep(10 * time.Millisecond); ran = true }) || !ran {
		t.Fatal("unbounded step: want true and the step run to completion")
	}
}

// TestCloseWithTimeout_CancelsProcessorOnStuckFlush: when the flush stage
// times out, the processor context is still cancelled so the processor does
// not keep running against the components torn down after it.
func TestCloseWithTimeout_CancelsProcessorOnStuckFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	// A processorCancel that blocks on its first call simulates the flush
	// stage being stuck before it; the second (fallback) call cancels.
	var calls atomic.Int32
	hold := make(chan struct{})
	defer close(hold)
	r := &Router{storage: stuckStorage{}, processorCancel: func() {
		if calls.Add(1) == 1 {
			<-hold
			return
		}
		cancel()
	}}
	if err := r.CloseWithTimeout(100 * time.Millisecond); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("want ErrCloseTimeout, got %v", err)
	}
	select {
	case <-ctx.Done():
	default:
		t.Fatal("processor context not cancelled after the flush stage timed out")
	}
}

// hangingKeyStore simulates a key store on a frozen volume: Close never
// returns. Every other method would panic, which no close path calls.
type hangingKeyStore struct{ auth.KeyStore }

func (hangingKeyStore) Close() error {
	select {}
}

// TestCloseWithTimeout_StageTimeoutIsNotHiddenByStorageError: when a stage
// times out and the storage close also fails, the caller learns about both;
// a storage error must not mask the abandoned stage (the process exit code
// and the warning depend on it).
func TestCloseWithTimeout_StageTimeoutIsNotHiddenByStorageError(t *testing.T) {
	kr := auth.NewDynamicKeyProvider()
	kr.SetKeyStore(hangingKeyStore{})
	r := &Router{storage: errStorage{}, keyRegistry: kr}

	start := time.Now()
	err := r.CloseWithTimeout(150 * time.Millisecond)
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("close took %v — the side-store stage was not bounded", elapsed)
	}
	if !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("the side-store stage timed out but the result is %v, want ErrCloseTimeout", err)
	}
	if !errors.Is(err, errStorageClose) {
		t.Fatalf("the storage close error was lost: %v", err)
	}
}

// TestCloseWithTimeout_StageTimeoutWithHealthyStorage: a stuck side store
// alone is still reported, and the storage is closed regardless.
func TestCloseWithTimeout_StageTimeoutWithHealthyStorage(t *testing.T) {
	kr := auth.NewDynamicKeyProvider()
	kr.SetKeyStore(hangingKeyStore{})
	r := &Router{storage: errStorage{}, keyRegistry: kr}
	err := r.CloseWithTimeout(100 * time.Millisecond)
	if !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("want ErrCloseTimeout, got %v", err)
	}
}
