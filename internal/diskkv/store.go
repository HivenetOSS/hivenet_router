// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package diskkv is the router's boundary to its on-disk BadgerDB instances.
//
// BadgerDB writes its write-ahead log and value log through memory-mapped
// files. A store write is then a plain memory copy into mapped pages, and when
// the underlying volume is frozen or hung (a storage-system recovery,
// an fsfreeze) the page fault that copy triggers blocks the thread in the
// kernel. The Go runtime cannot see that: the thread looks like it is running
// Go code, so the next stop-the-world pause waits for it forever and every
// goroutine of the process stops, including the HTTP server that answers the
// liveness probe.
//
// Keeping Badger out of the router's own address space removes that failure
// mode: the Remote store runs Badger in a child process and the router only
// ever blocks on a pipe read that has a deadline. A stalled volume then makes
// the store unavailable (calls fail fast with ErrUnavailable) but the router
// keeps serving.
package diskkv

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrNotFound is returned by Get when the key does not exist.
	ErrNotFound = errors.New("diskkv: key not found")
	// ErrNoRewrite is returned by RunGC when there was nothing to reclaim.
	ErrNoRewrite = errors.New("diskkv: no value-log rewrite needed")
	// ErrTooLarge is returned by an atomic Apply whose batch does not fit one
	// transaction of the engine; nothing was written.
	ErrTooLarge = errors.New("diskkv: batch too large for one transaction")
	// ErrClosed is returned once the store has been closed.
	ErrClosed = errors.New("diskkv: store closed")
	// ErrUnavailable is returned by the Remote store when the storage process
	// is down, did not answer within the call timeout, or the circuit is open
	// after a recent timeout. The data on disk is untouched; the call may
	// succeed later.
	ErrUnavailable = errors.New("diskkv: storage unavailable")
)

// KV is one key/value pair returned by Scan.
type KV struct {
	Key   []byte
	Value []byte
}

// Op is one write in an Apply batch: a Set, or a Delete when Delete is true.
type Op struct {
	Key    []byte
	Value  []byte
	Delete bool
	// TTL expires a Set after the duration; zero means never.
	TTL time.Duration
}

// Store is the on-disk key-value store behind the router's persistent state.
// Implementations are safe for concurrent use.
type Store interface {
	// Get returns a copy of the value, or ErrNotFound.
	Get(ctx context.Context, key []byte) ([]byte, error)
	// Scan returns every key with the prefix, in key order. With keysOnly the
	// values are left empty.
	Scan(ctx context.Context, prefix []byte, keysOnly bool) ([]KV, error)
	// Count returns the number of keys with the prefix.
	Count(ctx context.Context, prefix []byte) (int64, error)
	// Apply writes ops. With atomic the whole batch commits in one
	// transaction (or none of it does); a batch over the engine's transaction
	// size limit returns ErrTooLarge. Without it the batch is split as needed and a
	// failure may leave a prefix of it applied.
	Apply(ctx context.Context, ops []Op, atomic bool) error
	// DropPrefix deletes every key with the prefix.
	DropPrefix(ctx context.Context, prefix []byte) error
	// Size returns the on-disk size of the LSM tree and the value log.
	Size(ctx context.Context) (lsm, vlog int64, err error)
	// RunGC runs one value-log garbage-collection pass; ErrNoRewrite means
	// nothing was reclaimed.
	RunGC(ctx context.Context, discardRatio float64) error
	// Close flushes and closes the store.
	Close() error
}
