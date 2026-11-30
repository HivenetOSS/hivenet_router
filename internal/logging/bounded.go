// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package logging provides the bounded, non-blocking sink that every
// router log writer (audit log, gin access log, stdlib log, go-log) writes
// to instead of writing synchronously to the container's stdout/stderr.
//
// When a storage hang stalls the container's log drain, the
// stdout/stderr pipes stop being read. Any log writer that blocks on a
// full pipe blocks its caller — a request goroutine blocked on a log
// write cannot serve /health or any other endpoint, and liveness kills a
// router that is otherwise fine. BoundedWriter queues lines in memory
// and (in the default, lossy mode) drops them — counted — when the queue
// is full, so a stalled drain can never block the application: the drain
// goroutine parks on the stuck pipe, everything else keeps running, and
// lines flow again when the drain recovers.
//
// A second mode, lossless (NewBoundedLossless), never drops a line:
// Write blocks until the queue has room. It is for the audit log, which
// must stay complete. The request path is protected from that backpressure
// by an admission gate that rejects new requests with 503 while the audit
// queue cannot keep up (see api.AuditReady), rather than serving requests
// that are never recorded.
package logging

import (
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultQueueSize is the number of log lines a BoundedWriter holds in
// memory while its underlying writer is stalled.
const DefaultQueueSize = 8192

// DefaultMaxBytes caps the bytes a lossy BoundedWriter holds in memory, so
// a sink fed arbitrary payloads (the stdlib/otel sink takes any size) cannot
// grow the queue to gigabytes by line count alone. 8 MiB.
const DefaultMaxBytes = 8 << 20

// closeFlushTimeout bounds how long Close waits to flush the queue to a
// stalled underlying writer. A shutdown must not hang on a dead pipe:
// whatever the queue still holds after this window is dropped and counted.
const closeFlushTimeout = 5 * time.Second

// syncTimeout bounds how long Sync waits for the drain goroutine to catch
// up with a stalled underlying writer.
const syncTimeout = 5 * time.Second

// errorReportInterval rate-limits the drain's "sink write failed" line, so a
// permanently broken sink cannot flood stderr with one line per record.
const errorReportInterval = 10 * time.Second

// errorCooldown is how long after a write error a writer reports itself not
// ready: the audit admission gate stays closed until a write succeeds again.
const errorCooldown = 10 * time.Second

// BoundedWriter is an io.Writer that never blocks in lossy mode and applies
// bounded backpressure in lossless mode. Lines are copied into a bounded
// queue; a dedicated drain goroutine writes them to the underlying writer —
// it is the only goroutine allowed to block on a stalled pipe.
//
// Write is safe to call concurrently with and after Close. The queue channel
// is never closed: Close signals the drain with a separate channel, so a
// Write racing Close cannot panic with "send on closed channel".
type BoundedWriter struct {
	underlying io.Writer
	ch         chan []byte
	shutdown   chan struct{}
	done       chan struct{}
	capacity   int
	maxBytes   int64
	lossless   bool

	droppedBytes atomic.Int64
	droppedLines atomic.Int64
	queuedBytes  atomic.Int64
	writeErrors  atomic.Int64
	sent         atomic.Int64 // lines enqueued
	written      atomic.Int64 // lines the drain processed (written or error-dropped)
	closed       atomic.Bool
	lastError    atomic.Int64 // UnixNano of the last underlying error
	lastReport   atomic.Int64 // UnixNano of the last rate-limited report

	closeOnce sync.Once
}

// NewBounded returns a lossy BoundedWriter over underlying with a queue of
// queueSize lines (DefaultQueueSize when queueSize <= 0) and a byte budget of
// DefaultMaxBytes. The caller owns underlying: BoundedWriter never closes it.
// Call Close at shutdown to stop accepting lines and flush what the queue
// still holds (bounded by closeFlushTimeout).
func NewBounded(underlying io.Writer, queueSize int) *BoundedWriter {
	return newBounded(underlying, queueSize, DefaultMaxBytes, false)
}

// NewBoundedLossless returns a lossless BoundedWriter: Write blocks while the
// queue is full instead of dropping the line. It has no byte budget — the
// admission gate (not a drop) is what protects the sender. Use it only where
// every line must be kept (the audit log).
func NewBoundedLossless(underlying io.Writer, queueSize int) *BoundedWriter {
	return newBounded(underlying, queueSize, 0, true)
}

func newBounded(underlying io.Writer, queueSize int, maxBytes int64, lossless bool) *BoundedWriter {
	if queueSize <= 0 {
		queueSize = DefaultQueueSize
	}
	b := &BoundedWriter{
		underlying: underlying,
		ch:         make(chan []byte, queueSize),
		shutdown:   make(chan struct{}),
		done:       make(chan struct{}),
		capacity:   queueSize,
		maxBytes:   maxBytes,
		lossless:   lossless,
	}
	go b.drain()
	return b
}

// Write enqueues p for the drain goroutine. In lossy mode it returns
// immediately, dropping and counting the line when the queue or byte budget
// is full. In lossless mode it waits for room (unless the writer is closing).
// Errors are never reported to the caller: log sinks must not fail requests.
func (b *BoundedWriter) Write(p []byte) (int, error) {
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	if b.closed.Load() {
		b.recordDrop(n)
		return n, nil
	}
	if b.maxBytes > 0 && b.queuedBytes.Load()+int64(n) > b.maxBytes {
		// Byte budget exhausted (e.g. a stalled stdlib sink fed large
		// payloads). Drop rather than grow the heap without bound.
		b.recordDrop(n)
		return n, nil
	}
	line := make([]byte, n)
	copy(line, p)
	if b.lossless {
		// Block until the drain makes room, or shutdown starts. The channel
		// is never closed, so this send cannot panic.
		select {
		case b.ch <- line:
			b.sent.Add(1)
			b.queuedBytes.Add(int64(n))
		case <-b.shutdown:
			b.recordDrop(n)
		}
		return n, nil
	}
	select {
	case b.ch <- line:
		b.sent.Add(1)
		b.queuedBytes.Add(int64(n))
	case <-b.shutdown:
		b.recordDrop(n)
	default:
		// Queue full: the underlying writer is stalled (or the queue is
		// undersized). Drop rather than block — a stalled drain must
		// never hold a request goroutine.
		b.recordDrop(n)
	}
	return n, nil
}

func (b *BoundedWriter) recordDrop(n int) {
	b.droppedBytes.Add(int64(n))
	b.droppedLines.Add(1)
}

// Sync waits up to syncTimeout for the drain goroutine to process every
// line enqueued so far, then flushes the underlying writer when it supports
// it (an *os.File is fsynced). It returns promptly for a healthy writer and
// after the timeout for a stalled one, so it can never hang a caller.
// Typical use: a test that reads the log file after a batch of requests.
func (b *BoundedWriter) Sync() {
	deadline := time.Now().Add(syncTimeout)
	for b.written.Load() < b.sent.Load() {
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if s, ok := b.underlying.(interface{ Sync() error }); ok {
		_ = s.Sync()
	}
}

// DroppedLines returns how many lines were dropped because the queue or byte
// budget was full, the writer was closed, or the underlying write failed.
func (b *BoundedWriter) DroppedLines() int64 { return b.droppedLines.Load() }

// DroppedBytes returns the total byte count of dropped lines.
func (b *BoundedWriter) DroppedBytes() int64 { return b.droppedBytes.Load() }

// WriteErrors returns how many underlying writes failed. A non-zero value
// means the sink is failing (ENOSPC, EIO, EPIPE); the drain keeps trying the
// next line, so the log resumes when the sink recovers.
func (b *BoundedWriter) WriteErrors() int64 { return b.writeErrors.Load() }

// QueuedLines returns how many lines are waiting in the queue.
func (b *BoundedWriter) QueuedLines() int { return len(b.ch) }

// Capacity returns the queue size. A lossy writer reports itself ready
// regardless of occupancy (it drops); a lossless writer is ready only while
// there is headroom for more in-flight audit lines.
func (b *BoundedWriter) Capacity() int { return b.capacity }

// Ready reports whether the writer can accept more lines without risking a
// loss (lossless mode) or a write error. The audit admission gate uses it:
// while it is false, new requests are rejected with 503 instead of served
// without an audit line. Lossy writers are always ready (they drop instead).
func (b *BoundedWriter) Ready() bool {
	if b.closed.Load() {
		return false
	}
	if b.lossless {
		if time.Since(time.Unix(0, b.lastError.Load())) < errorCooldown {
			return false
		}
		// Keep a quarter of the queue free for requests already admitted.
		return b.QueuedLines() < b.capacity*3/4
	}
	return true
}

// Close stops accepting new lines and waits up to closeFlushTimeout for the
// drain goroutine to flush the queue to the underlying writer. When the
// underlying writer is stalled the remaining queue is abandoned (counted as
// dropped) so shutdown cannot hang on a dead pipe. Safe to call multiple
// times.
func (b *BoundedWriter) Close() error {
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		close(b.shutdown)
	})
	select {
	case <-b.done:
	case <-time.After(closeFlushTimeout):
		// The drain is still parked on a dead sink.
	}
	// Account for anything still queued: a write that raced the close may
	// have enqueued after the drain's final flush, and a stalled sink leaves
	// the queue behind. Either way the loss is visible in DroppedLines /
	// metrics instead of vanishing.
	for {
		select {
		case line := <-b.ch:
			b.queuedBytes.Add(-int64(len(line)))
			b.recordDrop(len(line))
			b.written.Add(1)
		default:
			return nil
		}
	}
}

// drain writes queued lines to the underlying writer until shutdown, then
// flushes what is left. A stuck underlying writer parks this goroutine — by
// design: it is the only goroutine allowed to block on the pipe.
func (b *BoundedWriter) drain() {
	defer close(b.done)
	for {
		select {
		case line := <-b.ch:
			b.writeLine(line)
		case <-b.shutdown:
			// Flush everything still queued, then return.
			for {
				select {
				case line := <-b.ch:
					b.writeLine(line)
				default:
					return
				}
			}
		}
	}
}

func (b *BoundedWriter) writeLine(line []byte) {
	b.queuedBytes.Add(-int64(len(line)))
	if _, err := b.underlying.Write(line); err != nil {
		// Keep going: a transient ENOSPC/EIO must not kill the log for the
		// rest of the process. Count and report (rate-limited) the failure.
		b.writeErrors.Add(1)
		b.lastError.Store(time.Now().UnixNano())
		b.recordDrop(len(line))
		b.reportError(err)
	}
	b.written.Add(1)
}

// reportError writes at most one line per errorReportInterval straight to
// stderr — never through a BoundedWriter, which would recurse.
func (b *BoundedWriter) reportError(err error) {
	now := time.Now().UnixNano()
	last := b.lastReport.Load()
	if now-last < int64(errorReportInterval) {
		return
	}
	if !b.lastReport.CompareAndSwap(last, now) {
		return
	}
	fmt.Fprintf(os.Stderr, "bounded log writer: sink write failed (%v); dropping that line and continuing\n", err)
}
