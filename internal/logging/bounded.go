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
// A second mode, lossless (NewBoundedLossless), never drops a line and
// never blocks the writer: lines are appended to an in-memory queue and
// the drain retries a failing write until it succeeds. It is for the audit
// log, which must stay complete. The request path is protected from the
// resulting memory growth by an admission gate that rejects new requests
// with 503 once the queue is near full (see api.AuditReady), instead of
// serving requests that would never be recorded.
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

// losslessRetryMax caps the backoff between lossless write retries.
const losslessRetryMax = time.Second

// BoundedWriter is an io.Writer that never blocks. Lines are copied into an
// in-memory queue; a dedicated drain goroutine writes them to the underlying
// writer — it is the only goroutine allowed to block on a stalled pipe.
//
// Lossy mode drops and counts a line when the queue (or byte budget) is full.
// Lossless mode never drops and never blocks Write: the drain retries a
// failing write until it succeeds (or the writer closes), and the admission
// gate keeps the queue from growing without bound.
//
// Write is safe to call concurrently with and after Close.
type BoundedWriter struct {
	underlying io.Writer
	capacity   int
	maxBytes   int64
	lossless   bool

	mu        sync.Mutex
	cond      *sync.Cond
	queue     [][]byte
	head      int
	inflight  []byte
	closed    bool
	closeOnce sync.Once

	droppedBytes atomic.Int64
	droppedLines atomic.Int64
	queuedBytes  atomic.Int64
	writeErrors  atomic.Int64
	sent         atomic.Int64 // lines enqueued
	written      atomic.Int64 // lines the drain processed (written or given up)
	lastReport   atomic.Int64 // UnixNano of the last rate-limited report

	done chan struct{}
}

// NewBounded returns a lossy BoundedWriter over underlying with a queue of
// queueSize lines (DefaultQueueSize when queueSize <= 0) and a byte budget of
// DefaultMaxBytes. The caller owns underlying: BoundedWriter never closes it.
// Call Close at shutdown to stop accepting lines and flush what the queue
// still holds (bounded by closeFlushTimeout).
func NewBounded(underlying io.Writer, queueSize int) *BoundedWriter {
	return newBounded(underlying, queueSize, DefaultMaxBytes, false)
}

// NewBoundedLossless returns a lossless BoundedWriter: Write never blocks and
// never drops a line; the drain retries a failing write until it succeeds or
// the writer closes. Use it only where every line must be kept (the audit
// log); the admission gate is what bounds memory.
func NewBoundedLossless(underlying io.Writer, queueSize int) *BoundedWriter {
	return newBounded(underlying, queueSize, 0, true)
}

func newBounded(underlying io.Writer, queueSize int, maxBytes int64, lossless bool) *BoundedWriter {
	if queueSize <= 0 {
		queueSize = DefaultQueueSize
	}
	b := &BoundedWriter{
		underlying: underlying,
		capacity:   queueSize,
		maxBytes:   maxBytes,
		lossless:   lossless,
		done:       make(chan struct{}),
	}
	b.cond = sync.NewCond(&b.mu)
	go b.drain()
	return b
}

// Write enqueues p for the drain goroutine and returns immediately in both
// modes. Lossy mode drops and counts the line when the queue or byte budget
// is full. Lossless mode always appends (the admission gate bounds memory).
// Errors are never reported to the caller: log sinks must not fail requests.
func (b *BoundedWriter) Write(p []byte) (int, error) {
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	line := make([]byte, n)
	copy(line, p)

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.recordDrop(n)
		return n, nil
	}
	if !b.lossless {
		queued := len(b.queue) - b.head
		if queued >= b.capacity || (b.maxBytes > 0 && b.queuedBytes.Load()+int64(n) > b.maxBytes) {
			// Queue/byte budget full: the underlying writer is stalled (or the
			// queue is undersized). Drop rather than block.
			b.mu.Unlock()
			b.recordDrop(n)
			return n, nil
		}
	}
	b.queue = append(b.queue, line)
	b.queuedBytes.Add(int64(n))
	b.sent.Add(1)
	b.mu.Unlock()
	b.cond.Signal()
	return n, nil
}

func (b *BoundedWriter) recordDrop(n int) {
	b.droppedBytes.Add(int64(n))
	b.droppedLines.Add(1)
}

// Sync waits up to syncTimeout for the drain goroutine to process every line
// enqueued so far, then flushes the underlying writer when it supports it (an
// *os.File is fsynced). It returns promptly for a healthy writer and after the
// timeout for a stalled one, so it can never hang a caller. The error return
// makes it a zapcore.WriteSyncer, so zap's Sync reaches the fsync instead of
// being replaced by zapcore.AddSync's no-op.
func (b *BoundedWriter) Sync() error {
	deadline := time.Now().Add(syncTimeout)
	for {
		b.mu.Lock()
		empty := b.head >= len(b.queue)
		b.mu.Unlock()
		if empty && b.written.Load() >= b.sent.Load() {
			break
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(2 * time.Millisecond)
	}
	if s, ok := b.underlying.(interface{ Sync() error }); ok {
		return s.Sync()
	}
	return nil
}

// DroppedLines returns how many lines were dropped because the queue or byte
// budget was full, the writer was closed, or a lossy sink write failed.
func (b *BoundedWriter) DroppedLines() int64 { return b.droppedLines.Load() }

// DroppedBytes returns the total byte count of dropped lines.
func (b *BoundedWriter) DroppedBytes() int64 { return b.droppedBytes.Load() }

// WriteErrors returns how many underlying writes failed. In lossy mode the
// line is dropped and the drain moves on; in lossless mode the same line is
// retried, so a transient error costs no record.
func (b *BoundedWriter) WriteErrors() int64 { return b.writeErrors.Load() }

// QueuedLines returns how many lines are waiting in the queue.
func (b *BoundedWriter) QueuedLines() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.queue) - b.head
}

// Capacity returns the queue size. A lossy writer reports itself ready
// regardless of occupancy (it drops); a lossless writer is ready only while
// there is headroom for more in-flight audit lines.
func (b *BoundedWriter) Capacity() int { return b.capacity }

// Ready reports whether a lossless writer has headroom for another in-flight
// audit line. The audit admission gate uses it: while it is false, new
// requests are rejected with 503 instead of served without an audit line.
// Lossy writers are always ready (they drop instead).
func (b *BoundedWriter) Ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	if b.lossless {
		// Keep a quarter of the queue free for requests already admitted.
		return len(b.queue)-b.head < b.capacity*3/4
	}
	return true
}

// Close stops accepting new lines and waits up to closeFlushTimeout for the
// drain goroutine to flush the queue to the underlying writer. When the
// underlying writer is stalled the remaining queue (and the one line the
// drain is stuck on) is abandoned and counted, so shutdown cannot hang on a
// dead pipe. Safe to call multiple times.
func (b *BoundedWriter) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.cond.Broadcast()
		b.mu.Unlock()
	})
	select {
	case <-b.done:
	case <-time.After(closeFlushTimeout):
	}

	b.mu.Lock()
	for b.head < len(b.queue) {
		line := b.queue[b.head]
		b.queue[b.head] = nil
		b.head++
		b.queuedBytes.Add(-int64(len(line)))
		b.recordDrop(len(line))
		b.written.Add(1)
	}
	if b.inflight != nil {
		// The drain is parked on this line; account for it too.
		b.recordDrop(len(b.inflight))
		b.inflight = nil
	}
	b.mu.Unlock()
	return nil
}

// drain writes queued lines to the underlying writer until the queue is empty
// and the writer is closed. A stuck underlying writer parks this goroutine —
// by design: it is the only goroutine allowed to block on the pipe.
func (b *BoundedWriter) drain() {
	defer close(b.done)
	for {
		b.mu.Lock()
		for b.head >= len(b.queue) && !b.closed {
			b.cond.Wait()
		}
		if b.head >= len(b.queue) {
			b.mu.Unlock()
			return
		}
		line := b.queue[b.head]
		b.queue[b.head] = nil
		b.head++
		if b.head*2 >= len(b.queue) {
			// Compact so the backing array does not grow without bound.
			b.queue = append([][]byte(nil), b.queue[b.head:]...)
			b.head = 0
		}
		b.queuedBytes.Add(-int64(len(line)))
		b.inflight = line
		b.mu.Unlock()

		b.writeLine(line)

		b.mu.Lock()
		b.inflight = nil
		b.mu.Unlock()
	}
}

func (b *BoundedWriter) writeLine(line []byte) {
	if b.lossless {
		b.writeLossless(line)
		return
	}
	if _, err := b.underlying.Write(line); err != nil {
		b.writeErrors.Add(1)
		b.recordDrop(len(line))
		b.reportError(err)
	}
	b.written.Add(1)
}

// writeLossless writes line, retrying a partial or failed write from the
// first unwritten byte with backoff. It gives up (and counts the record as
// lost) only when the writer is closing — the shutdown path, where the queue
// is abandoned after closeFlushTimeout.
func (b *BoundedWriter) writeLossless(line []byte) {
	off := 0
	backoff := time.Millisecond
	for {
		n, err := b.underlying.Write(line[off:])
		if n > 0 {
			off += n
		}
		if off >= len(line) {
			b.written.Add(1)
			return
		}
		if err != nil {
			b.writeErrors.Add(1)
			b.reportError(err)
		}
		b.mu.Lock()
		closing := b.closed
		b.mu.Unlock()
		if closing {
			b.droppedLines.Add(1)
			b.droppedBytes.Add(int64(len(line)))
			b.written.Add(1)
			return
		}
		time.Sleep(backoff)
		if backoff < losslessRetryMax {
			backoff *= 2
			if backoff > losslessRetryMax {
				backoff = losslessRetryMax
			}
		}
	}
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
	action := "dropping that line and continuing"
	if b.lossless {
		action = "retrying the line"
	}
	fmt.Fprintf(os.Stderr, "bounded log writer: sink write failed (%v); %s\n", err, action)
}
