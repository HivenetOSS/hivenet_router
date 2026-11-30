// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logging

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

// blockingWriter blocks in Write until released. It simulates a stalled
// container log drain: the pipe stops being read, so any synchronous
// write to it parks until the drain recovers.
type blockingWriter struct {
	mu       sync.Mutex
	got      [][]byte
	blocking chan struct{} // closed to release all blocked writes
	release  chan struct{} // closed to unblock the test
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{blocking: make(chan struct{}), release: make(chan struct{})}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	cp := make([]byte, len(p))
	copy(cp, p)
	w.got = append(w.got, cp)
	w.mu.Unlock()
	<-w.blocking // park until the drain recovers (or the test releases)
	return len(p), nil
}

func (w *blockingWriter) releaseForever() {
	close(w.blocking)
}

func (w *blockingWriter) lines() [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]byte, len(w.got))
	copy(out, w.got)
	return out
}

// TestBoundedNeverBlocks is the non-blocking contract: with a stalled
// underlying writer, Write must never block — it drops lines (counted)
// once the queue fills, and the caller keeps running.
func TestBoundedNeverBlocks(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBounded(underlying, 4)

	const n = 200
	line := make([]byte, 100)
	for i := range line {
		line[i] = 'x'
	}

	start := time.Now()
	for i := 0; i < n; i++ {
		if w, err := b.Write(line); w != 100 || err != nil {
			t.Fatalf("Write %d = (%d, %v), want (100, nil)", i, w, err)
		}
	}
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("200 Writes against a stalled writer took %v — Write blocked", elapsed)
	}

	// Queue of 4: the drain parks on the first line, so at most 4 lines
	// were accepted and the rest dropped. Allow off-by-one slack for the
	// drain's timing.
	drops := b.DroppedLines()
	if drops < n-5 {
		t.Fatalf("DroppedLines = %d, want >= %d (queue 4 of %d writes)", drops, n-5, n)
	}
	if b.DroppedBytes() != drops*100 {
		t.Fatalf("DroppedBytes = %d, want %d", b.DroppedBytes(), drops*100)
	}
}

// TestBoundedFlushesInOrderAfterRecovery: lines queued while the drain
// was stalled flow to the underlying writer — in order, intact — as soon
// as the drain recovers.
func TestBoundedFlushesInOrderAfterRecovery(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBounded(underlying, 64)

	const n = 10
	for i := 0; i < n; i++ {
		if _, err := b.Write([]byte("line " + string(rune('a'+i)))); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	underlying.releaseForever()

	deadline := time.After(5 * time.Second)
	for {
		got := underlying.lines()
		if len(got) >= n {
			for i := 0; i < n; i++ {
				want := "line " + string(rune('a'+i))
				if string(got[i]) != want {
					t.Fatalf("line %d = %q, want %q (ordering broken)", i, got[i], want)
				}
			}
			return
		}
		select {
		case <-deadline:
			t.Fatalf("only %d/%d lines reached the underlying writer after recovery", len(underlying.lines()), n)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// TestBoundedCloseIsBounded: Close against a permanently stalled writer
// must return within the flush window, so shutdown cannot hang on a dead
// pipe.
func TestBoundedCloseIsBounded(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBounded(underlying, 4)
	if _, err := b.Write([]byte("pending\n")); err != nil {
		t.Fatalf("Write: %v", err)
	}

	start := time.Now()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > closeFlushTimeout+2*time.Second {
		t.Fatalf("Close against a stalled writer took %v, want < %v", elapsed, closeFlushTimeout+2*time.Second)
	}
	// Idempotent.
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestBoundedWriteAfterClose: writes after Close drop (counted) instead
// of panicking or blocking on the closed queue.
func TestBoundedWriteAfterClose(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBounded(underlying, 4)
	_ = b.Close()
	if w, err := b.Write([]byte("after close")); w != len("after close") || err != nil {
		t.Fatalf("Write after Close = (%d, %v), want (n, nil)", w, err)
	}
	if b.DroppedLines() != 1 {
		t.Fatalf("DroppedLines after close-write = %d, want 1", b.DroppedLines())
	}
}

// flakyWriter errors the first write, then records every later line. It
// pins the "one transient error must not kill the log" contract.
type flakyWriter struct {
	mu    sync.Mutex
	errs  int
	lines []string
}

func (w *flakyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.errs == 0 {
		w.errs++
		return 0, errTestWriter
	}
	w.lines = append(w.lines, string(p))
	return len(p), nil
}

func (w *flakyWriter) written() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.lines...)
}

// TestBoundedTransientErrorKeepsWriting: a single sink error (ENOSPC/EIO)
// must not silently kill the log for the rest of the process. The failed
// line is counted and the next lines are still written.
func TestBoundedTransientErrorKeepsWriting(t *testing.T) {
	underlying := &flakyWriter{}
	b := NewBounded(underlying, 64)
	const n = 20
	for i := 0; i < n; i++ {
		if _, err := b.Write([]byte("line\n")); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got := underlying.written()
	if len(got) != n-1 {
		t.Fatalf("underlying wrote %d lines after one transient error, want %d — the log died on the error", len(got), n-1)
	}
	if b.WriteErrors() != 1 {
		t.Fatalf("WriteErrors = %d, want 1", b.WriteErrors())
	}
	if b.DroppedLines() != 1 {
		t.Fatalf("DroppedLines = %d, want 1 (the errored line)", b.DroppedLines())
	}
}

// TestBoundedWriteCloseRace: Close can run while writers are still serving
// (shutdown closes the audit queue while the HTTP server may still answer).
// A racing Write must neither panic ("send on closed channel") nor block.
func TestBoundedWriteCloseRace(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	b := NewBounded(&syncWriter{mu: &mu, buf: &buf}, 16)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				_, _ = b.Write([]byte("race line\n"))
			}
		}()
	}
	// Close in the middle of the writes (multiple times, to pin idempotence).
	time.Sleep(time.Millisecond)
	_ = b.Close()
	_ = b.Close()
	wg.Wait()
}

// TestBoundedByteBudget: the queue is bounded by bytes as well as lines, so
// a sink fed arbitrary payloads cannot grow the heap without bound.
func TestBoundedByteBudget(t *testing.T) {
	underlying := newBlockingWriter()
	b := newBounded(underlying, 1000, 1024, false)
	defer underlying.releaseForever()

	line := make([]byte, 512)
	for i := 0; i < 100; i++ {
		if _, err := b.Write(line); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if b.DroppedLines() == 0 {
		t.Fatal("DroppedLines = 0 with a 1024-byte budget and 50 KiB written — the byte budget is not enforced")
	}
	if q := b.queuedBytes.Load(); q > 1024 {
		t.Fatalf("queuedBytes = %d, want <= 1024 (byte budget)", q)
	}
}

// TestBoundedLosslessNeverDrops: the audit writer blocks while its queue is
// full and keeps every line; it never drops one.
func TestBoundedLosslessNeverBlocks(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBoundedLossless(underlying, 2)

	const n = 4
	start := time.Now()
	for i := 0; i < n; i++ {
		if _, err := b.Write([]byte("audit line\n")); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	// Lossless Write never blocks, even past the queue size: the admission
	// gate (not a blocking send) is what protects the request path.
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("lossless Writes against a stalled sink took %v — Write blocked", elapsed)
	}
	underlying.releaseForever()
	if err := b.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if b.DroppedLines() != 0 {
		t.Fatalf("DroppedLines = %d, want 0 (lossless writer must never drop)", b.DroppedLines())
	}
	if got := len(underlying.lines()); got != n {
		t.Fatalf("underlying received %d lines, want %d", got, n)
	}
}

// TestBoundedLosslessRetriesWriteError: in lossless mode a failed write is
// retried from the first unwritten byte instead of dropping the record of a
// request that was already served.
func TestBoundedLosslessRetriesWriteError(t *testing.T) {
	underlying := &flakyWriter{}
	b := NewBoundedLossless(underlying, 8)
	if _, err := b.Write([]byte("audit\n")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := b.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got := underlying.written()
	if len(got) != 1 || got[0] != "audit\n" {
		t.Fatalf("underlying got %q, want [\"audit\\n\"] — the line was not retried", got)
	}
	if b.DroppedLines() != 0 {
		t.Fatalf("DroppedLines = %d, want 0 after a retried transient error", b.DroppedLines())
	}
	if b.WriteErrors() != 1 {
		t.Fatalf("WriteErrors = %d, want 1", b.WriteErrors())
	}
}

// TestBoundedLosslessReadyGate: while the lossless queue fills, Ready turns
// false, which is what the audit admission gate uses to reject new requests.
func TestBoundedLosslessReadyGate(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBoundedLossless(underlying, 4)

	if !b.Ready() {
		t.Fatal("a fresh lossless writer is not ready")
	}
	for i := 0; i < 4; i++ {
		if _, err := b.Write([]byte("x")); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if b.Ready() {
		t.Fatalf("Ready = true at %d/%d queued lines, want false once the gate threshold is crossed", b.QueuedLines(), b.Capacity())
	}
	underlying.releaseForever()
	_ = b.Close()
}

var errTestWriter = errValue{msg: "sink gone"}

type errValue struct{ msg string }

func (e errValue) Error() string { return e.msg }

// TestBoundedPassthroughUnstalled: with a healthy underlying writer the
// writer is a transparent pass-through — nothing is dropped.
func TestBoundedPassthroughUnstalled(t *testing.T) {
	var mu sync.Mutex
	var got bytes.Buffer
	b := NewBounded(&syncWriter{mu: &mu, buf: &got}, DefaultQueueSize)
	for i := 0; i < 100; i++ {
		if _, err := b.Write([]byte("ok\n")); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got.Len() != 100*3 {
		t.Fatalf("underlying received %d bytes, want %d", got.Len(), 100*3)
	}
	if b.DroppedLines() != 0 {
		t.Fatalf("DroppedLines = %d, want 0 for a healthy writer", b.DroppedLines())
	}
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

// TestBoundedSync: with a slow underlying writer, Sync returns only after
// every enqueued line has reached it, in order.
func TestBoundedSync(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	b := NewBounded(&slowWriter{mu: &mu, lines: &lines, delay: 5 * time.Millisecond}, 64)
	const n = 20
	for i := 0; i < n; i++ {
		line := fmt.Sprintf("line-%02d\n", i)
		if _, err := b.Write([]byte(line)); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	b.Sync()
	mu.Lock()
	defer mu.Unlock()
	if len(lines) != n {
		t.Fatalf("underlying received %d lines after Sync, want %d", len(lines), n)
	}
	for i, got := range lines {
		if want := fmt.Sprintf("line-%02d\n", i); got != want {
			t.Fatalf("line %d = %q, want %q (ordering broken)", i, got, want)
		}
	}
}

type slowWriter struct {
	mu    *sync.Mutex
	lines *[]string
	delay time.Duration
}

func (s *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(s.delay)
	s.mu.Lock()
	*s.lines = append(*s.lines, string(p))
	s.mu.Unlock()
	return len(p), nil
}

// syncingWriter counts Sync calls, pinning that BoundedWriter.Sync reaches the
// underlying writer (zap's Sync would otherwise be a no-op through AddSync).
type syncingWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	syncs int
}

func (w *syncingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncingWriter) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.syncs++
	return nil
}

func TestBoundedSyncReachesUnderlying(t *testing.T) {
	w := &syncingWriter{}
	b := NewBounded(w, 8)
	if _, err := b.Write([]byte("x")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := b.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	w.mu.Lock()
	syncs := w.syncs
	w.mu.Unlock()
	if syncs == 0 {
		t.Fatal("Sync did not reach the underlying writer — zapcore.AddSync would make it a no-op")
	}
}

// TestBoundedCloseCountsStuckLineOnce: a line the drain is stuck on when the
// close window expires is counted exactly once (Close counts it; a late
// failure of the stuck write must not count it again), and Sync afterwards
// does not wait another full timeout.
func TestBoundedCloseCountsStuckLineOnce(t *testing.T) {
	underlying := newBlockingWriter()
	b := NewBoundedLossless(underlying, 8)
	if _, err := b.Write([]byte("a")); err != nil {
		t.Fatalf("Write a: %v", err)
	}
	if _, err := b.Write([]byte("b")); err != nil {
		t.Fatalf("Write b: %v", err)
	}
	// Let the drain pick up "a" and park on the stalled sink; "b" stays queued.
	time.Sleep(20 * time.Millisecond)

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := b.DroppedLines(); got != 2 {
		t.Fatalf("DroppedLines = %d after Close, want 2 (stuck + queued, each once)", got)
	}

	start := time.Now()
	if err := b.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Sync after Close waited %v — Close did not account for the stuck line", elapsed)
	}

	// Release the stuck write: it succeeds, but the line was already counted.
	underlying.releaseForever()
	time.Sleep(50 * time.Millisecond)
	if got := b.DroppedLines(); got != 2 {
		t.Fatalf("DroppedLines = %d after the stuck write returned, want 2 (double count)", got)
	}
}

// TestBoundedCloseRetriesTransientError: a transient error during the final
// flush must be retried within the close window, not dropped immediately.
func TestBoundedCloseRetriesTransientError(t *testing.T) {
	underlying := &flakyWriter{}
	b := NewBoundedLossless(underlying, 8)
	if _, err := b.Write([]byte("audit\n")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got := underlying.written()
	if len(got) != 1 || got[0] != "audit\n" {
		t.Fatalf("underlying got %q, want [\"audit\\n\"] — the final flush gave up on the first error", got)
	}
	if b.DroppedLines() != 0 {
		t.Fatalf("DroppedLines = %d, want 0", b.DroppedLines())
	}
}
