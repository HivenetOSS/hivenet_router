// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"errors"
	"net/http"
	"testing"
	"time"
)

// slowConn stands for the connection of a client that reads slowly: every
// write takes `takes` to go through.
type slowConn struct {
	http.ResponseWriter
	takes    time.Duration
	writes   int
	deadline time.Time
}

func (c *slowConn) Header() http.Header { return http.Header{} }
func (c *slowConn) WriteHeader(int)     {}
func (c *slowConn) Write(p []byte) (int, error) {
	c.writes++
	time.Sleep(c.takes)
	return len(p), nil
}
func (c *slowConn) FlushError() error                  { return nil }
func (c *slowConn) SetWriteDeadline(t time.Time) error { c.deadline = t; return nil }

// A client that takes a little now and then keeps every write under the
// write timeout, so a deadline per write never ends its answer. The time its
// writes wait is added up: the answer is over once they have waited the
// timeout in a row, and nothing more is written to it.
func TestDeadlineWriter_SlowWritesAddUp(t *testing.T) {
	const d = 400 * time.Millisecond
	conn := &slowConn{takes: 150 * time.Millisecond} // each write well within d, and slow (over d/4)
	w := &deadlineWriter{ResponseWriter: conn, rc: http.NewResponseController(conn), d: d}

	start := time.Now()
	var err error
	n := 0
	for ; n < 20 && err == nil; n++ {
		_, err = w.Write([]byte("chunk"))
	}
	if !errors.Is(err, errClientNotReading) {
		t.Fatalf("after %d slow writes (%v): err = %v, want the answer ended", n, time.Since(start).Round(10*time.Millisecond), err)
	}
	if took := time.Since(start); took < d || took > 2*d {
		t.Fatalf("the answer was ended after %v, want about the write timeout of %v", took.Round(10*time.Millisecond), d)
	}
	sent := conn.writes
	if conn.deadline.After(time.Now()) {
		t.Fatalf("the connection still has a write deadline in the future: what the server writes after the handler would wait again")
	}

	// Nothing more reaches the connection, and nothing waits.
	begin := time.Now()
	if _, err := w.Write([]byte("more")); !errors.Is(err, errClientNotReading) {
		t.Fatalf("a write after the end: %v", err)
	}
	w.Flush()
	w.finish()
	if conn.writes != sent || time.Since(begin) > 50*time.Millisecond {
		t.Fatalf("after the end: %d more writes reached the connection, in %v", conn.writes-sent, time.Since(begin))
	}
	if conn.deadline.After(time.Now()) {
		t.Fatal("finish gave an ended answer a new write deadline")
	}
}

// A client that catches up starts the count again: slow moments in a long
// stream do not add up over its whole length.
func TestDeadlineWriter_AClientThatCatchesUpIsNotEnded(t *testing.T) {
	const d = 400 * time.Millisecond
	conn := &slowConn{}
	w := &deadlineWriter{ResponseWriter: conn, rc: http.NewResponseController(conn), d: d}
	for i := 0; i < 8; i++ {
		conn.takes = 150 * time.Millisecond // a slow moment
		if _, err := w.Write([]byte("chunk")); err != nil {
			t.Fatalf("slow write %d: %v", i, err)
		}
		conn.takes = 0 // then the client keeps up
		if _, err := w.Write([]byte("chunk")); err != nil {
			t.Fatalf("fast write %d: %v", i, err)
		}
	}
	w.finish()
	if !conn.deadline.After(time.Now()) {
		t.Fatal("finish left no time for the server's final flush of an answer that was read")
	}
}
