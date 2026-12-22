// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"io"
	"testing"
	"time"

	"hivenet_router/internal/domain"
)

// A streaming response nobody reads (the client left as the agent's headers
// arrived) must not leave drainStream blocked on its pipe write: ending the
// request context closes the pipe, the write fails, and drainStream returns
// and frees the agent's slot.
func TestCloseOnRequestDone_UnreadStreamIsReleased(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pending := &domain.PendingRequest{ID: "unread", Ctx: ctx, Request: &domain.ChatRequest{}}
	pr, pw := io.Pipe()
	closeOnRequestDone(pending, pr)

	written := make(chan error, 1)
	go func() {
		_, err := pw.Write([]byte("data: x\n\n")) // blocks: nobody reads pr
		written <- err
	}()
	select {
	case <-written:
		t.Fatal("write returned before the request ended")
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-written:
		if err == nil {
			t.Fatal("write succeeded after the request ended")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the pipe write is still blocked after the request context ended")
	}
}

// A stream that is being read to its end is untouched until the context ends.
func TestCloseOnRequestDone_LiveStreamIsNotCut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pending := &domain.PendingRequest{ID: "live", Ctx: ctx, Request: &domain.ChatRequest{}}
	pr, pw := io.Pipe()
	closeOnRequestDone(pending, pr)

	go func() {
		_, _ = pw.Write([]byte("data: x\n\n"))
		pw.Close()
	}()
	got, err := io.ReadAll(pr)
	if err != nil || string(got) != "data: x\n\n" {
		t.Fatalf("read %q, %v; want the full stream", got, err)
	}
}

// With no request context there is nothing to watch.
func TestCloseOnRequestDone_NilContext(t *testing.T) {
	pr, _ := io.Pipe()
	closeOnRequestDone(&domain.PendingRequest{}, pr) // must not panic
}
