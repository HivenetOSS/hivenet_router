// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package diskkv

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// HelperCommand is the first argument that makes the router binary run as a
// storage helper instead of a router.
const HelperCommand = "storage-helper"

// maxInflight bounds the requests the helper holds at once (running or queued).
// The router stops sending writes after a timeout, so this only matters as a
// backstop; past it the helper answers "busy", which the router treats as a
// stalled volume. A variable so tests can lower it.
var maxInflight = 256

// RunHelper is the entry point of the storage helper process: it opens the
// BadgerDB named by args (see Remote for the flags) and serves requests from
// file descriptor 3 until the router closes it or asks the helper to close.
// It returns the process exit code.
func RunHelper(args []string) int {
	// The router closes the helper (a close request, or EOF on the pipe), and
	// only then may it go. A SIGTERM aimed at the router's whole control group
	// (systemd's default KillMode) must not kill the helper first: the router
	// is still flushing through it. The kernel's SIGKILL is unaffected.
	signal.Ignore(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)

	fs := flag.NewFlagSet(HelperCommand, flag.ContinueOnError)
	path := fs.String("path", "", "BadgerDB directory")
	syncWrites := fs.Bool("sync-writes", false, "fsync every write")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *path == "" {
		fmt.Fprintln(os.Stderr, "storage-helper: requires --path (and descriptors 3 and 4 from the router)")
		return 2
	}
	in := os.NewFile(helperReqFD, "requests")
	out := os.NewFile(helperRespFD, "responses")
	store, err := OpenLocal(LocalOptions{Path: *path, SyncWrites: *syncWrites})
	if err != nil {
		writeResponse(out, nil, errResponse(0, err)) //nolint:errcheck // the router sees the helper exit either way
		return 1
	}
	return Serve(in, out, store)
}

// Serve answers requests read from in with responses written to out, backed
// by store, until in reaches EOF or a close request arrives. It sends the
// handshake response first and closes store before returning. It returns the
// process exit code.
//
// Reads and maintenance run concurrently. Writes (Apply) run one at a time, in
// the order they arrived: a write the router gave up on is still applied once
// the volume thaws, and it must land before the writes sent after it, never
// after them, or a stale value (the key store's meta record, say) could
// replace a newer one.
func Serve(in io.Reader, out io.Writer, store Store) int {
	var wmu sync.Mutex
	if err := writeResponse(out, &wmu, response{ID: 0}); err != nil {
		store.Close() //nolint:errcheck
		return 1
	}
	sem := make(chan struct{}, maxInflight)
	var wg sync.WaitGroup
	ctx := context.Background()

	writeQ := make(chan func(), maxInflight)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for f := range writeQ {
			f()
		}
	}()
	// drain stops the writer after everything queued has been applied.
	drain := func() {
		close(writeQ)
		<-writerDone
		wg.Wait()
	}

	for {
		body, err := readFrame(in)
		if err != nil {
			// The router closed the pipe (or died): flush and exit.
			drain()
			store.Close() //nolint:errcheck
			return 0
		}
		var req request
		if err := decodeFrame(body, &req); err != nil {
			fmt.Fprintf(os.Stderr, "storage-helper: undecodable request: %v\n", err)
			drain()
			store.Close() //nolint:errcheck
			return 1
		}
		if req.Op == opClose {
			drain()
			err := store.Close()
			writeResponse(out, &wmu, errResponse(req.ID, err)) //nolint:errcheck
			return 0
		}
		select {
		case sem <- struct{}{}:
		default:
			writeResponse(out, &wmu, response{ID: req.ID, Kind: kindBusy, Msg: fmt.Sprintf("%d requests in flight", maxInflight)}) //nolint:errcheck
			continue
		}
		run := func() {
			defer func() { <-sem }()
			writeResponse(out, &wmu, handle(ctx, store, req)) //nolint:errcheck
		}
		if req.Op == opApply {
			writeQ <- run // never blocks: the queue is as long as the semaphore
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			run()
		}()
	}
}

func handle(ctx context.Context, store Store, req request) response {
	switch req.Op {
	case opPing:
		return response{ID: req.ID}
	case opGet:
		v, err := store.Get(ctx, req.Key)
		r := errResponse(req.ID, err)
		r.Val = v
		return r
	case opScan:
		kvs, err := store.Scan(ctx, req.Prefix, req.KeysOnly)
		r := errResponse(req.ID, err)
		r.KVs = kvs
		return r
	case opCount:
		n, err := store.Count(ctx, req.Prefix)
		r := errResponse(req.ID, err)
		r.N = n
		return r
	case opApply:
		return errResponse(req.ID, store.Apply(ctx, req.Ops, req.Atomic))
	case opDrop:
		return errResponse(req.ID, store.DropPrefix(ctx, req.Prefix))
	case opSize:
		lsm, vlog, err := store.Size(ctx)
		r := errResponse(req.ID, err)
		r.N, r.M = lsm, vlog
		return r
	case opGC:
		return errResponse(req.ID, store.RunGC(ctx, req.Ratio))
	default:
		return errResponse(req.ID, fmt.Errorf("unknown operation %q", req.Op))
	}
}

func writeResponse(w io.Writer, mu *sync.Mutex, r response) error {
	frame, err := encodeFrame(r)
	if err != nil {
		frame, err = encodeFrame(errResponse(r.ID, err))
		if err != nil {
			return err
		}
	}
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	_, err = w.Write(frame)
	return err
}
