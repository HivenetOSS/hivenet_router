// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package diskkv

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"
)

// RemoteConfig configures a Remote store.
type RemoteConfig struct {
	// Name labels log lines (e.g. "disk" or "keystore").
	Name string
	// Path is the BadgerDB directory the helper opens.
	Path string
	// SyncWrites makes the helper fsync every write.
	SyncWrites bool

	// Command is the helper's argv without the --path/--sync-writes flags.
	// The default re-executes the running binary with HelperCommand.
	Command []string
	// Env is appended to the helper's environment.
	Env []string

	// CallTimeout bounds each call (default 3s). A call that exceeds it fails
	// with ErrUnavailable and opens the circuit for Cooldown.
	CallTimeout time.Duration
	// OpenTimeout bounds the helper's startup, i.e. opening the database
	// (default 2m).
	OpenTimeout time.Duration
	// CloseTimeout bounds a graceful Close before the helper is killed
	// (default 10s).
	CloseTimeout time.Duration
	// Cooldown is how long calls of the same kind (reads or writes) fail fast
	// after one of them timed out (default 2s).
	Cooldown time.Duration

	// Logf receives state changes; nil discards them.
	Logf func(format string, args ...any)
}

func (c *RemoteConfig) setDefaults() error {
	if c.Path == "" {
		return errors.New("diskkv: RemoteConfig.Path is required")
	}
	if len(c.Command) == 0 {
		// Re-executing a test binary would run the whole suite again, once
		// per helper. Tests must name their helper explicitly.
		if flag.Lookup("test.v") != nil {
			return errors.New("diskkv: RemoteConfig.Command is required in a test binary (the default re-executes the running binary)")
		}
		exe, err := os.Executable()
		if err != nil {
			return fmt.Errorf("diskkv: locate the router binary: %w", err)
		}
		c.Command = []string{exe, HelperCommand}
	}
	if c.CallTimeout <= 0 {
		c.CallTimeout = 3 * time.Second
	}
	if c.OpenTimeout <= 0 {
		c.OpenTimeout = 2 * time.Minute
	}
	if c.CloseTimeout <= 0 {
		c.CloseTimeout = 10 * time.Second
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 2 * time.Second
	}
	if c.Name == "" {
		c.Name = "disk"
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	return nil
}

// State is the health of a Remote store as seen from the router.
type State string

const (
	// StateUp: the helper is running and answering.
	StateUp State = "up"
	// StateDegraded: the helper is running but recent calls timed out; the
	// volume is probably stalled. Calls of the affected kind fail fast.
	StateDegraded State = "degraded"
	// StateDown: the helper process is not running (starting or restarting).
	StateDown State = "down"
	// StateClosed: the store was closed.
	StateClosed State = "closed"
)

// Remote is a Store whose BadgerDB lives in a child process of the router.
//
// A stalled volume blocks the child, never the router: calls wait on a pipe
// with a deadline, and after a timeout further calls of the same kind (reads
// or writes) fail immediately with ErrUnavailable until the cooldown passes
// and one of them gets through again. Timeouts never restart the helper
// (killing a process stuck on a frozen volume does nothing, and a healthy
// helper must not be killed for being slow); a helper that exits is restarted
// with backoff.
type Remote struct {
	cfg RemoteConfig

	mu      sync.Mutex // guards conn, closed
	conn    *conn
	closed  bool
	started chan struct{} // closed once the first helper handshake succeeded

	readUntil  atomic.Int64 // unix nanos until which reads fail fast
	writeUntil atomic.Int64

	superviseDone chan struct{}
}

var _ Store = (*Remote)(nil)

// conn is one running helper process.
type conn struct {
	cmd  *exec.Cmd
	req  *os.File // router writes requests
	resp *os.File // router reads responses

	wmu sync.Mutex // serializes frame writes

	pmu     sync.Mutex
	pending map[uint64]chan response
	next    uint64
	gone    bool

	dead chan struct{} // closed when the helper process has exited
}

// OpenRemote starts the storage helper for cfg.Path and waits (up to
// OpenTimeout) for it to open the database.
func OpenRemote(cfg RemoteConfig) (*Remote, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	r := &Remote{cfg: cfg, started: make(chan struct{}), superviseDone: make(chan struct{})}
	c, err := r.spawn()
	if err != nil {
		return nil, err
	}
	r.conn = c
	close(r.started)
	go r.supervise(c)
	return r, nil
}

func (r *Remote) spawn() (*conn, error) {
	reqR, reqW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	respR, respW, err := os.Pipe()
	if err != nil {
		reqR.Close()
		reqW.Close()
		return nil, err
	}
	args := append([]string{}, r.cfg.Command[1:]...)
	args = append(args, "--path", r.cfg.Path)
	if r.cfg.SyncWrites {
		args = append(args, "--sync-writes")
	}
	cmd := exec.Command(r.cfg.Command[0], args...)
	cmd.Env = append(os.Environ(), r.cfg.Env...)
	cmd.Stderr = os.Stderr
	cmd.ExtraFiles = []*os.File{reqR, respW} // become descriptors 3 and 4
	isolate(cmd)
	if err := cmd.Start(); err != nil {
		reqR.Close()
		reqW.Close()
		respR.Close()
		respW.Close()
		return nil, fmt.Errorf("start storage helper: %w", err)
	}
	reqR.Close()
	respW.Close()

	c := &conn{cmd: cmd, req: reqW, resp: respR, pending: map[uint64]chan response{}, next: 1, dead: make(chan struct{})}
	go func() {
		cmd.Wait() //nolint:errcheck
		close(c.dead)
	}()

	// Handshake: the helper answers ID 0 once the database is open (or with
	// the error that stopped it).
	respR.SetReadDeadline(time.Now().Add(r.cfg.OpenTimeout)) //nolint:errcheck
	body, err := readFrame(respR)
	if err == nil {
		var hello response
		if err = decodeFrame(body, &hello); err == nil {
			err = hello.err()
		}
	}
	if err != nil {
		c.kill()
		<-c.dead
		reqW.Close()
		respR.Close()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return nil, fmt.Errorf("storage helper did not open %s within %v: %w", r.cfg.Path, r.cfg.OpenTimeout, err)
		}
		return nil, fmt.Errorf("storage helper failed to open %s: %w", r.cfg.Path, err)
	}
	respR.SetReadDeadline(time.Time{}) //nolint:errcheck
	go c.readLoop()
	return c, nil
}

func (c *conn) kill() {
	if c.cmd.Process != nil {
		c.cmd.Process.Kill() //nolint:errcheck
	}
}

// readLoop delivers responses to their callers until the helper goes away,
// then fails every call still waiting.
func (c *conn) readLoop() {
	defer func() {
		c.pmu.Lock()
		c.gone = true
		for id, ch := range c.pending {
			close(ch)
			delete(c.pending, id)
		}
		c.pmu.Unlock()
		c.resp.Close()
	}()
	for {
		body, err := readFrame(c.resp)
		if err != nil {
			return
		}
		var resp response
		if err := decodeFrame(body, &resp); err != nil {
			c.kill() // the stream is no longer trustworthy
			return
		}
		c.pmu.Lock()
		ch, ok := c.pending[resp.ID]
		if ok {
			delete(c.pending, resp.ID)
		}
		c.pmu.Unlock()
		if ok {
			ch <- resp // buffered
		}
	}
}

func (c *conn) register() (uint64, chan response, bool) {
	c.pmu.Lock()
	defer c.pmu.Unlock()
	if c.gone {
		return 0, nil, false
	}
	id := c.next
	c.next++
	ch := make(chan response, 1)
	c.pending[id] = ch
	return id, ch, true
}

func (c *conn) unregister(id uint64) {
	c.pmu.Lock()
	delete(c.pending, id)
	c.pmu.Unlock()
}

// supervise restarts the helper if it exits while the store is open.
func (r *Remote) supervise(c *conn) {
	defer close(r.superviseDone)
	backoff := time.Second
	for {
		<-c.dead
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return
		}
		r.conn = nil
		r.mu.Unlock()
		r.cfg.Logf("storage helper %q exited unexpectedly; restarting", r.cfg.Name)
		for {
			time.Sleep(backoff)
			r.mu.Lock()
			closed := r.closed
			r.mu.Unlock()
			if closed {
				return
			}
			nc, err := r.spawn()
			if err != nil {
				r.cfg.Logf("storage helper %q restart failed: %v", r.cfg.Name, err)
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			}
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				nc.shutdown(r.cfg.CloseTimeout) //nolint:errcheck // the store is already closed; nothing to report to
				return
			}
			r.conn = nc
			r.mu.Unlock()
			r.cfg.Logf("storage helper %q restarted", r.cfg.Name)
			backoff = time.Second
			c = nc
			break
		}
	}
}

// Status reports the helper's state.
func (r *Remote) Status() State {
	r.mu.Lock()
	closed, c := r.closed, r.conn
	r.mu.Unlock()
	switch {
	case closed:
		return StateClosed
	case c == nil:
		return StateDown
	}
	now := time.Now().UnixNano()
	if now < r.readUntil.Load() || now < r.writeUntil.Load() {
		return StateDegraded
	}
	return StateUp
}

func (r *Remote) current() (*conn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.conn == nil {
		return nil, fmt.Errorf("%w: storage helper %q is not running", ErrUnavailable, r.cfg.Name)
	}
	return r.conn, nil
}

func (r *Remote) call(ctx context.Context, req request, write bool) (response, error) {
	breaker := &r.readUntil
	if write {
		breaker = &r.writeUntil
	}
	if time.Now().UnixNano() < breaker.Load() {
		return response{}, fmt.Errorf("%w: %q recently timed out, failing fast", ErrUnavailable, r.cfg.Name)
	}
	c, err := r.current()
	if err != nil {
		return response{}, err
	}
	id, ch, ok := c.register()
	if !ok {
		return response{}, fmt.Errorf("%w: storage helper %q is not running", ErrUnavailable, r.cfg.Name)
	}
	req.ID = id
	frame, err := encodeFrame(req)
	if err != nil {
		c.unregister(id)
		return response{}, err
	}

	timeout := r.cfg.CallTimeout
	if dl, ok := ctx.Deadline(); ok {
		if d := time.Until(dl); d < timeout {
			timeout = d
		}
	}
	deadline := time.Now().Add(timeout)

	// A helper that stopped reading (its own process stalled) would fill the
	// pipe and block this write; the deadline keeps the router out of it.
	c.wmu.Lock()
	c.req.SetWriteDeadline(deadline) //nolint:errcheck
	n, werr := c.req.Write(frame)
	c.wmu.Unlock()
	if werr != nil {
		c.unregister(id)
		if n > 0 && n < len(frame) {
			// A torn frame corrupts the stream; the helper must be replaced.
			c.kill()
		}
		breaker.Store(time.Now().Add(r.cfg.Cooldown).UnixNano())
		return response{}, fmt.Errorf("%w: sending to storage helper %q: %v", ErrUnavailable, r.cfg.Name, werr)
	}

	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case resp, ok := <-ch:
		if !ok {
			return response{}, fmt.Errorf("%w: storage helper %q exited during the call", ErrUnavailable, r.cfg.Name)
		}
		breaker.Store(0)
		return resp, resp.err()
	case <-t.C:
		c.unregister(id)
		breaker.Store(time.Now().Add(r.cfg.Cooldown).UnixNano())
		r.cfg.Logf("storage helper %q: %s did not answer within %v — volume likely stalled; failing fast for %v", r.cfg.Name, req.Op, timeout, r.cfg.Cooldown)
		return response{}, fmt.Errorf("%w: %s on %q timed out after %v", ErrUnavailable, req.Op, timeout, r.cfg.Cooldown)
	case <-ctx.Done():
		c.unregister(id)
		return response{}, ctx.Err()
	}
}

// Get implements Store.
func (r *Remote) Get(ctx context.Context, key []byte) ([]byte, error) {
	resp, err := r.call(ctx, request{Op: opGet, Key: key}, false)
	return resp.Val, err
}

// Scan implements Store.
func (r *Remote) Scan(ctx context.Context, prefix []byte, keysOnly bool) ([]KV, error) {
	resp, err := r.call(ctx, request{Op: opScan, Prefix: prefix, KeysOnly: keysOnly}, false)
	return resp.KVs, err
}

// Count implements Store.
func (r *Remote) Count(ctx context.Context, prefix []byte) (int64, error) {
	resp, err := r.call(ctx, request{Op: opCount, Prefix: prefix}, false)
	return resp.N, err
}

// Apply implements Store.
func (r *Remote) Apply(ctx context.Context, ops []Op, atomic bool) error {
	if len(ops) == 0 {
		return nil
	}
	_, err := r.call(ctx, request{Op: opApply, Ops: ops, Atomic: atomic}, true)
	return err
}

// DropPrefix implements Store.
func (r *Remote) DropPrefix(ctx context.Context, prefix []byte) error {
	_, err := r.call(ctx, request{Op: opDrop, Prefix: prefix}, true)
	return err
}

// Size implements Store.
func (r *Remote) Size(ctx context.Context) (int64, int64, error) {
	resp, err := r.call(ctx, request{Op: opSize}, false)
	return resp.N, resp.M, err
}

// RunGC implements Store.
func (r *Remote) RunGC(ctx context.Context, discardRatio float64) error {
	_, err := r.call(ctx, request{Op: opGC, Ratio: discardRatio}, true)
	return err
}

// Close asks the helper to flush and close the database, and kills it if it
// does not exit within CloseTimeout (a helper stuck on a frozen volume cannot
// exit until the volume thaws). It returns ErrUnavailable in that case:
// everything acknowledged earlier is on disk, since Badger replays its log.
func (r *Remote) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	c := r.conn
	r.conn = nil
	r.mu.Unlock()
	if c == nil {
		return nil
	}
	return c.shutdown(r.cfg.CloseTimeout)
}

func (c *conn) shutdown(budget time.Duration) error {
	if id, _, ok := c.register(); ok {
		if frame, err := encodeFrame(request{ID: id, Op: opClose}); err == nil {
			c.wmu.Lock()
			c.req.SetWriteDeadline(time.Now().Add(budget)) //nolint:errcheck
			c.req.Write(frame)                             //nolint:errcheck
			c.wmu.Unlock()
		}
	}
	t := time.NewTimer(budget)
	defer t.Stop()
	select {
	case <-c.dead:
		c.req.Close()
		return nil
	case <-t.C:
		c.kill()
		c.req.Close()
		return fmt.Errorf("%w: storage helper did not close within %v and was killed", ErrUnavailable, budget)
	}
}
