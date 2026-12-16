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
	"runtime"
	"strings"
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

	// CallTimeout bounds each read and write call (default 3s). A call that
	// exceeds it fails with ErrUnavailable and opens the circuit for Cooldown.
	CallTimeout time.Duration
	// MaintenanceTimeout bounds the long-running operations (GC, DropPrefix;
	// default 30s). A slow but healthy run must not look like a stalled
	// volume, so a timeout here does not open the write circuit.
	MaintenanceTimeout time.Duration
	// PingInterval is how often an idle store checks that the helper still
	// answers (default 5s), so a stalled helper is reported by Status even
	// when nothing is calling it.
	PingInterval time.Duration
	// OpenTimeout bounds the helper's startup, i.e. opening the database
	// (default 2m).
	OpenTimeout time.Duration
	// CloseTimeout bounds a graceful Close before the helper is killed
	// (default 4s: below the router's per-stage shutdown budget, so the
	// helper is killed before the router gives up on the stage).
	CloseTimeout time.Duration
	// Cooldown is how long calls of the same kind (reads or writes) fail fast
	// after one of them timed out (default 2s).
	Cooldown time.Duration

	// Logf receives state changes; nil discards them.
	Logf func(format string, args ...any)
}

func (c *RemoteConfig) setDefaults() error {
	if runtime.GOOS == "windows" {
		// The pipes reach the helper as inherited file descriptors 3 and 4,
		// which Windows does not support.
		return errors.New("diskkv: process isolation is not supported on Windows; use inline isolation")
	}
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
		c.CloseTimeout = 4 * time.Second
	}
	if c.MaintenanceTimeout <= 0 {
		c.MaintenanceTimeout = 30 * time.Second
	}
	if c.PingInterval <= 0 {
		c.PingInterval = 5 * time.Second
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

	reads, writes breaker

	lastCall      atomic.Int64 // unix nanos of the last call, for the idle ping
	superviseDone chan struct{}
	stopPing      chan struct{}
}

// breaker is the circuit of one kind of call (reads, or writes). After a
// timeout it fails calls fast for the cooldown; then it lets exactly one call
// through as a probe, and keeps failing the others until that call has
// finished, so a stalled helper is not handed a full timeout's worth of
// callers (and stuck requests) every cooldown.
type breaker struct {
	until   atomic.Int64 // unix nanos: fail fast until then; 0 = closed
	probing atomic.Bool  // a probe call is in flight
}

// allow reports whether a call may proceed, and whether it is the probe.
func (b *breaker) allow() (ok, probe bool) {
	u := b.until.Load()
	if u == 0 {
		return true, false
	}
	if time.Now().UnixNano() < u {
		return false, false
	}
	if b.probing.CompareAndSwap(false, true) {
		return true, true
	}
	return false, false
}

func (b *breaker) open(cooldown time.Duration) {
	b.until.Store(time.Now().Add(cooldown).UnixNano())
	b.probing.Store(false)
}

func (b *breaker) close() {
	b.until.Store(0)
	b.probing.Store(false)
}

// release ends a probe that reached no verdict (the caller gave up).
func (b *breaker) release() { b.probing.Store(false) }

// tripped reports whether calls of this kind are currently failing fast or
// waiting for a probe.
func (b *breaker) tripped() bool { return b.until.Load() != 0 }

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
	r := &Remote{cfg: cfg, started: make(chan struct{}), superviseDone: make(chan struct{}), stopPing: make(chan struct{})}
	c, err := r.spawn()
	if err != nil {
		return nil, err
	}
	r.conn = c
	close(r.started)
	go r.supervise(c)
	go r.pingLoop()
	return r, nil
}

// pingLoop checks an idle store: a helper whose own runtime is stalled does
// not answer, and without this Status would report "up" until something
// called it. Calls that are already flowing are their own check.
func (r *Remote) pingLoop() {
	t := time.NewTicker(r.cfg.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-r.stopPing:
			return
		case <-t.C:
		}
		if time.Since(time.Unix(0, r.lastCall.Load())) < r.cfg.PingInterval {
			continue
		}
		r.call(context.Background(), request{Op: opPing}, kindRead) //nolint:errcheck // the circuit records the outcome
	}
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
	cmd.Env = append(helperEnv(os.Environ()), r.cfg.Env...)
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
	if r.reads.tripped() || r.writes.tripped() {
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

// callKind says how a call is treated by the circuits and the timeouts.
type callKind int

const (
	kindRead  callKind = iota // gets, scans, counts, sizes, pings
	kindWrite                 // Apply
	kindMaint                 // GC and DropPrefix: long-running, never trip a circuit
)

func (r *Remote) call(ctx context.Context, req request, kind callKind) (response, error) {
	r.lastCall.Store(time.Now().UnixNano())

	var br *breaker
	timeout := r.cfg.CallTimeout
	switch kind {
	case kindRead:
		br = &r.reads
	case kindWrite:
		br = &r.writes
	case kindMaint:
		// Maintenance is slow on a healthy volume, so it neither trips nor
		// clears a circuit; but it is not sent into a stalled volume either.
		timeout = r.cfg.MaintenanceTimeout
		if r.writes.tripped() {
			return response{}, fmt.Errorf("%w: %q writes are failing fast", ErrUnavailable, r.cfg.Name)
		}
	}
	probe := false
	if br != nil {
		var ok bool
		if ok, probe = br.allow(); !ok {
			return response{}, fmt.Errorf("%w: %q recently timed out, failing fast", ErrUnavailable, r.cfg.Name)
		}
	}
	// failed records that the call found the helper stalled or gone.
	failed := func() {
		if br != nil {
			br.open(r.cfg.Cooldown)
		}
	}
	// gaveUp ends a probe that got no answer for a reason of the caller's.
	gaveUp := func() {
		if probe {
			br.release()
		}
	}

	c, err := r.current()
	if err != nil {
		gaveUp()
		return response{}, err
	}
	id, ch, ok := c.register()
	if !ok {
		gaveUp()
		return response{}, fmt.Errorf("%w: storage helper %q is not running", ErrUnavailable, r.cfg.Name)
	}
	req.ID = id
	frame, err := encodeFrame(req)
	if err != nil {
		c.unregister(id)
		gaveUp()
		return response{}, err
	}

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
		failed()
		return response{}, fmt.Errorf("%w: sending to storage helper %q: %v", ErrUnavailable, r.cfg.Name, werr)
	}

	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case resp, ok := <-ch:
		if !ok {
			gaveUp()
			return response{}, fmt.Errorf("%w: storage helper %q exited during the call", ErrUnavailable, r.cfg.Name)
		}
		if resp.Kind == kindBusy {
			// Too many requests are stuck inside the helper: the volume is
			// stalled, whatever this call asked for.
			failed()
			return response{}, resp.err()
		}
		if br != nil {
			br.close()
		}
		return resp, resp.err()
	case <-t.C:
		c.unregister(id)
		if kind == kindMaint {
			return response{}, fmt.Errorf("%w: %s on %q timed out after %v", ErrUnavailable, req.Op, r.cfg.Name, timeout)
		}
		failed()
		r.cfg.Logf("storage helper %q: %s did not answer within %v — volume likely stalled; failing fast for %v", r.cfg.Name, req.Op, timeout, r.cfg.Cooldown)
		return response{}, fmt.Errorf("%w: %s on %q timed out after %v", ErrUnavailable, req.Op, r.cfg.Name, timeout)
	case <-ctx.Done():
		c.unregister(id)
		gaveUp()
		return response{}, ctx.Err()
	}
}

// Get implements Store.
func (r *Remote) Get(ctx context.Context, key []byte) ([]byte, error) {
	resp, err := r.call(ctx, request{Op: opGet, Key: key}, kindRead)
	return resp.Val, err
}

// Scan implements Store.
func (r *Remote) Scan(ctx context.Context, prefix []byte, keysOnly bool) ([]KV, error) {
	resp, err := r.call(ctx, request{Op: opScan, Prefix: prefix, KeysOnly: keysOnly}, kindRead)
	return resp.KVs, err
}

// Count implements Store.
func (r *Remote) Count(ctx context.Context, prefix []byte) (int64, error) {
	resp, err := r.call(ctx, request{Op: opCount, Prefix: prefix}, kindRead)
	return resp.N, err
}

// Apply implements Store.
func (r *Remote) Apply(ctx context.Context, ops []Op, atomic bool) error {
	if len(ops) == 0 {
		return nil
	}
	_, err := r.call(ctx, request{Op: opApply, Ops: ops, Atomic: atomic}, kindWrite)
	return err
}

// DropPrefix implements Store.
func (r *Remote) DropPrefix(ctx context.Context, prefix []byte) error {
	_, err := r.call(ctx, request{Op: opDrop, Prefix: prefix}, kindMaint)
	return err
}

// Size implements Store.
func (r *Remote) Size(ctx context.Context) (int64, int64, error) {
	resp, err := r.call(ctx, request{Op: opSize}, kindRead)
	return resp.N, resp.M, err
}

// RunGC implements Store.
func (r *Remote) RunGC(ctx context.Context, discardRatio float64) error {
	_, err := r.call(ctx, request{Op: opGC, Ratio: discardRatio}, kindMaint)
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
	close(r.stopPing)
	var err error
	if c != nil {
		err = c.shutdown(r.cfg.CloseTimeout)
	}
	// The supervisor exits once it sees the store closed; do not leave it
	// running past Close (it may be asleep in a restart backoff, so only wait
	// a moment).
	select {
	case <-r.superviseDone:
	case <-time.After(time.Second):
	}
	return err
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

// helperAllowedEnv are the only variables the storage helper inherits: what a
// Go process needs to find its way around and to honour the memory and CPU
// tuning the container sets for the router. Everything else, the router's
// secrets (JWT secret, admin keys, key-store secret) above all, stays out of
// the helper's environment, where /proc/<pid>/environ would show it.
var helperAllowedEnv = map[string]bool{
	"PATH": true, "TMPDIR": true, "TZ": true, "LANG": true, "LC_ALL": true,
	"GOGC": true, "GOMEMLIMIT": true, "GOMAXPROCS": true, "GODEBUG": true, "GOTRACEBACK": true,
}

func helperEnv(environ []string) []string {
	var out []string
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		if helperAllowedEnv[name] {
			out = append(out, kv)
		}
	}
	return out
}
