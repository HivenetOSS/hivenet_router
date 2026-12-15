// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package diskkv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The test binary doubles as the storage helper: Remote re-executes it with
// DISKKV_TEST_HELPER=1 and the helper serves a Local store wrapped so that a
// flag file simulates a frozen volume (writes block until the file is gone).
func TestMain(m *testing.M) {
	if os.Getenv("DISKKV_TEST_HELPER") == "1" {
		os.Exit(runTestHelper(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func runTestHelper(args []string) int {
	var path string
	var sync bool
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--path":
			i++
			path = args[i]
		case "--sync-writes":
			sync = true
		}
	}
	local, err := OpenLocal(LocalOptions{Path: path, SyncWrites: sync})
	in, out := os.NewFile(helperReqFD, "requests"), os.NewFile(helperRespFD, "responses")
	if err != nil {
		writeResponse(out, nil, errResponse(0, err))
		return 1
	}
	return Serve(in, out, &freezable{Local: local, flag: os.Getenv("DISKKV_FREEZE_FILE")})
}

// freezable blocks every write while the flag file exists, like a write to a
// memory-mapped file on a frozen volume; reads stay served from cache.
type freezable struct {
	*Local
	flag string
}

func (f *freezable) wait() {
	for f.flag != "" {
		if _, err := os.Stat(f.flag); err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *freezable) Apply(ctx context.Context, ops []Op, atomic bool) error {
	f.wait()
	return f.Local.Apply(ctx, ops, atomic)
}

func (f *freezable) DropPrefix(ctx context.Context, p []byte) error {
	f.wait()
	return f.Local.DropPrefix(ctx, p)
}

func (f *freezable) RunGC(ctx context.Context, r float64) error {
	f.wait()
	return f.Local.RunGC(ctx, r)
}

func testRemote(t *testing.T, dir, freezeFile string, tune func(*RemoteConfig)) *Remote {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg := RemoteConfig{
		Name:         "test",
		Path:         dir,
		Command:      []string{exe, "helper"},
		Env:          []string{"DISKKV_TEST_HELPER=1", "DISKKV_FREEZE_FILE=" + freezeFile},
		CallTimeout:  500 * time.Millisecond,
		CloseTimeout: 3 * time.Second,
		Cooldown:     300 * time.Millisecond,
		Logf:         t.Logf,
	}
	if tune != nil {
		tune(&cfg)
	}
	r, err := OpenRemote(cfg)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}
	t.Cleanup(func() { r.Close() }) //nolint:errcheck
	return r
}

// storeContract is what every Store must do, whether it runs in-process or
// behind the helper.
func storeContract(t *testing.T, s Store) {
	t.Helper()
	ctx := context.Background()

	if _, err := s.Get(ctx, []byte("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing = %v, want ErrNotFound", err)
	}
	if err := s.Apply(ctx, []Op{{Key: []byte("a:1"), Value: []byte("one")}, {Key: []byte("a:2"), Value: []byte("two")}, {Key: []byte("b:1"), Value: []byte("bee")}}, true); err != nil {
		t.Fatalf("Apply atomic: %v", err)
	}
	if v, err := s.Get(ctx, []byte("a:2")); err != nil || string(v) != "two" {
		t.Fatalf("Get a:2 = %q, %v", v, err)
	}

	kvs, err := s.Scan(ctx, []byte("a:"), false)
	if err != nil || len(kvs) != 2 || string(kvs[0].Key) != "a:1" || string(kvs[0].Value) != "one" || string(kvs[1].Value) != "two" {
		t.Fatalf("Scan = %v, %v", kvs, err)
	}
	kvs, err = s.Scan(ctx, []byte("a:"), true)
	if err != nil || len(kvs) != 2 || len(kvs[0].Value) != 0 {
		t.Fatalf("Scan keysOnly = %v, %v", kvs, err)
	}
	if n, err := s.Count(ctx, []byte("a:")); err != nil || n != 2 {
		t.Fatalf("Count = %d, %v", n, err)
	}

	// Delete and set in one batch; the non-atomic path takes the same ops.
	if err := s.Apply(ctx, []Op{{Key: []byte("a:1"), Delete: true}, {Key: []byte("c:1"), Value: []byte("sea")}}, false); err != nil {
		t.Fatalf("Apply non-atomic: %v", err)
	}
	if _, err := s.Get(ctx, []byte("a:1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a:1 after delete: %v", err)
	}
	if v, err := s.Get(ctx, []byte("c:1")); err != nil || string(v) != "sea" {
		t.Fatalf("Get c:1 = %q, %v", v, err)
	}

	big := bytes.Repeat([]byte("x"), 1<<20)
	if err := s.Apply(ctx, []Op{{Key: []byte("big"), Value: big}}, true); err != nil {
		t.Fatalf("Apply 1MiB: %v", err)
	}
	if v, err := s.Get(ctx, []byte("big")); err != nil || !bytes.Equal(v, big) {
		t.Fatalf("Get 1MiB: len=%d err=%v", len(v), err)
	}

	if err := s.DropPrefix(ctx, []byte("a:")); err != nil {
		t.Fatalf("DropPrefix: %v", err)
	}
	if n, _ := s.Count(ctx, []byte("a:")); n != 0 {
		t.Fatalf("a: still has %d keys after DropPrefix", n)
	}
	if v, err := s.Get(ctx, []byte("b:1")); err != nil || string(v) != "bee" {
		t.Fatalf("b:1 must survive DropPrefix(a:): %q, %v", v, err)
	}

	if _, _, err := s.Size(ctx); err != nil {
		t.Fatalf("Size: %v", err)
	}
	if err := s.RunGC(ctx, 0.5); err != nil && !errors.Is(err, ErrNoRewrite) {
		t.Fatalf("RunGC: %v", err)
	}
}

func TestLocalContract(t *testing.T) {
	l, err := OpenLocal(LocalOptions{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck
	storeContract(t, l)
}

func TestRemoteContract(t *testing.T) {
	r := testRemote(t, t.TempDir(), "", nil)
	storeContract(t, r)
	if got := r.Status(); got != StateUp {
		t.Fatalf("Status = %s, want up", got)
	}
}

func TestRemotePersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	r := testRemote(t, dir, "", nil)
	if err := r.Apply(context.Background(), []Op{{Key: []byte("k"), Value: []byte("v")}}, true); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	r2 := testRemote(t, dir, "", nil)
	if v, err := r2.Get(context.Background(), []byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("after reopen: %q, %v", v, err)
	}
	if err := r.Apply(context.Background(), []Op{{Key: []byte("x")}}, true); !errors.Is(err, ErrClosed) {
		t.Fatalf("Apply on closed store = %v, want ErrClosed", err)
	}
}

// The regression this package exists for: with the volume frozen, writes stop
// being answered, yet the caller is never blocked past its deadline, further
// writes fail fast, reads are still served, and everything recovers after the
// thaw.
func TestRemoteSurvivesFrozenVolume(t *testing.T) {
	dir := t.TempDir()
	freeze := filepath.Join(t.TempDir(), "freeze")
	r := testRemote(t, dir, freeze, nil)
	ctx := context.Background()

	if err := r.Apply(ctx, []Op{{Key: []byte("seed"), Value: []byte("1")}}, true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(freeze, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	err := r.Apply(ctx, []Op{{Key: []byte("during-freeze"), Value: []byte("2")}}, true)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("write on a frozen volume = %v, want ErrUnavailable", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the write blocked the caller for %v; the call timeout is 500ms", d)
	}
	if got := r.Status(); got != StateDegraded {
		t.Fatalf("Status = %s, want degraded", got)
	}

	// The circuit is open: the next write must not wait at all.
	start = time.Now()
	if err := r.Apply(ctx, []Op{{Key: []byte("again")}}, true); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second write = %v, want ErrUnavailable", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("an open circuit still took %v", d)
	}

	// Reads do not touch the frozen write path.
	if v, err := r.Get(ctx, []byte("seed")); err != nil || string(v) != "1" {
		t.Fatalf("read during freeze = %q, %v", v, err)
	}

	if err := os.Remove(freeze); err != nil { // thaw
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := r.Apply(ctx, []Op{{Key: []byte("after-thaw"), Value: []byte("3")}}, true)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrUnavailable) || time.Now().After(deadline) {
			t.Fatalf("no recovery after the thaw: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := r.Status(); got != StateUp {
		t.Fatalf("Status after recovery = %s, want up", got)
	}
}

// A helper that dies is restarted, and the data it wrote is still there.
func TestRemoteRestartsAKilledHelper(t *testing.T) {
	r := testRemote(t, t.TempDir(), "", func(c *RemoteConfig) { c.SyncWrites = true })
	ctx := context.Background()
	if err := r.Apply(ctx, []Op{{Key: []byte("k"), Value: []byte("v")}}, true); err != nil {
		t.Fatal(err)
	}

	r.mu.Lock()
	r.conn.kill()
	r.mu.Unlock()

	deadline := time.Now().Add(20 * time.Second)
	for {
		v, err := r.Get(ctx, []byte("k"))
		if err == nil {
			if string(v) != "v" {
				t.Fatalf("value after restart = %q", v)
			}
			return
		}
		if !errors.Is(err, ErrUnavailable) || time.Now().After(deadline) {
			t.Fatalf("helper was not restarted: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Close must return even when the helper is wedged on a frozen volume, so the
// router can shut down inside its termination grace.
func TestRemoteCloseIsBoundedWhenFrozen(t *testing.T) {
	freeze := filepath.Join(t.TempDir(), "freeze")
	r := testRemote(t, t.TempDir(), freeze, func(c *RemoteConfig) { c.CloseTimeout = 400 * time.Millisecond })
	if err := os.WriteFile(freeze, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Park a write in the helper, so the close request queues behind it.
	r.Apply(context.Background(), []Op{{Key: []byte("k"), Value: []byte("v")}}, true) //nolint:errcheck

	start := time.Now()
	err := r.Close()
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Close blocked for %v on a frozen volume", d)
	}
	if err != nil && !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Close = %v", err)
	}
	os.Remove(freeze) //nolint:errcheck
}

func TestOpenRemoteReportsHelperOpenFailure(t *testing.T) {
	exe, _ := os.Executable()
	// A path that is a file, not a directory: Badger cannot open it.
	bad := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(bad, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := OpenRemote(RemoteConfig{Name: "bad", Path: bad, Command: []string{exe, "helper"}, Env: []string{"DISKKV_TEST_HELPER=1"}, OpenTimeout: 20 * time.Second})
	if err == nil {
		t.Fatal("OpenRemote succeeded on an unopenable path")
	}
	t.Log(fmt.Sprint(err))
}
