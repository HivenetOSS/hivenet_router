// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestProcessIsolation_StalledStorageHelperDoesNotStallRouter is the
// regression test for the volume-freeze outage. BadgerDB writes through
// memory-mapped files, and a write that blocks on a frozen volume stops the
// whole Go runtime of the process doing it, including the HTTP server that
// answers the liveness probe. The router therefore runs its on-disk databases
// in a helper child process. SIGSTOP on the helper stands in for a helper
// blocked on a frozen volume: the router must keep answering /health, report
// the store as degraded instead of hanging, recover when the helper resumes,
// and still shut down inside its grace period.
func TestProcessIsolation_StalledStorageHelperDoesNotStallRouter(t *testing.T) {
	if runtime.GOOS == "windows" || testing.Short() {
		t.Skip("builds and runs the router binary")
	}

	dir := t.TempDir()
	bin := filepath.Join(dir, "router")
	build := exec.Command("go", "build", "-o", bin, "./cmd/router")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	authCfg := filepath.Join(dir, "auth.yaml")
	if err := os.WriteFile(authCfg, []byte("api:\n  mode: none\nadmin:\n  mode: api-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	httpPort := freePort(t)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"HIVENET_ROUTER_STORAGE_ISOLATION=process",
		"HIVENET_ROUTER_STORAGE_CALL_TIMEOUT=1s",
		"HIVENET_ROUTER_JWT_SECRET="+strings.Repeat("j", 40),
		"HIVENET_ROUTER_DISK_DB_PATH="+filepath.Join(dir, "disk"),
		"HIVENET_ROUTER_HTTP_PORT=:"+httpPort,
		"HIVENET_ROUTER_GRPC_PORT=:"+freePort(t),
		"HIVENET_ROUTER_P2P_PORT="+freePort(t),
		"HIVENET_ROUTER_METRICS_PORT=127.0.0.1:"+freePort(t),
		"HIVENET_ROUTER_ADMIN_API_KEYS=admin-key",
		"HIVENET_ROUTER_AUTH_CONFIG="+authCfg,
		"HIVENET_ROUTER_AUDIT_LOG_PATH=/dev/stdout",
		"HIVENET_ROUTER_QUOTA_BACKEND=badger",
	)
	logFile, err := os.Create(filepath.Join(dir, "router.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { cmd.Wait(); close(exited) }() //nolint:errcheck
	t.Cleanup(func() {
		cmd.Process.Kill() //nolint:errcheck
		<-exited
		if t.Failed() {
			if b, err := os.ReadFile(logFile.Name()); err == nil {
				t.Logf("router log:\n%s", b)
			}
		}
	})

	base := "http://127.0.0.1:" + httpPort
	waitFor(t, 60*time.Second, "router /health", func() bool { return httpStatus(base+"/health") == 200 })

	helper := childPID(t, cmd.Process.Pid)
	if helper == 0 {
		t.Fatal("the router did not start a storage helper process")
	}
	if got := storageState(t, base); got != "up" {
		t.Fatalf("disk store state = %q, want up", got)
	}

	// Stall the helper, as a frozen volume would.
	if err := syscall.Kill(helper, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stopped := true
	defer func() {
		if stopped {
			killAndWait(helper)
		}
	}()

	start := time.Now()
	for time.Since(start) < 4*time.Second { // well past the 1s call timeout
		t0 := time.Now()
		if code := httpStatus(base + "/health"); code != 200 {
			t.Fatalf("/health = %d while the storage helper is stalled", code)
		}
		if d := time.Since(t0); d > time.Second {
			t.Fatalf("/health took %v while the storage helper is stalled", d)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got := storageState(t, base); got != "degraded" {
		t.Fatalf("disk store state = %q while stalled, want degraded", got)
	}
	if code := httpStatus(base + "/health"); code != 200 {
		t.Fatalf("/health = %d after the storage report", code)
	}

	// The helper resumes (the volume thawed): the store recovers by itself.
	if err := syscall.Kill(helper, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	stopped = false
	waitFor(t, 30*time.Second, "disk store to report up again", func() bool { return storageState(t, base) == "up" })

	// A stalled helper must not hold the router past its termination grace.
	if err := syscall.Kill(helper, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stopped = true
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("the router did not exit within 30s of SIGTERM with a stalled storage helper")
	}
	// The router is gone; the stopped helper it could not close is not.
	killAndWait(helper)
	stopped = false
}

// killAndWait SIGKILLs pid (a stopped process still dies) and waits until it
// is gone, so nothing is still writing into the test's temp directory when it
// is removed.
func killAndWait(pid int) {
	syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if syscall.Kill(pid, 0) != nil { // ESRCH: gone and reaped
			return
		}
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func httpStatus(url string) int {
	c := http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body) //nolint:errcheck
	return resp.StatusCode
}

func storageState(t *testing.T, base string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, base+"/admin/storage", nil)
	req.Header.Set("Authorization", "Bearer admin-key")
	c := http.Client{Timeout: 20 * time.Second}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("GET /admin/storage: %v", err)
	}
	defer resp.Body.Close()
	var st struct {
		DiskDB struct {
			State string `json:"state"`
		} `json:"disk_db"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /admin/storage: %v", err)
	}
	return st.DiskDB.State
}

// childPID returns a direct child of parent whose command line is a storage
// helper, or 0.
func childPID(t *testing.T, parent int) int {
	t.Helper()
	out, err := exec.Command("pgrep", "-P", fmt.Sprint(parent), "-f", "storage-helper").Output()
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.Fields(string(out))[0])
	return n
}
