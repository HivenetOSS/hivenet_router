// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent_test — NIMEngine tests against an httptest backend. NIMEngine
// detects the profile from the signals the NIM proxy serves — GET /version
// answers only on the vLLM profile, otherwise the engine-prefixed series on
// /v1/metrics name it (the proxy 404s /server_info on every profile) — and
// delegates to that engine, so the tests pin the detection, the delegation
// and the NIM paths (/v1/health/ready, /v1/metrics, /v1/version). Detection
// runs only in WaitForReady, after /v1/health/ready answers 200; the
// delegating methods never probe, so every test that checks a delegate runs
// WaitForReady first.
package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

// nimVLLMBackend serves a NIM container backed by the vLLM profile: /version
// answers (only that profile does), and the given handler serves the rest.
func nimVLLMBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/version" {
			if h != nil {
				// Expose the probe to request trackers without letting them override
				// this helper's fixed version response.
				h(httptest.NewRecorder(), r)
			}
			io.WriteString(w, `{"version":"0.9.2"}`) //nolint:errcheck
			return
		}
		if h != nil {
			h(w, r)
		}
	})
}

// nimSGLangBackend serves a NIM container backed by the SGLang profile, as
// the proxy actually behaves: /version is a 404, /v1/metrics carries sglang:
// series (the detection signal), and /server_info is not exposed. The probe
// requests are passed to h first (the /version one through a throwaway
// recorder) so request trackers see them.
func nimSGLangBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if h != nil && r.URL.Path == "/version" {
			h(httptest.NewRecorder(), r)
		}
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/v1/metrics":
			if h != nil {
				h(w, r)
			}
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		default:
			if h != nil {
				h(w, r)
			}
		}
	})
}

// nimDelegateOf reports which engine NIMEngine currently delegates to,
// through the engine-named discovery error from a dead backend. It runs no
// detection: call WaitForReady first.
func nimDelegateOf(t *testing.T, e *agent.NIMEngine, cl *http.Client) string {
	t.Helper()
	_, err := e.DiscoverModels(context.Background(), "http://127.0.0.1:1", cl)
	if err == nil {
		t.Fatal("DiscoverModels on a dead backend = nil error, want the engine's error")
	}
	switch {
	case strings.Contains(err.Error(), "SGLang"):
		return "sglang"
	case strings.Contains(err.Error(), "vLLM"):
		return "vllm"
	default:
		t.Fatalf("DiscoverModels on a dead backend = %v, want an engine-named error", err)
		return ""
	}
}

// nimProfileOf runs WaitForReady against the fixture, which detects the
// profile, then reports the delegate.
func nimProfileOf(t *testing.T, e *agent.NIMEngine, baseURL string, cl *http.Client) string {
	t.Helper()
	if err := e.WaitForReady(context.Background(), baseURL, cl); err != nil {
		t.Fatalf("WaitForReady on profile fixture: %v", err)
	}
	return nimDelegateOf(t, e, cl)
}

// nimReqLog counts the requests a fake NIM backend received. It is safe for
// the server goroutines that record and the test goroutine that reads.
type nimReqLog struct {
	mu    sync.Mutex
	paths []string
}

func (l *nimReqLog) add(r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.paths = append(l.paths, r.Method+" "+r.URL.Path)
}

// count returns the number of requests received for the method and path.
func (l *nimReqLog) count(method, path string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, p := range l.paths {
		if p == method+" "+path {
			n++
		}
	}
	return n
}

// nimPhasedBackend is a fake NIM whose phase the test flips with atomics:
//   - not ready (the container is loading): /v1/health/ready answers 503 and
//     every other path, /version and /v1/metrics included, answers 502;
//   - ready: /v1/health/ready answers 200, /version answers the vLLM version
//     when versionOK is set and 404 otherwise, and /v1/metrics serves the
//     body stored in metrics.
//
// log records every request, so a test can prove which probes ran.
type nimPhasedBackend struct {
	log       nimReqLog
	ready     atomic.Bool
	versionOK atomic.Bool
	metrics   atomic.Value // string
}

func newNIMPhasedBackend(t *testing.T, metrics string) (*nimPhasedBackend, string, *http.Client) {
	t.Helper()
	b := &nimPhasedBackend{}
	b.metrics.Store(metrics)
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		b.log.add(r)
		if !b.ready.Load() {
			if r.URL.Path == "/v1/health/ready" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		switch r.URL.Path {
		case "/version":
			if b.versionOK.Load() {
				io.WriteString(w, `{"version":"0.9.2"}`) //nolint:errcheck
				return
			}
			http.NotFound(w, r)
		case "/v1/metrics":
			io.WriteString(w, b.metrics.Load().(string)) //nolint:errcheck
		default: // /v1/health/ready and anything else: 200, empty body
		}
	})
	return b, url, cl
}

// probes returns how many GET /version and GET /v1/metrics requests the
// backend received: the requests profile detection makes.
func (b *nimPhasedBackend) probes() (version, metrics int) {
	return b.log.count(http.MethodGet, "/version"), b.log.count(http.MethodGet, "/v1/metrics")
}

// nimNoSignalMetrics is a /v1/metrics body with no vllm: or sglang: series.
const nimNoSignalMetrics = "# HELP python_gc_objects_collected_total Objects collected during GC\n" +
	"# TYPE python_gc_objects_collected_total counter\n" +
	"python_gc_objects_collected_total{generation=\"0\"} 1\n" +
	"process_start_time_seconds 1.735e+09\n"

// TestNIM_ProfileDetection pins profile detection, run by WaitForReady once
// /v1/health/ready answers, against the signals the NIM proxy serves: GET
// /version answers with a version only on the vLLM profile; otherwise the
// first engine-prefixed sample on /v1/metrics names the profile; with neither
// signal the vLLM profile is assumed for that call, logged once and not
// cached. /server_info is never used — the proxy 404s it on every profile, so
// probing it would loop the agent forever.
func TestNIM_ProfileDetection(t *testing.T) {
	t.Run("version answers, vLLM profile", func(t *testing.T) {
		var log nimReqLog
		url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) { log.add(r) })
		e := &agent.NIMEngine{}
		if got := nimProfileOf(t, e, url, cl); got != "vllm" {
			t.Errorf("profile = %q, want vllm", got)
		}
		if n := log.count(http.MethodGet, "/version"); n != 1 {
			t.Errorf("GET /version count = %d, want 1 (detection probed it)", n)
		}
		if n := log.count(http.MethodGet, "/server_info"); n != 0 {
			t.Errorf("detection requested /server_info %d times", n)
		}
		// A positive detection is cached: the next successful readiness check
		// does not probe again.
		if err := e.WaitForReady(context.Background(), url, cl); err != nil {
			t.Fatalf("second WaitForReady: %v", err)
		}
		if n := log.count(http.MethodGet, "/version"); n != 1 {
			t.Errorf("GET /version count after a second ready check = %d, want 1 (cached)", n)
		}
	})
	t.Run("version 404 with an sglang sample, SGLang profile", func(t *testing.T) {
		var log nimReqLog
		url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) { log.add(r) })
		e := &agent.NIMEngine{}
		if got := nimProfileOf(t, e, url, cl); got != "sglang" {
			t.Errorf("profile = %q, want sglang", got)
		}
		if n := log.count(http.MethodGet, "/version"); n != 1 {
			t.Errorf("GET /version count = %d, want 1 (detection probed it)", n)
		}
		if n := log.count(http.MethodGet, "/v1/metrics"); n != 1 {
			t.Errorf("GET /v1/metrics count = %d, want 1 (detection scanned it)", n)
		}
		if n := log.count(http.MethodGet, "/server_info"); n != 0 {
			t.Errorf("detection requested /server_info %d times", n)
		}
		if err := e.WaitForReady(context.Background(), url, cl); err != nil {
			t.Fatalf("second WaitForReady: %v", err)
		}
		if n := log.count(http.MethodGet, "/v1/metrics"); n != 1 {
			t.Errorf("GET /v1/metrics count after a second ready check = %d, want 1 (cached)", n)
		}
	})
	t.Run("no signal, vLLM assumed and not cached", func(t *testing.T) {
		var log nimReqLog
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			switch r.URL.Path {
			case "/v1/metrics":
				io.WriteString(w, nimNoSignalMetrics) //nolint:errcheck
			case "/v1/health/ready":
			default:
				http.NotFound(w, r)
			}
		})
		e := &agent.NIMEngine{}
		// Detection does not fail: the agent registers as the vLLM profile.
		if got := nimProfileOf(t, e, url, cl); got != "vllm" {
			t.Errorf("profile = %q, want vllm (assumed)", got)
		}
		// The assumption is not cached: the next ready check probes again.
		if err := e.WaitForReady(context.Background(), url, cl); err != nil {
			t.Fatalf("second WaitForReady: %v", err)
		}
		if n := log.count(http.MethodGet, "/v1/metrics"); n != 2 {
			t.Errorf("GET /v1/metrics count after two ready checks = %d, want 2 (assumed profile not cached)", n)
		}
	})
}

// TestNIM_WaitForReady_NoDetectionBeforeReady pins the order of events when
// the agent starts before the container is ready (the normal sidecar order).
// While NIM loads, /v1/health/ready answers 503 and /version and /v1/metrics
// answer 502: WaitForReady must fail without running detection, because
// detection run then would find no signal and lock in the vLLM profile, so an
// SGLang container would never get its SGLang delegate or warm-up. Once NIM is
// ready, the same engine detects the SGLang profile. Against the engine that
// detected before checking readiness, the phase-1 assertions fail: it probed
// /version and /v1/metrics, and cached vLLM.
func TestNIM_WaitForReady_NoDetectionBeforeReady(t *testing.T) {
	b, url, cl := newNIMPhasedBackend(t, nimSGLangMetricsFixture)
	e := &agent.NIMEngine{}

	// Phase 1: the container is loading.
	for i := 0; i < 3; i++ {
		err := e.WaitForReady(context.Background(), url, cl)
		if err == nil || err.Error() != "NIM health check failed: status 503" {
			t.Fatalf("WaitForReady while loading = %v, want NIM health check failed: status 503", err)
		}
	}
	if v, m := b.probes(); v != 0 || m != 0 {
		t.Errorf("detection ran before NIM was ready: GET /version = %d, GET /v1/metrics = %d, want 0 and 0", v, m)
	}
	if n := b.log.count(http.MethodGet, "/v1/health/ready"); n != 3 {
		t.Errorf("GET /v1/health/ready count = %d, want 3", n)
	}

	// Phase 2: ready, SGLang profile (/version 404, sglang: series).
	b.ready.Store(true)
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady once ready: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "sglang" {
		t.Errorf("delegate after the container became ready = %q, want sglang", got)
	}
	// The SGLang profile reports no engine version, without error; the vLLM
	// delegate would GET /version, get a 404 and fail.
	got, err := e.EngineVersion(context.Background(), url, cl)
	if err != nil || got != "" {
		t.Errorf("EngineVersion() = %q, %v; want \"\", nil (SGLang profile)", got, err)
	}
	if v, m := b.probes(); v != 1 || m != 1 {
		t.Errorf("probes after detection: GET /version = %d, GET /v1/metrics = %d, want 1 and 1", v, m)
	}

	// A further successful check does not probe again.
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady after detection: %v", err)
	}
	if v, m := b.probes(); v != 1 || m != 1 {
		t.Errorf("probes after another ready check: GET /version = %d, GET /v1/metrics = %d, want 1 and 1 (cached)", v, m)
	}
}

// TestNIM_WaitForReady_RefusedThenSGLang pins the case the 503/502 test above
// only approximates: an agent started before its NIM container exists at all,
// so every connection is refused. WaitForReady must fail without caching
// anything, and once the container comes up on that address as an SGLang
// profile (/version 404, sglang: series) the same engine detects it. An engine
// that detected before checking readiness cached the vLLM fallback after the
// refused connection and never switched.
func TestNIM_WaitForReady_RefusedThenSGLang(t *testing.T) {
	// Reserve an address, then free it so nothing listens there.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot reserve a loopback address: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("closing the reserved listener: %v", err)
	}
	url := "http://" + addr

	tr := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(tr.CloseIdleConnections)
	cl := &http.Client{Transport: tr}
	e := &agent.NIMEngine{}

	// Phase 1: connection refused.
	for i := 0; i < 3; i++ {
		err := e.WaitForReady(context.Background(), url, cl)
		if err == nil || !strings.HasPrefix(err.Error(), "cannot reach NIM server") {
			t.Fatalf("WaitForReady with the connection refused = %v, want cannot reach NIM server", err)
		}
	}

	// Phase 2: the container comes up on the same address as the SGLang profile.
	var reqs nimReqLog
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.add(r)
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/v1/metrics":
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		default: // /v1/health/ready: 200, empty body
		}
	}))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the reserved address %s was taken before the fake could bind it: %v", addr, err)
	}
	srv.Listener.Close() //nolint:errcheck // replace the unstarted server's own listener
	srv.Listener = ln
	srv.Start()
	t.Cleanup(srv.Close)

	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady once the container is up: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "sglang" {
		t.Errorf("delegate after the refused connections = %q, want sglang (the vLLM fallback must not have been cached)", got)
	}
	// Detection ran once, after readiness: one GET each, nothing earlier.
	if v, m := reqs.count(http.MethodGet, "/version"), reqs.count(http.MethodGet, "/v1/metrics"); v != 1 || m != 1 {
		t.Errorf("probes after the container came up: GET /version = %d, GET /v1/metrics = %d, want 1 and 1", v, m)
	}
}

// TestNIM_WaitForReady_NoSignalNotCached pins that a ready NIM with no
// detection signal yet runs on the assumed vLLM profile without caching it:
// the next WaitForReady retries detection and switches to SGLang as soon as
// the sglang: series appear.
func TestNIM_WaitForReady_NoSignalNotCached(t *testing.T) {
	b, url, cl := newNIMPhasedBackend(t, nimNoSignalMetrics)
	b.ready.Store(true)
	e := &agent.NIMEngine{}

	for i := 1; i <= 2; i++ {
		if err := e.WaitForReady(context.Background(), url, cl); err != nil {
			t.Fatalf("WaitForReady %d with no detection signal: %v", i, err)
		}
		if got := nimDelegateOf(t, e, cl); got != "vllm" {
			t.Errorf("delegate with no signal (check %d) = %q, want vllm (assumed)", i, got)
		}
		if v, m := b.probes(); v != i || m != i {
			t.Errorf("probes after check %d: GET /version = %d, GET /v1/metrics = %d, want %d each (detection retried, nothing cached)", i, v, m, i)
		}
	}

	b.metrics.Store(nimSGLangMetricsFixture)
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady once the sglang: series appeared: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "sglang" {
		t.Errorf("delegate once the sglang: series appeared = %q, want sglang", got)
	}
	// Now cached: no further probes.
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady after detection: %v", err)
	}
	if v, m := b.probes(); v != 3 || m != 3 {
		t.Errorf("probes after detection and one more check: GET /version = %d, GET /v1/metrics = %d, want 3 each", v, m)
	}
}

// TestNIM_WaitForReady_RedetectsAfterRestart pins that a failed readiness
// check marks the profile for re-detection, so a container restarted with
// another profile is detected again, cheaply: only the first successful
// check after a failure probes, and a recovery without a signal keeps the
// previous delegate and keeps the re-detection pending.
func TestNIM_WaitForReady_RedetectsAfterRestart(t *testing.T) {
	b, url, cl := newNIMPhasedBackend(t, nimNoSignalMetrics)
	e := &agent.NIMEngine{}

	// The vLLM profile: /version answers.
	b.ready.Store(true)
	b.versionOK.Store(true)
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "vllm" {
		t.Fatalf("delegate = %q, want vllm", got)
	}
	// Successful ticks do not probe again.
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	if v, m := b.probes(); v != 1 || m != 0 {
		t.Fatalf("probes: GET /version = %d, GET /v1/metrics = %d, want 1 and 0", v, m)
	}

	// The container restarts: readiness fails once. The cached delegate keeps
	// serving during the blip.
	b.ready.Store(false)
	if err := e.WaitForReady(context.Background(), url, cl); err == nil {
		t.Fatal("WaitForReady while the container restarts = nil error")
	}
	if got := nimDelegateOf(t, e, cl); got != "vllm" {
		t.Errorf("delegate during the blip = %q, want the cached vllm", got)
	}

	// It comes back with no signal: nothing replaces the cached delegate and
	// the re-detection stays pending.
	b.ready.Store(true)
	b.versionOK.Store(false)
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady after the restart: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "vllm" {
		t.Errorf("delegate after a restart with no signal = %q, want the previous vllm", got)
	}
	if v, m := b.probes(); v != 2 || m != 1 {
		t.Errorf("probes after the first check following the restart: GET /version = %d, GET /v1/metrics = %d, want 2 and 1", v, m)
	}

	// The SGLang series appear: the pending re-detection switches the profile.
	b.metrics.Store(nimSGLangMetricsFixture)
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady with the sglang: series: %v", err)
	}
	if got := nimDelegateOf(t, e, cl); got != "sglang" {
		t.Errorf("delegate after the restart onto the SGLang profile = %q, want sglang", got)
	}
	// Positive result clears the flag: further ticks do not probe.
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	if v, m := b.probes(); v != 3 || m != 2 {
		t.Errorf("probes at the end: GET /version = %d, GET /v1/metrics = %d, want 3 and 2", v, m)
	}
}

// TestNIM_NameReadyAndDiscovery pins the NIM readiness path, profile
// detection after it (vLLM profile) and delegated model discovery.
func TestNIM_NameReadyAndDiscovery(t *testing.T) {
	e := &agent.NIMEngine{}
	var gets []string
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		switch r.URL.Path {
		case "/v1/health/ready":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			io.WriteString(w, `{"data":[{"id":"nvidia/model-a"},{"id":"nvidia/model-b"}]}`) //nolint:errcheck
		}
	})

	if got := e.Name(); got != "nim" {
		t.Errorf("Name() = %q, want nim", got)
	}
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	// Readiness comes first; detection (/version) only after it answered.
	if len(gets) < 2 || gets[0] != "/v1/health/ready" || gets[1] != "/version" {
		t.Errorf("WaitForReady requests = %v, want /v1/health/ready then /version", gets)
	}
	for _, p := range gets {
		if p == "/health" {
			t.Errorf("WaitForReady requested the engines' /health, want only NIM's /v1/health/ready: %v", gets)
		}
	}
	models, err := e.DiscoverModels(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 2 || models[0] != "nvidia/model-a" || models[1] != "nvidia/model-b" {
		t.Errorf("DiscoverModels() = %v, want [nvidia/model-a nvidia/model-b]", models)
	}

	// Detection is remembered: a fresh backend that answers nothing but the
	// health check still reports ready (no second profile probe).
	url, cl = vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		} else {
			http.NotFound(w, r)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Errorf("WaitForReady after detection: %v", err)
	}

	// A not-ready NIM fails the readiness check, not the profile detection.
	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := (&agent.NIMEngine{}).WaitForReady(context.Background(), url, cl); err == nil || err.Error() != "NIM health check failed: status 503" {
		t.Errorf("WaitForReady(503) = %v, want NIM health check failed: status 503", err)
	}
}

// TestNIM_WaitForReady_SGLangProfile pins that a container whose proxy serves
// no /version but sglang: series on /v1/metrics is detected as the SGLang
// profile.
func TestNIM_WaitForReady_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	// Delegation to SGLangEngine: its discovery error names SGLang.
	if got := nimDelegateOf(t, e, cl); got != "sglang" {
		t.Errorf("delegate = %q, want sglang", got)
	}
}

// TestNIM_EngineVersion pins that the engine version comes from the engine
// endpoint, not the NIM release: the router's cache-salt gates compare
// against engine versions. The NIM release is only logged. The SGLang profile
// reports no engine version through the NIM proxy (/server_info is not
// exposed): an unknown version, without error.
func TestNIM_EngineVersion(t *testing.T) {
	t.Run("vllm profile", func(t *testing.T) {
		url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/version" {
				io.WriteString(w, `{"release":"2.1.7","openapi_spec":"..."}`) //nolint:errcheck
			}
		})
		e := &agent.NIMEngine{}
		if got := nimProfileOf(t, e, url, cl); got != "vllm" {
			t.Fatalf("profile = %q, want vllm", got)
		}
		got, err := e.EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "0.9.2" {
			t.Errorf("EngineVersion() = %q, want the vLLM version 0.9.2, not the NIM release 2.1.7", got)
		}
	})
	t.Run("sglang profile reports none", func(t *testing.T) {
		var log nimReqLog
		url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) { log.add(r) })
		e := &agent.NIMEngine{}
		// The profile must be detected first: without it the vLLM delegate
		// would read /version, get a 404 and fail.
		if got := nimProfileOf(t, e, url, cl); got != "sglang" {
			t.Fatalf("profile = %q, want sglang", got)
		}
		versionReads := log.count(http.MethodGet, "/version")
		got, err := e.EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "" {
			t.Errorf("EngineVersion() = %q, want an unknown (empty) version — the proxy exposes no /server_info", got)
		}
		if n := log.count(http.MethodGet, "/version"); n != versionReads {
			t.Errorf("EngineVersion read /version (%d requests after %d from detection); the SGLang profile has no engine version to read", n, versionReads)
		}
		if n := log.count(http.MethodGet, "/server_info"); n != 0 {
			t.Errorf("EngineVersion requested /server_info %d times", n)
		}
	})
}

// nimVLLMMetricsFixture is a representative reconstruction of a vLLM-profile
// /v1/metrics body, not a capture. It has leading # HELP/# TYPE comments and
// python_gc_* series before the first vllm: sample
// (vllm:estimated_flops_per_gpu_total, which the parser ignores), so the
// engine scan has to read past unrelated families.
const nimVLLMMetricsFixture = `# HELP python_gc_objects_collected_total Objects collected during GC
# TYPE python_gc_objects_collected_total counter
python_gc_objects_collected_total{generation="0"} 226
python_gc_objects_collected_total{generation="1"} 41
python_gc_objects_collected_total{generation="2"} 8
# HELP python_gc_uncollectable_objects Objects uncollectable during GC
# TYPE python_gc_uncollectable_objects counter
python_gc_uncollectable_objects{generation="0"} 0
python_gc_uncollectable_objects{generation="1"} 3
python_gc_uncollectable_objects{generation="2"} 0
# HELP python_info Python platform information
# TYPE python_info gauge
python_info{implementation="CPython",major="3",minor="12",patchlevel="3"} 1
# HELP process_start_time_seconds Start time of the process
# TYPE process_start_time_seconds gauge
process_start_time_seconds 1.735e+09
# HELP vllm:estimated_flops_per_gpu_total Estimated floating point operations per GPU
# TYPE vllm:estimated_flops_per_gpu_total counter
vllm:estimated_flops_per_gpu_total 1.2e+12
# HELP vllm:num_requests_running Number of requests currently running
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running 3
vllm:num_requests_waiting 1
vllm:kv_cache_usage_perc 0.42
vllm:num_preemptions_total 7
vllm:cache_config_info{model_name="meta/llama-3.1-8b-instruct",kv_cache_size_tokens="3200"} 1
# HELP vllm:time_to_first_token_seconds Time to first token
# TYPE vllm:time_to_first_token_seconds histogram
vllm:time_to_first_token_seconds_bucket{le="0.1"} 0
vllm:time_to_first_token_seconds_bucket{le="0.5"} 5
vllm:time_to_first_token_seconds_bucket{le="1.0"} 10
vllm:time_to_first_token_seconds_bucket{le="+Inf"} 10
vllm:time_to_first_token_seconds_sum 3.0
vllm:time_to_first_token_seconds_count 10
`

// nimSGLangMetricsFixture is a representative reconstruction of an
// SGLang-profile /v1/metrics body, not a capture. It opens with # HELP/# TYPE
// comments and the first sglang: sample on line 3, and carries the
// is_streaming-variant TTFT histogram from engine_sglang_test.go: merged,
// le=0.5→3, le=1.0→7, sum 4.2, count 7; decode tokens 800−7 and decode
// seconds 9.8−4.2 = 5.6.
const nimSGLangMetricsFixture = `# HELP sglang:token_usage The fraction of the KV/token cache in use
# TYPE sglang:token_usage gauge
sglang:token_usage 0.5
sglang:max_total_num_tokens 100000
sglang:num_running_reqs 3
sglang:num_queue_reqs 1
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="0.5"} 2
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="1.0"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="+Inf"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="0.5"} 1
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="1.0"} 3
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="+Inf"} 3
sglang:time_to_first_token_seconds_sum{is_streaming="true"} 2.4
sglang:time_to_first_token_seconds_sum{is_streaming="false"} 1.8
sglang:time_to_first_token_seconds_count{is_streaming="true"} 4
sglang:time_to_first_token_seconds_count{is_streaming="false"} 3
sglang:e2e_request_latency_seconds_sum{is_streaming="true"} 6.2
sglang:e2e_request_latency_seconds_sum{is_streaming="false"} 3.6
sglang:generation_tokens_total{is_streaming="true"} 500
sglang:generation_tokens_total{is_streaming="false"} 300
sglang:num_requests_total{is_streaming="true"} 4
sglang:num_requests_total{is_streaming="false"} 3
`

// TestNIM_ScrapeMetrics_VLLMProfile pins that a NIM container backed by the
// vLLM profile yields the same BackendMetrics as the vLLM engine itself: the
// scrape hits /v1/metrics and delegates to the vLLM parser. In the fixture the
// first vllm: sample sits behind python_gc_* series.
func TestNIM_ScrapeMetrics_VLLMProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed vLLM profile values")
	}

	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if math.Abs(*got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.42)
	assertF("KVCapacityTokens", m.KVCapacityTokens, 3200)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	assertF("PreemptionsTotal", m.PreemptionsTotal, 7)
	// Average = sum/count = 3.0/10 = 0.3.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.3)

	if m.P90TTFTSeconds == nil {
		t.Fatal("P90TTFTSeconds is nil")
	}
	if p := *m.P90TTFTSeconds; !(p > 0.5 && p <= 1.0) {
		t.Errorf("P90TTFTSeconds = %v, want within (0.5, 1.0]", p)
	}
}

// TestNIM_ScrapeMetrics_SGLangProfile pins that the SGLang profile's metrics
// are parsed too, with the is_streaming variants merged like the SGLang
// engine does.
func TestNIM_ScrapeMetrics_SGLangProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed SGLang profile values")
	}
	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if math.Abs(*got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.5)
	assertF("KVCapacityTokens", m.KVCapacityTokens, 100000)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	// Merged TTFT average = (2.4+1.8)/(4+3) = 0.6.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.6)
	if m.TTFTHistogram == nil || m.TTFTHistogram.Count != 7 || math.Abs(m.TTFTHistogram.Sum-4.2) > 1e-9 {
		t.Errorf("TTFTHistogram = %+v, want sum 4.2 count 7", m.TTFTHistogram)
	}
	// Decode tokens = 800 − 7.
	if m.DecodeTokensTotal == nil || *m.DecodeTokensTotal != 793 {
		t.Errorf("DecodeTokensTotal = %v, want 793", m.DecodeTokensTotal)
	}
	// Decode seconds = e2e (9.8) − TTFT (4.2).
	if m.DecodeSecondsTotal == nil || math.Abs(*m.DecodeSecondsTotal-5.6) > 1e-9 {
		t.Errorf("DecodeSecondsTotal = %v, want 5.6", m.DecodeSecondsTotal)
	}
}

// TestNIM_ScrapeMetrics_MatchesEngineParser pins usage equality: for the same
// metrics body, the NIM scrape's BackendMetrics equals the delegate engine's
// own parse, so NIM's figures are the figures the engine would report.
func TestNIM_ScrapeMetrics_MatchesEngineParser(t *testing.T) {
	t.Run("vllm profile", func(t *testing.T) {
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
		})
		nim, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("NIM ScrapeMetrics: %v", err)
		}
		eng, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("vLLM ScrapeMetrics: %v", err)
		}
		if !reflect.DeepEqual(nim, eng) {
			t.Errorf("NIM parse != vLLM parse:\nnim  = %+v\nvllm = %+v", nim, eng)
		}
	})
	t.Run("sglang profile", func(t *testing.T) {
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		})
		nim, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("NIM ScrapeMetrics: %v", err)
		}
		eng, err := (&agent.SGLangEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("SGLang ScrapeMetrics: %v", err)
		}
		if !reflect.DeepEqual(nim, eng) {
			t.Errorf("NIM parse != SGLang parse:\nnim    = %+v\nsglang = %+v", nim, eng)
		}
	})
}

// TestNIM_ScrapeMetrics_SGLangDecodeSecondsHeld pins that SGLang metrics
// scraped before WaitForReady still keep the parser's monotonic floor. The
// figure feeds the router's latency model, so a drop between scrapes —
// SGLang observes a request's TTFT at its first token but its e2e latency
// only when it finishes — would distort routing.
func TestNIM_ScrapeMetrics_SGLangDecodeSecondsHeld(t *testing.T) {
	body := "sglang:generation_tokens_total 1000\n" +
		"sglang:num_requests_total 10\n" +
		"sglang:e2e_request_latency_seconds_sum 20\n" +
		"sglang:time_to_first_token_seconds_sum 1\n"
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/v1/metrics":
			io.WriteString(w, body) //nolint:errcheck
		}
	})
	e := &agent.NIMEngine{}
	scrape := func() float64 {
		t.Helper()
		m, err := e.ScrapeMetrics(context.Background(), url, cl)
		if err != nil || m == nil || m.DecodeSecondsTotal == nil {
			t.Fatalf("ScrapeMetrics: m=%v err=%v", m, err)
		}
		return *m.DecodeSecondsTotal
	}

	if got := scrape(); got != 19 {
		t.Fatalf("first scrape = %v, want 19", got)
	}
	// A request reached its first token (TTFT +0.8), none finished: raw
	// 20 − 1.8 = 18.2, held at 19 by the delegate's floor.
	body = "sglang:generation_tokens_total 1000\n" +
		"sglang:num_requests_total 10\n" +
		"sglang:e2e_request_latency_seconds_sum 20\n" +
		"sglang:time_to_first_token_seconds_sum 1.8\n"
	if got := scrape(); got != 19 {
		t.Errorf("after a first token = %v, want 19 (held, not 18.2)", got)
	}
}

// TestNIM_ScrapeMetrics_UnknownProfile pins the no-data fallback: when the
// body carries neither vllm: nor sglang: series, the scrape returns (nil,
// nil) — no borrowed or zero figures.
func TestNIM_ScrapeMetrics_UnknownProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "some_other_engine:requests 1\n") //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics for an unknown profile", m)
	}
}

// TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile keeps comment text from
// making an unknown profile look like engine metrics.
func TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "# HELP something vllm:note example\n# TYPE something gauge\nsomething 1\n") //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics when vllm: appears only in a comment", m)
	}
}

// TestNIM_ScrapeMetrics_RequestsNIMPath pins the endpoint: NIM serves its
// Prometheus exposition on /v1/metrics (not the engines' /metrics), and one
// scrape performs exactly one GET there and never /metrics.
func TestNIM_ScrapeMetrics_RequestsNIMPath(t *testing.T) {
	var gets []string
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
	})

	if _, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl); err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}

	metricsHits, wrongPath := 0, 0
	for _, p := range gets {
		switch p {
		case "/v1/metrics":
			metricsHits++
		case "/metrics":
			wrongPath++
		}
	}
	if metricsHits != 1 {
		t.Errorf("GET /v1/metrics count = %d, want exactly 1", metricsHits)
	}
	if wrongPath != 0 {
		t.Errorf("GET /metrics count = %d, want 0", wrongPath)
	}
}

// TestNIM_Tokenize_SGLangProfileProxyPath pins that the SGLang profile's
// tokenization reaches the path the NIM proxy serves. The proxy 404s SGLang's
// /v1/tokenize; its /tokenize takes messages and applies the chat template.
// The handler records what it was asked and answers like that proxy.
func TestNIM_Tokenize_SGLangProfileProxyPath(t *testing.T) {
	e := &agent.NIMEngine{}
	var mu sync.Mutex
	var posts []string
	var sawV1Tokenize, sawAddGenerationPrompt bool
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			return
		}
		if r.URL.Path == "/v1/tokenize" {
			sawV1Tokenize = true
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/tokenize" {
			return
		}
		var req struct {
			Model               string              `json:"model"`
			Messages            []map[string]string `json:"messages"`
			AddGenerationPrompt *bool               `json:"add_generation_prompt"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			http.Error(w, `{"error":"messages required"}`, http.StatusBadRequest)
			return
		}
		mu.Lock()
		posts = append(posts, r.URL.Path)
		if req.AddGenerationPrompt != nil {
			sawAddGenerationPrompt = true
		}
		mu.Unlock()
		// Chat template applied: one message renders two tokens, and each
		// further message adds three (the message's own tokens plus the
		// opening token the probe looks for).
		switch len(req.Messages) {
		case 1:
			io.WriteString(w, `{"tokens":[5,6]}`) //nolint:errcheck
		default:
			io.WriteString(w, `{"tokens":[5,6,5,7,5,8]}`) //nolint:errcheck
		}
	})

	// WaitForReady detects the SGLang profile (no /version, sglang: series):
	// the delegating methods never probe, so without it they would use the
	// vLLM delegate, which also posts to /tokenize on NIM.
	if got := nimProfileOf(t, e, url, cl); got != "sglang" {
		t.Fatalf("profile = %q, want sglang", got)
	}
	toks, err := e.TokenizeChat(context.Background(), url, cl, "m", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("TokenizeChat: %v", err)
	}
	if len(toks) != 2 || toks[0] != 5 || toks[1] != 6 {
		t.Errorf("TokenizeChat = %v, want [5 6]", toks)
	}
	start, err := e.MessageStartToken(context.Background(), url, cl, "m")
	if err != nil {
		t.Fatalf("MessageStartToken: %v", err)
	}
	if start != 5 {
		t.Errorf("MessageStartToken = %d, want 5", start)
	}
	if sawV1Tokenize {
		t.Error("a tokenize request reached /v1/tokenize, which the NIM proxy 404s")
	}
	// The vLLM delegate's MessageStartToken sends add_generation_prompt:false;
	// the SGLang delegate's does not.
	mu.Lock()
	defer mu.Unlock()
	if sawAddGenerationPrompt {
		t.Error("a tokenize request carried add_generation_prompt, which only the vLLM delegate sends")
	}
	// TokenizeChat posts once; MessageStartToken renders one and three
	// messages, so it posts twice.
	if len(posts) != 3 {
		t.Errorf("POST /tokenize count = %d, want 3 (TokenizeChat plus two MessageStart probes)", len(posts))
	}
}

// TestNIM_ForwardChat delegates to the backend and surfaces its BackendError.
func TestNIM_ForwardChat(t *testing.T) {
	e := &agent.NIMEngine{}
	req := domain.ChatRequest{Model: "m", RawBytes: []byte(`{"model":"m","messages":[]}`)}
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			w.Header().Set("X-Backend", "nim")
			io.WriteString(w, `{"id":"c1","object":"chat.completion"}`) //nolint:errcheck
		}
	})
	if got := nimProfileOf(t, e, url, cl); got != "vllm" {
		t.Fatalf("profile = %q, want vllm", got)
	}
	body, hdr, err := e.ForwardChat(context.Background(), url, cl, "m", req)
	if err != nil {
		t.Fatalf("ForwardChat: %v", err)
	}
	if hdr.Get("X-Backend") != "nim" || string(body) != `{"id":"c1","object":"chat.completion"}` {
		t.Errorf("ForwardChat response = body %q, header %q", body, hdr.Get("X-Backend"))
	}

	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":"bad request"}`) //nolint:errcheck
	})
	_, _, err = e.ForwardChat(context.Background(), url, cl, "m", req)
	var be *agent.BackendError
	if !errors.As(err, &be) {
		t.Fatalf("expected *agent.BackendError, got %T (%v)", err, err)
	}
	if be.HTTPStatus != http.StatusBadRequest {
		t.Errorf("BackendError status = %d, want 400", be.HTTPStatus)
	}
}

// TestNIM_Warm_SGLangProfile pins that the SGLang profile's warm-up (a
// one-token chat completion) runs through the NIM engine. The vLLM profile
// needs no warm-up, so a warm-up request proves the SGLang delegate ran.
func TestNIM_Warm_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	var log nimReqLog
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		log.add(r)
		if r.URL.Path == "/v1/chat/completions" {
			fmt.Fprint(w, `{"id":"c1"}`)
		}
	})
	if got := nimProfileOf(t, e, url, cl); got != "sglang" {
		t.Fatalf("profile = %q, want sglang", got)
	}
	w, ok := any(e).(agent.Warmer)
	if !ok {
		t.Fatal("NIMEngine does not implement Warmer")
	}
	if err := w.Warm(context.Background(), url, cl, "m"); err != nil {
		t.Errorf("Warm: %v", err)
	}
	if n := log.count(http.MethodPost, "/v1/chat/completions"); n != 1 {
		t.Errorf("POST /v1/chat/completions count = %d, want 1 (the SGLang warm-up)", n)
	}
}

// TestNIM_Warm_VLLMProfile pins that the vLLM profile needs no warm-up.
func TestNIM_Warm_VLLMProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	var log nimReqLog
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) { log.add(r) })
	if got := nimProfileOf(t, e, url, cl); got != "vllm" {
		t.Fatalf("profile = %q, want vllm", got)
	}
	if err := e.Warm(context.Background(), url, cl, "m"); err != nil {
		t.Errorf("Warm: %v", err)
	}
	if n := log.count(http.MethodPost, "/v1/chat/completions"); n != 0 {
		t.Errorf("POST /v1/chat/completions count = %d, want 0 (no warm-up on the vLLM profile)", n)
	}
}
