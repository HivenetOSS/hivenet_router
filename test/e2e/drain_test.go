// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
	"hivenet_router/internal/router"
)

// drainStack is a router with no auth and one agent on a backend that
// streams chunks chunks, gap apart.
func drainStack(t *testing.T, chunks int, gap time.Duration) (base, metricsURL string, r *router.Router) {
	t.Helper()
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	backend := slowStreamBackend(t, chunks, gap)
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) { c.RequestTimeout = time.Minute }})
	base, r, _ = launchRouter(t, cfg)
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	waitFor(t, 15*time.Second, "agent healthy", func() bool { return modelHealthy(base) })
	return base, "http://127.0.0.1" + cfg.MetricsPort + "/metrics", r
}

// streamResult is what a client read from a streamed chat.
type streamResult struct {
	chunks int
	done   bool // the stream ended with [DONE]
	took   time.Duration
}

// startStream sends a streamed chat and reads it to the end in the
// background; started is closed when the first chunk arrived.
func startStream(t *testing.T, base string) (started <-chan struct{}, result <-chan streamResult) {
	t.Helper()
	first := make(chan struct{})
	out := make(chan streamResult, 1)
	go func() {
		start := time.Now()
		body := fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, stubModel)
		resp, err := http.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			close(first)
			out <- streamResult{took: time.Since(start)}
			return
		}
		defer resp.Body.Close() //nolint:errcheck
		var res streamResult
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: {") {
				if res.chunks == 0 {
					close(first)
				}
				res.chunks++
			}
			if line == "data: [DONE]" {
				res.done = true
			}
		}
		if res.chunks == 0 {
			close(first)
		}
		res.took = time.Since(start)
		out <- res
	}()
	return first, out
}

func readyCode(t *testing.T, base string) int {
	t.Helper()
	resp, err := http.Get(base + "/ready")
	if err != nil {
		return 0
	}
	resp.Body.Close() //nolint:errcheck
	return resp.StatusCode
}

// TestDrain_WaitsForTheStream: on Drain the router is not ready at once,
// and a stream in progress, longer than the old fixed 5 s, runs to its
// end; Drain returns right after it, well before the grace.
func TestDrain_WaitsForTheStream(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, metricsURL, r := drainStack(t, 14, 500*time.Millisecond) // about 7 s
	started, result := startStream(t, base)
	<-started
	inFlight := "hivenet_requests_in_flight "
	if got := metricLine(metricsURL, inFlight); got != inFlight+"1" {
		t.Errorf("%q during the stream, want %s1", got, inFlight)
	}

	drained := make(chan time.Duration, 1)
	start := time.Now()
	go func() { r.Drain(context.Background(), 0, 30*time.Second); drained <- time.Since(start) }()
	// Not ready at once: /ready answers 503, or the listener is already
	// closed (the drain stops accepting connections right after).
	waitFor(t, 2*time.Second, "not ready after the drain started", func() bool { return readyCode(t, base) != http.StatusOK })
	if got := metricLine(metricsURL, "hivenet_draining "); got != "hivenet_draining 1" {
		t.Errorf("%q while draining, want hivenet_draining 1", got)
	}

	res := <-result
	if !res.done || res.chunks < 14 {
		t.Fatalf("stream: %d chunks, done %v; want the 14 of the backend and [DONE]: the drain cut it", res.chunks, res.done)
	}
	select {
	case d := <-drained:
		if d > 12*time.Second {
			t.Errorf("Drain returned after %v, want right after the stream (about 7 s)", d)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Drain did not return after the last request ended")
	}
}

// TestDrain_ClosesAtTheGrace: a stream longer than the grace is closed when
// the grace ends, and Drain returns then.
func TestDrain_ClosesAtTheGrace(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _, r := drainStack(t, 40, 500*time.Millisecond) // about 20 s
	started, result := startStream(t, base)
	<-started
	start := time.Now()
	r.Drain(context.Background(), 0, 2*time.Second)
	if d := time.Since(start); d < 2*time.Second || d > 6*time.Second {
		t.Errorf("Drain returned after %v, want at the 2 s grace (plus the forced close)", d)
	}
	select {
	case res := <-result:
		if res.done {
			t.Fatalf("stream ended normally (%d chunks): it should have been closed at the grace", res.chunks)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream was not closed at the grace")
	}
}

// TestDrain_NothingInProgress: with no request in progress, Drain returns at
// once, whatever the grace; an open admin feed does not hold it, and ends.
func TestDrain_NothingInProgress(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _, r := drainStack(t, 1, time.Millisecond)

	feedEnded := make(chan struct{})
	resp, err := http.Get(base + "/admin/registration-stream")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("registration stream: %d", resp.StatusCode)
	}
	go func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close() //nolint:errcheck
		close(feedEnded)
	}()

	start := time.Now()
	r.Drain(context.Background(), 0, time.Minute)
	// Well under the 1 s idle close: the feed itself ends on drain.
	if d := time.Since(start); d > 700*time.Millisecond {
		t.Fatalf("Drain took %v with nothing in progress, want at once (the admin feed held it?)", d)
	}
	select {
	case <-feedEnded:
	case <-time.After(3 * time.Second):
		t.Fatal("the admin feed did not end on drain")
	}
}

// TestDrain_HeldRequestServedIfTheModelWakes: a request held while its
// model is at zero keeps waiting during the drain, past the old fixed 5 s,
// and is served when the model's agent registers before the grace ends. The
// demand feed stays open meanwhile (an autoscaler may follow it to wake the
// model), and ends once the request is served.
func TestDrain_HeldRequestServedIfTheModelWakes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	backend := startStubBackend(t)
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) {
		c.SiteID = "site-a"
		c.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
		c.RedirectAllowedDomains = ".example.com"
	}})
	base, r, _ := launchRouter(t, cfg)
	siblingMap := fmt.Sprintf(`{"schema":3,"version":1,"region":"eu",
		"sites":[{"id":"site-a","url":"https://site-a.example.com","country":"FR","eu":true}],
		"placements":[{"model":%q,"kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"}]}`, stubModel)
	resp, err := http.Post(base+"/admin/sibling-map", "application/json", strings.NewReader(siblingMap))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sibling map push: %d", resp.StatusCode)
	}
	// Each request on its own connection: no connection opened in advance.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	feed, err := client.Get(base + "/admin/demand-stream")
	if err != nil {
		t.Fatal(err)
	}
	feedEnded := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, feed.Body)
		feed.Body.Close() //nolint:errcheck
		close(feedEnded)
	}()

	type result struct {
		status int
		body   string
	}
	done := make(chan result, 1)
	go func() {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`, stubModel)
		resp, err := client.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			done <- result{}
			return
		}
		defer resp.Body.Close() //nolint:errcheck
		b, _ := io.ReadAll(resp.Body)
		done <- result{resp.StatusCode, string(b)}
	}()
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	demand := fmt.Sprintf(`hivenet_pending_demand{model=%q,pool=""} `, stubModel)
	waitFor(t, 5*time.Second, "the request held", func() bool { return metricLine(metricsURL, demand) == demand+"1" })
	for _, want := range []string{"hivenet_requests_in_flight 1", "hivenet_requests_held 1"} {
		name := strings.Fields(want)[0] + " "
		if got := metricLine(metricsURL, name); got != want {
			t.Errorf("%q while the request is held, want %q", got, want)
		}
	}

	drained := make(chan struct{})
	go func() { r.Drain(context.Background(), 0, 30*time.Second); close(drained) }()
	time.Sleep(6 * time.Second) // past the old fixed 5 s
	select {
	case <-drained:
		t.Fatal("Drain returned while a request was held")
	case <-feedEnded:
		t.Fatal("the demand feed ended while a request was still held")
	default:
	}
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	select {
	case res := <-done:
		if res.status != http.StatusOK || !strings.Contains(res.body, "PONG") {
			t.Fatalf("held request: %d %q, want 200 with the answer", res.status, res.body)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the held request was not served during the drain")
	}
	served := time.Now()
	for name, ch := range map[string]chan struct{}{"Drain": drained, "the demand feed": feedEnded} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not end after the held request was served", name)
		}
	}
	// Well under the 1 s idle close: the demand feed ends by itself once no
	// request is left, and Drain returns with it.
	if d := time.Since(served); d > 700*time.Millisecond {
		t.Errorf("Drain and the demand feed ended %v after the last request, want at once", d)
	}
	if got := metricLine(metricsURL, "hivenet_requests_in_flight "); got != "hivenet_requests_in_flight 0" {
		t.Errorf("%q after the drain, want 0", got)
	}
}

// TestDrain_SecondSignalStops: cancelling Drain's context (a second signal)
// closes the requests in progress at once, before the grace.
func TestDrain_SecondSignalStops(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _, r := drainStack(t, 40, 500*time.Millisecond) // about 20 s
	started, result := startStream(t, base)
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(time.Second, cancel)
	start := time.Now()
	r.Drain(ctx, 0, time.Minute)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Drain returned after %v, want about 1 s after the second signal", d)
	}
	if res := <-result; res.done {
		t.Fatal("the stream ended normally: it should have been closed by the second signal")
	}
}

// TestDrain_DelayKeepsServing: during the drain delay the router reports not
// ready and still serves the requests that arrive, on new connections too:
// a load balancer learns that the router is leaving a moment after the
// router does. After the delay the listener is closed. A second signal (the
// context) ends the delay at once.
func TestDrain_DelayKeepsServing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _, r := drainStack(t, 1, time.Millisecond)
	fresh := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	chat := func() int {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, stubModel)
		resp, err := fresh.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			return 0
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close() //nolint:errcheck
		return resp.StatusCode
	}

	const delay = 1500 * time.Millisecond
	start := time.Now()
	drained := make(chan time.Duration, 1)
	go func() { r.Drain(context.Background(), delay, time.Minute); drained <- time.Since(start) }()
	waitFor(t, time.Second, "not ready at once", func() bool { return readyCode(t, base) == http.StatusServiceUnavailable })
	for i := 0; i < 3; i++ {
		if code := chat(); code != http.StatusOK {
			t.Fatalf("request %d during the drain delay (after %v): %d, want 200", i, time.Since(start).Round(time.Millisecond), code)
		}
	}
	if d := time.Since(start); d > delay-200*time.Millisecond {
		t.Fatalf("the requests of the delay took %v, the test cannot tell the delay from what follows", d)
	}
	select {
	case d := <-drained:
		if d < delay || d > delay+2*time.Second {
			t.Fatalf("Drain took %v, want the %v delay, then at once (nothing in progress)", d, delay)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Drain did not return")
	}
	if code := chat(); code != 0 {
		t.Fatalf("a request after the delay: %d, want the connection refused", code)
	}
}

// TestDrain_SecondSignalEndsTheDelay: the context that stops the drain also
// ends the delay.
func TestDrain_SecondSignalEndsTheDelay(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	_, _, r := drainStack(t, 1, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(200 * time.Millisecond); cancel() }()
	start := time.Now()
	r.Drain(ctx, time.Minute, time.Minute)
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Drain took %v after its context ended during the delay, want at once", d)
	}
}

// TestDrain_ClosesIdleConnections: with nothing in progress, connections a
// client opened in advance and keeps idle do not hold the drain: the router
// closes them about a second after the last inference request ended.
func TestDrain_ClosesIdleConnections(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _, r := drainStack(t, 1, time.Millisecond)
	// Connections that sent nothing yet: the server does not count them as
	// idle, so only the close of what is left ends them.
	var conns []net.Conn
	for i := 0; i < 4; i++ {
		c, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		t.Cleanup(func() { c.Close() }) //nolint:errcheck
	}
	time.Sleep(100 * time.Millisecond) // accepted

	start := time.Now()
	r.Drain(context.Background(), 0, time.Minute)
	if d := time.Since(start); d < 500*time.Millisecond || d > 5*time.Second {
		t.Fatalf("Drain took %v with only idle connections, want about 1 s (not at once, and not the grace)", d)
	}
	for i, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("connection %d is still open after the drain (read: %v)", i, err)
		}
	}
}

// TestDrain_CutAtTheGraceIsAudited: a request the drain cuts at the grace is
// not logged as a success. A stream keeps the 200 it had sent, with the error
// code "shutdown"; a request that had answered nothing is logged as 503.
func TestDrain_CutAtTheGraceIsAudited(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	cut := func(t *testing.T, base string, r *router.Router, stream bool) map[string]any {
		t.Helper()
		before := auditLines(t)
		done := make(chan struct{})
		go func() {
			defer close(done)
			body := fmt.Sprintf(`{"model":%q,"stream":%v,"messages":[{"role":"user","content":"hi"}]}`, stubModel, stream)
			resp, err := http.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(body))
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close() //nolint:errcheck
			}
		}()
		waitFor(t, 5*time.Second, "the request is in progress", func() bool { return r.InferenceInFlight() == 1 })
		time.Sleep(300 * time.Millisecond)
		r.Drain(context.Background(), 0, time.Second)
		<-done
		for id, rec := range auditLines(t) {
			if _, old := before[id]; !old && rec["model"] == stubModel {
				return rec
			}
		}
		t.Fatal("no audit line for the request cut at the grace")
		return nil
	}

	t.Run("stream", func(t *testing.T) {
		base, _, r := drainStack(t, 40, 500*time.Millisecond) // about 20 s
		rec := cut(t, base, r, true)
		if rec["error_code"] != "shutdown" || rec["level"] != "error" || rec["status_code"] != float64(200) {
			t.Fatalf("audit line of a stream cut at the grace: status %v, error_code %q, level %q; want 200, shutdown, error", rec["status_code"], rec["error_code"], rec["level"])
		}
	})
	t.Run("no answer yet", func(t *testing.T) {
		t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
		backend := slowBackend(t, 20*time.Second)
		cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) { c.RequestTimeout = time.Minute }})
		base, r, _ := launchRouter(t, cfg)
		startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
		waitFor(t, 15*time.Second, "agent healthy", func() bool { return modelHealthy(base) })
		rec := cut(t, base, r, false)
		if rec["error_code"] != "shutdown" || rec["level"] != "error" || rec["status_code"] != float64(503) {
			t.Fatalf("audit line of a request cut before its answer: status %v, error_code %q, level %q; want 503, shutdown, error", rec["status_code"], rec["error_code"], rec["level"])
		}
	})
}
