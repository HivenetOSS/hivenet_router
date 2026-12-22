// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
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
	go func() { r.Drain(context.Background(), 30*time.Second); drained <- time.Since(start) }()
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
	r.Drain(context.Background(), 2*time.Second)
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
	r.Drain(context.Background(), time.Minute)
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
	go func() { r.Drain(context.Background(), 30*time.Second); close(drained) }()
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
	r.Drain(ctx, time.Minute)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Drain returned after %v, want about 1 s after the second signal", d)
	}
	if res := <-result; res.done {
		t.Fatal("the stream ended normally: it should have been closed by the second signal")
	}
}
