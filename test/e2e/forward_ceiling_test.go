// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// With the router at its ceiling of forwards in flight (--max-forwards), a
// new request is refused at once with 503 no_capacity and Retry-After, and
// counted; the requests in flight are served, and so is a request sent once
// they are done.
func TestForwardCeiling_RefusesAtOnceAndRecovers(t *testing.T) {
	const delay = 2 * time.Second
	slow := slowBackend(t, delay)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) {
		c.MaxConcurrentForwards = 1
		c.MaxForwards = 2
	}})
	startAgent(t, cfg, slow.URL, filepath.Join(t.TempDir(), "a.key"))
	waitFor(t, 20*time.Second, "agent registered", func() bool { return modelHealthy(base) })
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	const counter = `hivenet_forward_refused_total{reason="ceiling"} `

	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, err := postChat(base, false); err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				codes[i] = resp.StatusCode
			}
		}()
	}
	time.Sleep(400 * time.Millisecond) // both are in flight: the ceiling

	start := time.Now()
	resp, err := postChat(base, false)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), `"no_capacity"`) || resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("at the ceiling: %d %s, Retry-After %q; want 503 no_capacity with Retry-After 1", resp.StatusCode, body, resp.Header.Get("Retry-After"))
	}
	if took := time.Since(start); took > delay/2 {
		t.Fatalf("refused after %v, want at once", took)
	}
	if got := metricLine(metricsURL, counter); got != counter+"1" {
		t.Errorf("%q, want %q", got, counter+"1")
	}

	wg.Wait()
	for i, c := range codes {
		if c != http.StatusOK {
			t.Errorf("request %d in flight at the ceiling: %d, want 200", i, c)
		}
	}
	if resp, err := postChat(base, false); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("after the requests in flight ended: %v %v, want 200", resp, err)
	} else {
		resp.Body.Close()
	}
}

// metricSum adds up every series of a metric.
func metricSum(t *testing.T, url, name string) float64 {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	sum := 0.0
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}
		var v float64
		if _, err := fmt.Sscan(line[strings.LastIndex(line, " ")+1:], &v); err == nil {
			sum += v
		}
	}
	return sum
}

// A request above its pool's share waits for a forward slot a short time
// only, then gets 429 concurrency_limit_exceeded with Retry-After, well
// before the request timeout; the request in flight is served.
func TestForwardSlot_ShortWaitThenRetry(t *testing.T) {
	const delay = 2 * time.Second
	slow := slowBackend(t, delay)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) {
		c.MaxConcurrentForwards = 1
		c.DefaultMaxInflightPerReplica = 0 // no share: every request uses the one slot
		c.ForwardSlotWait = 300 * time.Millisecond
	}})
	startAgent(t, cfg, slow.URL, filepath.Join(t.TempDir(), "a.key"))
	waitFor(t, 20*time.Second, "agent registered", func() bool { return modelHealthy(base) })
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"

	first := make(chan int, 1)
	go func() {
		resp, err := postChat(base, false)
		if err != nil {
			first <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		first <- resp.StatusCode
	}()
	time.Sleep(300 * time.Millisecond) // it holds the slot

	start := time.Now()
	resp, err := postChat(base, false)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(body), `"concurrency_limit_exceeded"`) || resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("no slot within the wait: %d %s, Retry-After %q; want 429 concurrency_limit_exceeded with Retry-After 1", resp.StatusCode, body, resp.Header.Get("Retry-After"))
	}
	if took := time.Since(start); took < 200*time.Millisecond || took > delay {
		t.Fatalf("answered after %v, want after the 300 ms wait and well before the request in flight ends", took)
	}
	if got := metricLine(metricsURL, `hivenet_forward_refused_total{reason="no_slot"} `); !strings.HasSuffix(got, " 1") {
		t.Errorf("refusal counter: %q, want 1", got)
	}
	if code := <-first; code != http.StatusOK {
		t.Fatalf("the request in flight: %d, want 200", code)
	}
}

// Every request that times out waiting for a forward slot is counted as a
// failed request: the handler's own deadline ends the request context too,
// and that must not be read as a client that left.
func TestForwardSlot_TimeoutsAreCounted(t *testing.T) {
	slow := slowBackend(t, 3*time.Second)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) {
		c.RequestTimeout = time.Second
		c.MaxConcurrentForwards = 1
		c.DefaultMaxInflightPerReplica = 0 // no share: every request uses the one slot
		c.ForwardSlotWait = 0              // wait until the deadline
	}})
	startAgent(t, cfg, slow.URL, filepath.Join(t.TempDir(), "a.key"))
	waitFor(t, 20*time.Second, "agent registered", func() bool { return modelHealthy(base) })
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	before := metricSum(t, metricsURL, "hivenet_tenant_requests_failed_total")

	const n = 30
	var wg sync.WaitGroup
	var mu sync.Mutex
	timeouts := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := postChat(base, false)
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusGatewayTimeout {
				mu.Lock()
				timeouts++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if timeouts != n {
		t.Fatalf("%d of %d requests got 504, want all (one holds the slot past the timeout, the others wait for it)", timeouts, n)
	}
	waitFor(t, 5*time.Second, "every timeout counted as a failed request", func() bool {
		return metricSum(t, metricsURL, "hivenet_tenant_requests_failed_total")-before >= n
	})
	if got := metricSum(t, metricsURL, "hivenet_tenant_requests_failed_total") - before; got != n {
		t.Fatalf("hivenet_tenant_requests_failed_total grew by %v for %d timeouts", got, n)
	}
}
