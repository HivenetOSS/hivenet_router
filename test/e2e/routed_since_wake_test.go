// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// TestDemandStreamRoutedSinceWakeEndToEnd: a model at zero is woken by one
// held request; the demand stream reports the request routed since the
// wake (routed_since_wake 1), then 2 after a second request.
func TestDemandStreamRoutedSinceWakeEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	backend := startStubBackend(t)
	base, cfg := startRouterWith(t, routerOpts{Mutate: func(c *config.Config) {
		c.SiteID = "site-a"
		c.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
		c.RedirectAllowedDomains = ".example.com"
	}})
	siblingMap := fmt.Sprintf(`{"schema":3,"version":1,"region":"eu",
		"sites":[{"id":"site-a","url":"https://site-a.example.com","country":"FR","eu":true}],
		"placements":[{"model":%q,"kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"}]}`, stubModel)
	resp, err := http.Post(base+"/admin/sibling-map", "application/json", strings.NewReader(siblingMap))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	stream, err := http.Get(base + "/admin/demand-stream")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	events := make(chan map[string]any, 64)
	go func() {
		sc := bufio.NewScanner(stream.Body)
		for sc.Scan() {
			line, ok := strings.CutPrefix(sc.Text(), "data: ")
			if !ok || strings.Contains(line, `"models"`) {
				continue // keepalives and the snapshot
			}
			var e map[string]any
			if json.Unmarshal([]byte(line), &e) == nil {
				events <- e
			}
		}
		close(events)
	}()
	waitRouted := func(n float64) {
		t.Helper()
		deadline := time.After(20 * time.Second)
		for {
			select {
			case e, ok := <-events:
				if !ok {
					t.Fatal("demand stream closed")
				}
				if e["model"] == stubModel && e["routed_since_wake"] == n {
					return
				}
			case <-deadline:
				t.Fatalf("no event with routed_since_wake %v", n)
			}
		}
	}

	held := make(chan error, 1)
	go func() {
		resp, err := postChat(base, false)
		if err == nil {
			resp.Body.Close()
		}
		held <- err
	}()
	waitFor(t, 5*time.Second, "the request held", func() bool {
		return metricLine("http://127.0.0.1"+cfg.MetricsPort+"/metrics", fmt.Sprintf(`hivenet_pending_demand{model=%q,pool=""} 1`, stubModel)) != ""
	})
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	waitRouted(1)
	resp, err = postChat(base, false)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	waitRouted(2)
}
