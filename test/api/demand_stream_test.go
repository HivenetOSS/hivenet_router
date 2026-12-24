// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"hivenet_router/internal/api"
	"hivenet_router/internal/wake"
)

// fakeDemandFeed is an in-process DemandFeed the test controls.
type fakeDemandFeed struct {
	snapshot []wake.DemandEntry
	changes  chan wake.DemandEntry
	pools    []bool // the pools argument of every subscription
}

func (f *fakeDemandFeed) SubscribeDemand(pools bool) ([]wake.DemandEntry, <-chan wake.DemandEntry, func()) {
	f.pools = append(f.pools, pools)
	return f.snapshot, f.changes, func() {}
}

func newDemandHandlers() *api.Handlers {
	return api.NewHandlers(
		nil, nil, nil, time.Second,
		nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, nil,
		nil,
	)
}

// TestDemandStream_SnapshotThenChange checks the wire shape: an
// `event: snapshot` frame with every model, then one `data:` frame per
// change.
func TestDemandStream_SnapshotThenChange(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ts := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	feed := &fakeDemandFeed{
		snapshot: []wake.DemandEntry{{Model: "qwen", Pending: 0, Active: 0, TS: ts}},
		changes:  make(chan wake.DemandEntry, 2),
	}
	h := newDemandHandlers()
	h.SetDemandFeed(feed)
	router := gin.New()
	router.GET("/admin/demand-stream", h.DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/admin/demand-stream", nil)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	frames := make(chan string, 4)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		var cur []string
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				frames <- strings.Join(cur, "\n")
				cur = nil
				continue
			}
			cur = append(cur, line)
		}
	}()
	frame := func() string {
		select {
		case f := <-frames:
			return f
		case <-time.After(2 * time.Second):
			t.Fatal("no SSE frame within 2s")
			return ""
		}
	}

	first := frame()
	require.Contains(t, first, "event: snapshot")
	require.Contains(t, first, `"models":[{"model":"qwen","pending":0,"active":0,"routed_since_wake":0,"ts":"2026-11-23T12:00:00Z"}]`)

	feed.changes <- wake.DemandEntry{Model: "qwen", Pending: 1, Active: 0, TS: ts}
	second := frame()
	require.Equal(t, `data: {"model":"qwen","pending":1,"active":0,"routed_since_wake":0,"ts":"2026-11-23T12:00:00Z"}`, second)

	feed.changes <- wake.DemandEntry{Model: "qwen", Pending: 0, Active: 1, LastRouted: ts, TS: ts}
	third := frame()
	require.Equal(t, `data: {"model":"qwen","pending":0,"active":1,"last_routed":"2026-11-23T12:00:00Z","routed_since_wake":0,"ts":"2026-11-23T12:00:00Z"}`, third)

	close(feed.changes) // the feed dropped this subscriber: the stream ends
	select {
	case f, ok := <-frames:
		require.False(t, ok && f != "", "unexpected frame %q", f)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestDemandStream_NotImplementedWithoutHold checks that the endpoint is
// off (501) when hold at zero is disabled.
func TestDemandStream_NotImplementedWithoutHold(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.GET("/admin/demand-stream", newDemandHandlers().DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/admin/demand-stream")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNotImplemented, resp.StatusCode)
}

// TestDemandStream_EndsWhenFeedStopped checks that a client connecting after
// the feed stopped (the router is shutting down) gets the snapshot and then
// an ended response, so it reconnects instead of hanging on keepalives.
func TestDemandStream_EndsWhenFeedStopped(t *testing.T) {
	gin.SetMode(gin.TestMode)
	closed := make(chan wake.DemandEntry)
	close(closed)
	h := newDemandHandlers()
	h.SetDemandFeed(&fakeDemandFeed{changes: closed})
	router := gin.New()
	router.GET("/admin/demand-stream", h.DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/admin/demand-stream", nil)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "stream did not end")
	require.Contains(t, string(body), "event: snapshot")
}

// TestDemandStream_PoolsQuery checks that reserved pools are reported only
// on request: no parameter and pools=false subscribe to the shared pools,
// pools=true to every pool, and an invalid value is a 400.
func TestDemandStream_PoolsQuery(t *testing.T) {
	gin.SetMode(gin.TestMode)
	closed := make(chan wake.DemandEntry)
	close(closed) // each stream ends after its snapshot
	feed := &fakeDemandFeed{changes: closed}
	h := newDemandHandlers()
	h.SetDemandFeed(feed)
	router := gin.New()
	router.GET("/admin/demand-stream", h.DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()
	for _, q := range []string{"", "?pools=false", "?pools=true"} {
		resp, err := http.Get(srv.URL + "/admin/demand-stream" + q)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode, q)
	}
	require.Equal(t, []bool{false, false, true}, feed.pools)

	resp, err := http.Get(srv.URL + "/admin/demand-stream?pools=yes-please")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Len(t, feed.pools, 3, "an invalid value must not subscribe")
}

// TestDemandStream_EndsOnDrain checks the demand feed on a router that
// shuts down: it stays open while the drain starts (a request still held
// here may need it to wake its model), and ends once no request is left
// (EndDemandFeed), so the client is not kept on a router that is leaving.
func TestDemandStream_EndsOnDrain(t *testing.T) {
	gin.SetMode(gin.TestMode)
	feed := &fakeDemandFeed{changes: make(chan wake.DemandEntry)}
	h := newDemandHandlers()
	h.SetDemandFeed(feed)
	router := gin.New()
	router.GET("/admin/demand-stream", h.DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/admin/demand-stream")
	require.NoError(t, err)
	defer resp.Body.Close()
	ended := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		close(ended)
	}()
	h.StartDrain()
	select {
	case <-ended:
		t.Fatal("the stream ended when the drain started, with requests possibly still held")
	case <-time.After(200 * time.Millisecond):
	}
	h.EndDemandFeed()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("the stream did not end once no request was left")
	}
}

// TestDemandStream_EndsWhenTheTokenIsRevoked checks that a long-lived admin
// stream re-checks its caller: once the credential is no longer valid (a
// token removed from the admin tokens file), the stream ends.
func TestDemandStream_EndsWhenTheTokenIsRevoked(t *testing.T) {
	gin.SetMode(gin.TestMode)
	feed := &fakeDemandFeed{changes: make(chan wake.DemandEntry)}
	h := newDemandHandlers()
	h.SetDemandFeed(feed)
	var revoked atomic.Bool
	h.SetAdminStreamRecheck(50*time.Millisecond, func(*http.Request) bool { return !revoked.Load() })
	router := gin.New()
	router.GET("/admin/demand-stream", h.DemandStream)
	srv := httptest.NewServer(router)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/admin/demand-stream")
	require.NoError(t, err)
	defer resp.Body.Close()
	ended := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		close(ended)
	}()
	select {
	case <-ended:
		t.Fatal("the stream ended while its token was valid")
	case <-time.After(300 * time.Millisecond):
	}
	revoked.Store(true)
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("the stream did not end after its token was revoked")
	}
}
