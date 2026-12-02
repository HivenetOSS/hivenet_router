// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// pushLoop keeps one push stream open, reconnecting with backoff.
func (g *Gate) pushLoop() {
	backoff := 500 * time.Millisecond
	for {
		cur := g.cur.Load()
		connected, err := g.subscribeOnce(g.url())
		g.pushUp.Store(false)
		g.m.pushUp.Set(0)
		if connected {
			backoff = 500 * time.Millisecond
		} else {
			g.next(cur)
			backoff = min(2*backoff, 5*time.Second)
		}
		if err != nil {
			log.Infof("billing: push stream: %v (retry in %s)", err, backoff)
		}
		select {
		case <-g.stop:
			return
		case <-time.After(backoff):
		}
	}
}

// subscribeOnce reads one push stream until it ends, goes silent past
// PushIdle, or the gate stops. connected reports whether it was accepted.
func (g *Gate) subscribeOnce(base string) (connected bool, err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		base+"/push?router="+url.QueryEscape(g.cfg.RouterID), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := g.sse.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("push status %s", resp.Status)
	}
	g.pushLast.Store(g.now().UnixMilli())
	g.pushUp.Store(true)
	g.m.pushUp.Set(1)
	go g.resync() // the stream is registered: re-send every cached user

	done := make(chan struct{})
	defer close(done)
	go func() { // watchdog: a stream without a line, not even a heartbeat, is dead
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-g.stop:
				cancel()
				return
			case <-t.C:
				if g.now().Sub(time.UnixMilli(g.pushLast.Load())) > g.cfg.PushIdle {
					g.m.pushSilent.Inc()
					log.Warnf("billing: push stream silent for %s, reconnecting", g.cfg.PushIdle)
					cancel()
					return
				}
			}
		}
	}()

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		g.pushLast.Store(g.now().UnixMilli())
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue
		}
		var s Snapshot
		if err := json.Unmarshal([]byte(strings.TrimSpace(data)), &s); err != nil || s.UserID == "" {
			g.m.pushBad.Inc()
			continue
		}
		g.m.pushEvents.WithLabelValues(eventLabel(s.Event)).Inc()
		g.mu.Lock()
		g.applyLocked(s, g.now(), false)
		g.unlock()
	}
	if ctx.Err() != nil {
		return true, nil
	}
	return true, sc.Err()
}

func eventLabel(e string) string {
	switch e {
	case "block", "unblock", "amount":
		return e
	}
	return "other"
}

// resync re-sends every cached user after a (re)connect; the service answers
// their current states and subscribes this router again.
func (g *Gate) resync() {
	g.mu.Lock()
	ids := make([]string, 0, len(g.entries))
	for id := range g.entries {
		ids = append(ids, id)
	}
	g.mu.Unlock()
	for len(ids) > 0 {
		chunk := ids[:min(1000, len(ids))]
		ids = ids[len(chunk):]
		var out SubsResponse
		if err := g.post("/subs", SubsRequest{Router: g.cfg.RouterID, Add: chunk}, &out); err != nil {
			log.Warnf("billing: resync: %v", err)
			return
		}
		now := g.now()
		g.mu.Lock()
		for _, s := range out.States {
			g.applyLocked(s, now, false)
		}
		g.unlock()
		g.m.resynced.Add(float64(len(chunk)))
	}
}

// pruneLoop forgets idle users without running requests and unsubscribes them.
func (g *Gate) pruneLoop() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
		}
		now := g.now()
		var gone []string
		g.mu.Lock()
		for id, e := range g.entries {
			if now.Sub(e.lastUsed) > g.cfg.IdleEvict && len(e.running) == 0 {
				delete(g.entries, id)
				gone = append(gone, id)
			}
		}
		g.m.cached.Set(float64(len(g.entries)))
		g.mu.Unlock()
		if len(gone) > 0 {
			if err := g.post("/subs", SubsRequest{Router: g.cfg.RouterID, Remove: gone}, nil); err != nil {
				log.Infof("billing: unsubscribe %d users: %v", len(gone), err)
			}
		}
	}
}

// ---------- HTTP ----------

func (g *Gate) post(path string, in, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), g.cfg.PostTimeout)
	defer cancel()
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return g.call(ctx, http.MethodPost, g.url()+path, b, out)
}

func (g *Gate) call(ctx context.Context, method, u string, body []byte, out any) error {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	req.Header.Set("X-Router", g.cfg.RouterID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		err := fmt.Errorf("%s %s: %s", method, u, resp.Status)
		if resp.StatusCode == http.StatusNotFound {
			err = fmt.Errorf("%w: %w", errUnknownUser, err)
		}
		return err
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func pathEscape(s string) string { return url.PathEscape(s) }
