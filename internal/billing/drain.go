// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"sort"
	"time"
)

const drainBatch = 2000

// drainLoop ships usage every DrainInterval.
func (g *Gate) drainLoop() {
	t := time.NewTicker(g.cfg.DrainInterval)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
			// After a failed POST both the stop channel and the ticker can be
			// ready, and select picks at random: without this check Close
			// could sit through two or three more POSTs, each up to
			// PostTimeout, before it gets to write the spool.
			select {
			case <-g.stop:
				return
			default:
			}
			g.drainOnce()
		}
	}
}

// collectLocked takes the finals and the running counts that moved since
// the last drain, of requests already dispatched to a backend. It walks the
// running tickets only, not every cached user.
func (g *Gate) collectLocked() []UsageRecord {
	out := g.finals
	g.finals = nil
	for t := range g.running {
		if !t.dispatched || (t.sentAny && t.output == t.sentOutput) {
			continue
		}
		t.sentAny, t.sentOutput = true, t.output
		out = append(out, t.recordLocked(false))
	}
	return out
}

// heartbeat says this router instance is alive. The service closes the open
// streams of an instance that stops sending them (a crashed router).
func (g *Gate) heartbeat() UsageRecord {
	return UsageRecord{Heartbeat: true, RouterID: g.cfg.RouterID, Instance: g.instance,
		Site: g.cfg.Site, Ts: g.now().UnixMilli()}
}

// bufferLocked adds rec to the compacted outage buffer: the latest running
// count per stream, every final; a final replaces its stream's running count.
// spool also queues it for the disk spool. Heartbeats are never buffered.
func (g *Gate) bufferLocked(rec UsageRecord, spool bool) {
	if rec.Heartbeat {
		return
	}
	if spool && g.spool != nil {
		g.spool.pending = append(g.spool.pending, rec)
	}
	if rec.Final {
		g.buf["f:"+rec.RequestID] = rec
		delete(g.buf, rec.RequestID)
	} else if _, fin := g.buf["f:"+rec.RequestID]; !fin {
		if prev, ok := g.buf[rec.RequestID]; !ok || prev.OutputTokens < rec.OutputTokens {
			g.buf[rec.RequestID] = rec
		}
	}
}

// capBufferLocked keeps the outage buffer within SpoolMaxRecords: the oldest
// running counts go first (the service still gets their final, or closes the
// stream from the missing heartbeat), finals only when nothing else is left.
// Callers run it once per batch of bufferLocked calls, not per record: it
// sorts the buffer. A dropped final is billable usage lost, so it is logged
// (at most once a minute) as well as counted.
func (g *Gate) capBufferLocked() {
	over := len(g.buf) - g.cfg.SpoolMaxRecords
	if over <= 0 {
		return
	}
	type kv struct {
		k  string
		ts int64
		f  bool
	}
	all := make([]kv, 0, len(g.buf))
	for k, r := range g.buf {
		all = append(all, kv{k, r.Ts, r.Final})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].f != all[j].f {
			return !all[i].f // running first
		}
		return all[i].ts < all[j].ts
	})
	finals := 0
	for _, x := range all[:over] {
		delete(g.buf, x.k)
		g.m.bufferDropped.Inc()
		if x.f {
			finals++
		}
	}
	g.droppedFinals += finals
	if g.droppedFinals > 0 && g.now().Sub(g.lastDropLog) >= time.Minute {
		log.Errorf("billing: outage buffer full (%d records): dropped %d final usage records, their usage is lost",
			g.cfg.SpoolMaxRecords, g.droppedFinals)
		g.droppedFinals, g.lastDropLog = 0, g.now()
	}
}

// drainOnce ships this period's records, the outage buffer and a heartbeat.
// The buffer stays in place while it is posted, so a spool rewrite in the
// meantime still writes every unacked record; each acked batch removes its
// buffered records (unless they changed since). On the first failure this
// period's unsent records join the buffer and the next drain tries the next
// replica.
func (g *Gate) drainOnce() {
	g.mu.Lock()
	fresh := g.collectLocked()
	nFresh := len(fresh)
	all := fresh
	keys := make([]string, nFresh, nFresh+len(g.buf)) // buffer key per record; "" for fresh
	for k, rec := range g.buf {
		all = append(all, rec)
		keys = append(keys, k)
	}
	g.mu.Unlock()

	// lag: how long the oldest record waiting here has waited
	var oldest int64
	for _, rec := range all {
		if oldest == 0 || rec.Ts < oldest {
			oldest = rec.Ts
		}
	}
	if oldest > 0 {
		g.m.drainLag.Set(max(0, float64(g.now().UnixMilli()-oldest)/1000))
	}
	all = append(all, g.heartbeat())
	keys = append(keys, "")
	for sent := 0; sent < len(all); {
		n := min(drainBatch, len(all)-sent)
		cur := g.cur.Load()
		if err := g.post("/usage", UsageBatch{Records: all[sent : sent+n]}, nil); err != nil {
			g.m.drainFailed.Inc()
			g.next(cur) // a replica that refuses usage while it still answers lookups: try the other one
			if g.drainUp.Swap(false) {
				log.Warnf("billing: usage drain failed (%v); buffering until the service is back", err)
				g.m.drainUp.Set(0)
			}
			g.mu.Lock()
			for i := sent; i < nFresh; i++ {
				g.bufferLocked(all[i], true) // not in the spool yet
			}
			g.capBufferLocked()
			g.bufGaugeLocked()
			g.mu.Unlock()
			return
		}
		g.m.drained.Add(float64(n))
		g.mu.Lock()
		for i := sent; i < sent+n; i++ {
			if k := keys[i]; k != "" && g.buf[k] == all[i] {
				delete(g.buf, k)
			}
		}
		g.mu.Unlock()
		sent += n
	}
	if !g.drainUp.Swap(true) {
		log.Info("billing: usage drain recovered, outage buffer shipped")
		g.m.drainUp.Set(1)
	}
	g.m.drainLag.Set(0)
	g.mu.Lock()
	empty := len(g.buf) == 0
	if empty && g.spool != nil {
		g.spool.pending = nil
		g.spool.dropped = nil // nothing is spooled any more to forget
	}
	g.bufGaugeLocked()
	g.mu.Unlock()
	if empty {
		g.spoolClear()
	}
}

func (g *Gate) bufGaugeLocked() { g.m.buffered.Set(float64(len(g.buf))) }

// spoolLoop: while the drain is failing, move this second's records into the
// buffer and write them to the spool, on its own clock, so a crash loses at
// most about a second.
func (g *Gate) spoolLoop() {
	if g.spool == nil {
		return
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
		}
		if g.drainUp.Load() {
			continue
		}
		g.mu.Lock()
		for _, rec := range g.collectLocked() {
			g.bufferLocked(rec, true)
		}
		g.capBufferLocked()
		g.bufGaugeLocked()
		g.mu.Unlock()
		g.spoolSync()
	}
}

// replayLocked loads the spool of a previous run. Its running streams died
// with that process: each is closed as interrupted (not billed) at its last
// count, under the previous instance, which the service sees no heartbeat
// from either.
func (g *Gate) replayLocked(recs []UsageRecord) {
	for _, rec := range recs {
		g.bufferLocked(rec, false)
	}
	g.capBufferLocked()
	closed := 0
	for id, rec := range g.buf {
		if rec.Final || len(id) > 2 && id[:2] == "f:" {
			continue
		}
		rec.Final, rec.Outcome, rec.Reason, rec.Ts = true, OutcomeInterrupted, ReasonRouterRestart, g.now().UnixMilli()
		delete(g.buf, id)
		g.buf["f:"+id] = rec
		closed++
	}
	if len(recs) > 0 {
		log.Infof("billing: replayed %d spooled records, closed %d streams of the previous run", len(recs), closed)
	}
	g.m.replayed.Add(float64(len(recs)))
	// the file holds the raw records; rewrite it compacted (spoolSync writes
	// the whole buffer on a rewrite)
	if g.spool != nil && len(recs) > 0 {
		g.spool.rewrite = true
	}
	g.bufGaugeLocked()
}
