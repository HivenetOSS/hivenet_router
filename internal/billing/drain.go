// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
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
			g.drainOnce()
		}
	}
}

// collectLocked takes the finals and the running counts that moved since
// the last drain.
func (g *Gate) collectLocked() []UsageRecord {
	out := g.finals
	g.finals = nil
	for _, e := range g.entries {
		for t := range e.running {
			if t.sentAny && t.output == t.sentOutput {
				continue
			}
			t.sentAny, t.sentOutput = true, t.output
			out = append(out, t.recordLocked(false))
		}
	}
	return out
}

// bufferLocked adds rec to the compacted outage buffer: the latest running
// count per stream, every final; a final replaces its stream's running count.
// spool also queues it for the disk spool.
func (g *Gate) bufferLocked(rec UsageRecord, spool bool) {
	if spool && g.spool != nil {
		g.spool.pending = append(g.spool.pending, rec)
	}
	if rec.Final {
		g.buf["f:"+rec.RequestID] = rec
		delete(g.buf, rec.RequestID)
		return
	}
	if _, fin := g.buf["f:"+rec.RequestID]; fin {
		return
	}
	if prev, ok := g.buf[rec.RequestID]; ok && prev.OutputTokens >= rec.OutputTokens {
		return
	}
	g.buf[rec.RequestID] = rec
}

// drainOnce ships this period's records and the outage buffer. On the first
// failure everything not acked goes back into the buffer.
func (g *Gate) drainOnce() {
	g.mu.Lock()
	fresh := g.collectLocked()
	nFresh := len(fresh)
	all := fresh
	for _, rec := range g.buf {
		all = append(all, rec)
	}
	g.buf = map[string]UsageRecord{}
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
	sent := 0
	for len(all) > 0 {
		n := min(drainBatch, len(all))
		if err := g.post("/usage", UsageBatch{Records: all[:n]}, nil); err != nil {
			g.m.drainFailed.Inc()
			if g.drainUp.Swap(false) {
				log.Warnf("billing: usage drain failed (%v); buffering until the service is back", err)
				g.m.drainUp.Set(0)
			}
			g.mu.Lock()
			for i, rec := range all {
				// spool what is not in the file yet: this period's new records
				g.bufferLocked(rec, sent+i < nFresh)
			}
			g.bufGaugeLocked()
			g.mu.Unlock()
			return
		}
		g.m.drained.Add(float64(n))
		all = all[n:]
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
		g.bufGaugeLocked()
		g.mu.Unlock()
		g.spoolSync()
	}
}

// replayLocked loads the spool of a previous run. Its running streams died
// with that process: each is closed as aborted at its last count.
func (g *Gate) replayLocked(recs []UsageRecord) {
	for _, rec := range recs {
		g.bufferLocked(rec, false)
	}
	closed := 0
	for id, rec := range g.buf {
		if rec.Final || len(id) > 2 && id[:2] == "f:" {
			continue
		}
		rec.Final, rec.Outcome, rec.Reason, rec.Ts = true, OutcomeAborted, "router_restart", g.now().UnixMilli()
		delete(g.buf, id)
		g.buf["f:"+id] = rec
		closed++
	}
	if len(recs) > 0 {
		log.Infof("billing: replayed %d spooled records, closed %d streams of the previous run", len(recs), closed)
	}
	g.m.replayed.Add(float64(len(recs)))
	// the file holds the raw records; rewrite it compacted
	if g.spool != nil {
		for _, rec := range g.buf {
			g.spool.pending = append(g.spool.pending, rec)
		}
		g.spool.rewrite = true
	}
	g.bufGaugeLocked()
}
