// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"context"
	"time"
)

// Ticket meters one admitted request. Methods are safe for concurrent use;
// after Finish or Discard the others are no-ops.
type Ticket struct {
	g *Gate
	e *entry // guarded by g.mu, like every field below

	id, user, key, model string
	started              time.Time

	input, output int     // latest counts
	counted       float64 // spend already counted for this request
	// inEpoch is the part of counted in the entry's current amount epoch:
	// what Discard or a true-up may take back from localSpend. Spend counted
	// before a newer amount arrived is already in that amount.
	inEpoch    float64
	epoch      uint64
	sentOutput int // output count of the last running record drained
	sentAny    bool
	cut        string // why the router cut it ("" = not cut)
	cancel     context.CancelFunc
	done       bool
}

// Bind registers the function that stops the request's backend call; a
// billing stop calls it. If the request was already cut, it is called now.
func (t *Ticket) Bind(cancel context.CancelFunc) {
	if t == nil {
		return
	}
	t.g.mu.Lock()
	defer t.g.unlock()
	if t.done {
		return
	}
	t.cancel = cancel
	if t.cut != "" {
		t.g.cancels = append(t.g.cancels, cancel)
	}
}

// Cut reports why billing stopped the request ("" if it did not).
func (t *Ticket) Cut() string {
	if t == nil {
		return ""
	}
	t.g.mu.Lock()
	defer t.g.mu.Unlock()
	return t.cut
}

// Track records the output tokens streamed so far (a running count,
// estimated or exact). Spend grows with it, and a local stop can fire.
func (t *Ticket) Track(outputTokens int) {
	if t == nil {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.unlock()
	if t.done || outputTokens <= t.output {
		return
	}
	cost := g.priceLocked(t.model).Output * float64(outputTokens-t.output)
	t.output = outputTokens
	g.spendLocked(t, cost)
}

// Finish ends the request with its final counts. exact says they came from
// the backend's usage object. outcome is OutcomeOK, OutcomeAborted or
// OutcomeError; a request the router cut is recorded as aborted whatever the
// caller says. Its tokens were served, so they are billed.
func (t *Ticket) Finish(inputTokens, outputTokens int, exact bool, outcome string) {
	if t == nil {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.done {
		return
	}
	reason := ""
	if t.cut != "" {
		outcome, reason = OutcomeAborted, t.cut
	}
	g.finishLocked(t, inputTokens, outputTokens, exact, outcome, reason)
}

// Discard ends a request that was never sent to a backend: nothing is
// billed and the admission's spend is returned.
func (t *Ticket) Discard() {
	if t == nil {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.done {
		return
	}
	t.done = true
	t.syncEpochLocked()
	t.e.localSpend -= t.inEpoch
	delete(t.e.running, t)
}

// syncEpochLocked drops inEpoch when a newer amount arrived since it was
// counted: that spend is in the new amount, not in localSpend.
func (t *Ticket) syncEpochLocked() {
	if t.epoch != t.e.epoch {
		t.epoch, t.inEpoch = t.e.epoch, 0
	}
}

func (g *Gate) finishLocked(t *Ticket, in, out int, exact bool, outcome, reason string) {
	p := g.priceLocked(t.model)
	if total := p.Input*float64(in) + p.Output*float64(out); total != t.counted {
		// true-up from the estimate to the final counts; never cuts (done).
		// A correction downwards takes back at most what is in this epoch.
		t.syncEpochLocked()
		delta := max(total-t.counted, -t.inEpoch)
		t.e.localSpend += delta
		t.inEpoch += delta
		t.counted = total
	}
	t.done = true
	t.input, t.output = in, out
	delete(t.e.running, t)
	rec := t.recordLocked(true)
	rec.Exact, rec.Outcome, rec.Reason = exact, outcome, reason
	g.finals = append(g.finals, rec)
	g.m.finals.WithLabelValues(outcome).Inc()
}

func (t *Ticket) recordLocked(final bool) UsageRecord {
	return UsageRecord{
		RequestID: t.id, UserID: t.user, KeyID: t.key, Model: t.model,
		InputTokens: t.input, OutputTokens: t.output, Final: final,
		Policloud: t.g.cfg.Policloud, RouterID: t.g.cfg.RouterID,
		StartedAt: t.started.UnixMilli(), Ts: t.g.now().UnixMilli(),
	}
}
