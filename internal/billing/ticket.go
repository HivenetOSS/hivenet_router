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

	id, user, key, model, kind string
	started                    time.Time

	input, output int     // latest counts
	cached        int     // backend-reported cached prompt tokens (final only)
	counted       float64 // spend already counted for this request
	// inEpoch is the part of counted in the entry's current amount epoch:
	// what Discard or a true-up may take back from localSpend. Spend counted
	// before a newer amount arrived is already in that amount.
	inEpoch float64
	epoch   uint64
	// dispatched: the request was handed to a backend. Running records are
	// sent only after that, so a request that waits in the queue and is then
	// refused leaves nothing open on the service.
	dispatched bool
	sentOutput int // output count of the last running record drained
	sentAny    bool
	cut        string // why the router cut it ("" = not cut)
	cancel     context.CancelFunc
	done       bool
}

// Bind registers the function that stops the request's backend call; a
// billing stop calls it. If the request was already cut, it is called now.
// Binding marks the request dispatched.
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
	t.dispatched = true
	if t.cut != "" {
		t.g.cancels = append(t.g.cancels, cancel)
	}
}

// SetCached records the prompt tokens the backend reported serving from its
// prefix cache; call it before Finish, only for a count the backend reported.
func (t *Ticket) SetCached(tokens int) {
	if t == nil || tokens <= 0 {
		return
	}
	t.g.mu.Lock()
	defer t.g.mu.Unlock()
	t.cached = tokens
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

// AddInput adds input tokens estimated after admission (the handler knows
// the prompt size only once it has parsed the body) and counts their spend.
func (t *Ticket) AddInput(tokens int) {
	if t == nil || tokens <= 0 {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.unlock()
	if t.done {
		return
	}
	t.input += tokens
	g.spendLocked(t, g.priceLocked(t.model).Input*float64(tokens))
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
// the backend's usage object. outcome is one of the Outcome constants and
// reason, when set, says why it was aborted or interrupted. A request the
// router cut is recorded as aborted with the cut's reason whatever the
// caller says: its tokens were served, so they are billed.
func (t *Ticket) Finish(inputTokens, outputTokens int, exact bool, outcome, reason string) {
	if t == nil {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.done {
		return
	}
	if t.cut != "" {
		outcome, reason = OutcomeAborted, t.cut
	}
	if !exact {
		// An estimate never records less than the stream already showed.
		inputTokens, outputTokens = max(inputTokens, t.input), max(outputTokens, t.output)
	}
	g.finishLocked(t, inputTokens, outputTokens, exact, outcome, reason)
}

// FinishUnserved ends a request that reached no output: the deadline passed
// with no response, or the backend failed before sending anything. The zero
// counts are real, not an estimate, so nothing is billed and the admission's
// input estimate is given back. A request the router cut was served up to the
// cut and goes through Finish as usual.
func (t *Ticket) FinishUnserved(outcome, reason string) {
	if t == nil {
		return
	}
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.done {
		return
	}
	if t.cut != "" {
		// served up to the cut: the counts so far are billed, as in Finish
		g.finishLocked(t, t.input, t.output, false, OutcomeAborted, t.cut)
		return
	}
	g.finishLocked(t, 0, 0, true, outcome, reason)
}

// Discard ends a request that was not served by us: never sent to a
// backend, or answered by the customer's own provider (BYOK). Nothing is
// billed, the admission's spend is returned, and any running record still
// waiting here (buffer, spool) is dropped; one already acked by the service
// is closed with a discarded final so it does not stay open there.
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
	delete(g.running, t)
	_, buffered := g.buf[t.id]
	if buffered {
		delete(g.buf, t.id)
		g.bufGaugeLocked()
	}
	g.spool.dropLocked(t.id, buffered)
	if t.sentAny {
		rec := t.recordLocked(true)
		rec.InputTokens, rec.OutputTokens = 0, 0
		rec.Outcome, rec.Reason = OutcomeInterrupted, "discarded"
		g.finals = append(g.finals, rec)
	}
	g.m.discarded.Inc()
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
	delete(g.running, t)
	rec := t.recordLocked(true)
	rec.Exact, rec.Outcome, rec.Reason = exact, outcome, reason
	g.finals = append(g.finals, rec)
	g.m.finals.WithLabelValues(outcome).Inc()
}

func (t *Ticket) recordLocked(final bool) UsageRecord {
	rec := UsageRecord{
		RequestID: t.id, UserID: t.user, KeyID: t.key, Model: t.model, Kind: t.kind,
		InputTokens: t.input, OutputTokens: t.output, Final: final,
		Site: t.g.cfg.Site, RouterID: t.g.cfg.RouterID, Instance: t.g.instance,
		StartedAt: t.started.UnixMilli(), Ts: t.g.now().UnixMilli(),
	}
	if final {
		rec.CachedInputTokens = t.cached
	}
	return rec
}
