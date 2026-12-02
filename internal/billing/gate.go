// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package billing connects the router to an external billing service that
// decides, per user, whether inference may be served ("central gate").
//
// The router asks the service once per user and caches the answer; the
// service pushes every change (a block when the balance reaches zero, an
// unblock after a top-up, the balance itself) to the routers holding the
// user. The router meters each request and drains its usage to the service
// every second: a running count while a stream is open, one final record
// when it ends. The service keeps the balance and charges it; the router
// only stops users:
//
//   - blocked: new requests are refused (402); when the balance ran out
//     (no_credits) running streams are cut too;
//   - low balance: the router counts the user's spend on it against the
//     pushed amount and stops the user there, without waiting for the block;
//   - service unreachable: cached users keep working for at most the stale
//     ceiling and at most this router's share of the last amount
//     (amount / subscribers), and running streams are cut at that share;
//     users the router has not seen are refused (503, fail closed).
//
// While the service is unreachable, usage is kept compacted (the latest
// running count per stream plus the finals) and, with a spool directory,
// written to disk every second, so a router restart during an outage
// replays it. Streams that died with the process are closed as aborted.
//
// The package is off unless a service URL is configured.
package billing

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	logging "github.com/ipfs/go-log/v2"
)

var log = logging.Logger("billing")

// Config configures a Gate. Zero durations take the defaults below.
type Config struct {
	// URLs of the billing service replicas, tried in turn.
	URLs []string
	// RouterID names this router to the service (subscriptions, records).
	RouterID string
	// Policloud is stamped on usage records.
	Policloud string

	TTLAllowed    time.Duration // re-ask about an allowed user after this (45 s)
	TTLBlocked    time.Duration // re-ask about a blocked user after this (10 s)
	StaleCeiling  time.Duration // service unreachable: serve a cached user at most this long (2 h)
	IdleEvict     time.Duration // forget a user unused this long (10 min)
	PushIdle      time.Duration // push stream silent this long: reconnect (15 s)
	DrainInterval time.Duration // usage drain period (1 s)
	LookupTimeout time.Duration // per lookup attempt (2 s)
	PostTimeout   time.Duration // usage and subscription calls (5 s)

	// SpoolDir, when set, keeps the outage buffer on disk there.
	SpoolDir string

	// HTTPClient for calls; nil uses a pooled client.
	HTTPClient *http.Client
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	set(&c.TTLAllowed, 45*time.Second)
	set(&c.TTLBlocked, 10*time.Second)
	set(&c.StaleCeiling, 2*time.Hour)
	set(&c.IdleEvict, 10*time.Minute)
	set(&c.PushIdle, 15*time.Second)
	set(&c.DrainInterval, time.Second)
	set(&c.LookupTimeout, 2*time.Second)
	set(&c.PostTimeout, 5*time.Second)
}

// Decision is the admission answer. Status 0 means admitted.
type Decision struct {
	Status int    // 402 or 503 when refused
	Reason string // why: no_credits, outage_cap, billing_unavailable, ...
}

// Admitted reports whether the request may be served.
func (d Decision) Admitted() bool { return d.Status == 0 }

// entry is the cached state of one user. Guarded by Gate.mu.
type entry struct {
	authorized  bool
	reason      string
	amount      float64
	subscribers int
	low         bool
	version     int64
	confirmedAt time.Time
	lastUsed    time.Time
	localSpend  float64 // spend on this router since amount arrived
	epoch       uint64  // bumped when a newer amount arrives (localSpend restarts)
	running     map[*Ticket]struct{}
}

// Gate is the router side of the billing service. Safe for concurrent use.
type Gate struct {
	cfg    Config
	client *http.Client
	sse    *http.Client
	now    func() time.Time
	m      *gateMetrics

	mu      sync.Mutex
	entries map[string]*entry
	prices  map[string]Price
	finals  []UsageRecord          // finished, not drained yet
	cancels []func()               // cut functions to run once g.mu is released (see unlock)
	buf     map[string]UsageRecord // compacted outage buffer: request id (running) or "f:"+id (final)
	spool   *spool

	sfMu sync.Mutex
	sf   map[string]*lookupCall

	cur      atomic.Uint32 // replica in use
	pushUp   atomic.Bool
	pushLast atomic.Int64 // unix ms of the last line on the push stream
	drainUp  atomic.Bool

	stop    chan struct{}
	stopped sync.WaitGroup
	closing sync.Once
}

type lookupCall struct {
	done chan struct{}
	snap Snapshot
	err  error
}

// New builds a Gate; Start begins its background work.
func New(cfg Config) (*Gate, error) {
	if len(cfg.URLs) == 0 {
		return nil, errors.New("billing: no service URL")
	}
	for i, u := range cfg.URLs {
		cfg.URLs[i] = strings.TrimRight(strings.TrimSpace(u), "/")
		if cfg.URLs[i] == "" {
			return nil, errors.New("billing: empty service URL")
		}
	}
	if cfg.RouterID == "" {
		return nil, errors.New("billing: router id required")
	}
	cfg.defaults()
	g := &Gate{
		cfg:     cfg,
		client:  cfg.HTTPClient,
		sse:     &http.Client{},
		now:     time.Now,
		m:       newGateMetrics(),
		entries: map[string]*entry{},
		buf:     map[string]UsageRecord{},
		sf:      map[string]*lookupCall{},
		stop:    make(chan struct{}),
	}
	if g.client == nil {
		g.client = &http.Client{Transport: &http.Transport{
			MaxIdleConns: 64, MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second,
		}}
	}
	g.drainUp.Store(true)
	if cfg.SpoolDir != "" {
		sp, recs, err := openSpool(cfg.SpoolDir)
		if err != nil {
			return nil, err
		}
		g.spool = sp
		g.replayLocked(recs)
	}
	return g, nil
}

// Start runs the push stream, the drain, the spool and idle eviction.
func (g *Gate) Start() {
	g.loop(g.pushLoop)
	g.loop(g.drainLoop)
	g.loop(g.spoolLoop)
	g.loop(g.pruneLoop)
}

func (g *Gate) loop(f func()) {
	g.stopped.Add(1)
	go func() { defer g.stopped.Done(); f() }()
}

// Close stops the background work, closes every running stream as aborted
// and drains once; what is not acked stays in the spool.
func (g *Gate) Close() {
	g.closing.Do(func() {
		close(g.stop)
		g.stopped.Wait()
		g.mu.Lock()
		for _, e := range g.entries {
			for t := range e.running {
				g.finishLocked(t, t.input, t.output, false, OutcomeAborted, "shutdown")
			}
		}
		g.mu.Unlock()
		g.drainOnce()
		g.spoolSync()
		if g.spool != nil {
			g.spool.close()
		}
	})
}

// unlock releases g.mu, then runs the cut functions queued while it was
// held: a cut closes the backend response body, which may block on the
// network, so it never runs under the gate's lock. Every path that can cut
// (cutUserLocked) must release g.mu through unlock.
func (g *Gate) unlock() {
	fns := g.cancels
	g.cancels = nil
	g.mu.Unlock()
	for _, f := range fns {
		f()
	}
}

// Reachable reports whether the service is reachable both ways (push stream
// up, last drain acked).
func (g *Gate) Reachable() bool { return g.pushUp.Load() && g.drainUp.Load() }

func (g *Gate) url() string {
	return g.cfg.URLs[int(g.cur.Load())%len(g.cfg.URLs)]
}

// next moves to the next replica after a failure on from.
func (g *Gate) next(from uint32) {
	g.cur.CompareAndSwap(from, from+1)
}

// ---------- admission ----------

// Admit decides whether user may be served now. On admission it returns a
// Ticket that meters the request; the caller must end it (Finish or Discard).
// inputTokens is the prompt estimate, counted as spend at once.
func (g *Gate) Admit(ctx context.Context, user, key, model, requestID string, inputTokens int) (*Ticket, Decision) {
	now := g.now()
	g.mu.Lock()
	if e := g.entries[user]; e != nil {
		e.lastUsed = now
		if d, ok := g.decideLocked(e, now); ok {
			t := g.admitLocked(d, e, user, key, model, requestID, inputTokens, now)
			g.unlock()
			return t, d
		}
	}
	g.unlock()

	snap, err := g.lookup(ctx, user)
	now = g.now()
	g.mu.Lock()
	defer g.unlock()
	if err == nil {
		g.m.lookups.WithLabelValues("ok").Inc()
		e := g.applyLocked(snap, now, true)
		e.lastUsed = now
		d := Decision{}
		if !e.authorized {
			d = Decision{Status: http.StatusPaymentRequired, Reason: reasonOr(e.reason)}
		}
		return g.admitLocked(d, e, user, key, model, requestID, inputTokens, now), d
	}
	if errors.Is(err, errUnknownUser) {
		// not cached: a top-up or a new account must be seen on the next try
		g.m.lookups.WithLabelValues("unknown").Inc()
		g.m.denials.WithLabelValues(ReasonUnknownAccount).Inc()
		return nil, Decision{Status: http.StatusPaymentRequired, Reason: ReasonUnknownAccount}
	}
	g.m.lookups.WithLabelValues("failed").Inc()
	e := g.entries[user]
	if e == nil {
		g.m.denials.WithLabelValues("fail_closed").Inc()
		return nil, Decision{Status: http.StatusServiceUnavailable, Reason: "billing_unavailable"}
	}
	d := g.outageRuleLocked(e, now)
	return g.admitLocked(d, e, user, key, model, requestID, inputTokens, now), d
}

func (g *Gate) admitLocked(d Decision, e *entry, user, key, model, requestID string, inputTokens int, now time.Time) *Ticket {
	if !d.Admitted() {
		if d.Status == http.StatusPaymentRequired || d.Status == http.StatusServiceUnavailable {
			g.m.denials.WithLabelValues(d.Reason).Inc()
		}
		return nil
	}
	t := &Ticket{g: g, e: e, id: requestID, user: user, key: key, model: model,
		started: now, input: inputTokens, epoch: e.epoch}
	if e.running == nil {
		e.running = map[*Ticket]struct{}{}
	}
	e.running[t] = struct{}{}
	g.spendLocked(t, g.priceLocked(model).Input*float64(inputTokens))
	return t
}

// decideLocked answers from the cache when it may; ok=false means look up.
func (g *Gate) decideLocked(e *entry, now time.Time) (Decision, bool) {
	if !g.Reachable() {
		return g.outageRuleLocked(e, now), true
	}
	ttl := g.cfg.TTLAllowed
	if !e.authorized {
		ttl = g.cfg.TTLBlocked
	}
	if now.Sub(e.confirmedAt) >= ttl {
		return Decision{}, false
	}
	if !e.authorized {
		return Decision{Status: http.StatusPaymentRequired, Reason: reasonOr(e.reason)}, true
	}
	if g.lowStopLocked(e) {
		return Decision{Status: http.StatusPaymentRequired, Reason: ReasonNoCredits}, true
	}
	return Decision{}, true
}

// outageRuleLocked is the rule while the service cannot be asked.
func (g *Gate) outageRuleLocked(e *entry, now time.Time) Decision {
	if now.Sub(e.confirmedAt) > g.cfg.StaleCeiling {
		return Decision{Status: http.StatusServiceUnavailable, Reason: "billing_unavailable"}
	}
	if !e.authorized {
		return Decision{Status: http.StatusPaymentRequired, Reason: reasonOr(e.reason)}
	}
	if g.overShareLocked(e) {
		return Decision{Status: http.StatusPaymentRequired, Reason: "outage_cap"}
	}
	return Decision{}
}

func (g *Gate) lowStopLocked(e *entry) bool {
	return e.authorized && e.low && g.Reachable() && e.localSpend >= e.amount
}

func (g *Gate) overShareLocked(e *entry) bool {
	return e.localSpend >= e.amount/float64(max(1, e.subscribers))
}

// spendLocked counts cost against the user's amount and stops the user when
// a local rule is reached.
func (g *Gate) spendLocked(t *Ticket, cost float64) {
	if cost <= 0 {
		return
	}
	t.counted += cost
	e := t.e
	t.syncEpochLocked()
	t.inEpoch += cost
	e.localSpend += cost
	if !e.authorized {
		return
	}
	switch {
	case g.lowStopLocked(e):
		g.cutUserLocked(e, ReasonNoCredits)
	case !g.Reachable() && g.overShareLocked(e):
		g.cutUserLocked(e, "outage_cap")
	}
}

func (g *Gate) cutUserLocked(e *entry, reason string) {
	for t := range e.running {
		if t.cut == "" {
			g.m.cuts.WithLabelValues(reason).Inc()
			t.cut = reason
			if t.cancel != nil {
				g.cancels = append(g.cancels, t.cancel)
			}
		}
	}
}

// ReasonNoCredits is the block reason of a spent balance.
const ReasonNoCredits = "no_credits"

// cutsRunning reports whether a block for reason stops running requests too.
// Only a spent balance does: the tokens are being served unpaid. Any other
// reason (a suspended account, say) refuses new requests and lets running
// ones finish.
func cutsRunning(reason string) bool { return reason == ReasonNoCredits }

func reasonOr(r string) string {
	if r == "" {
		return "blocked"
	}
	return r
}

// priceLocked is the cost of model's tokens from the service's price table
// (the service owns pricing; the router has no price setting). A model the
// table does not price, and "*" absent, costs 0: the router then counts no
// local spend for it, so the low-balance stop and the outage cap do not fire
// for it, and only the service's block stops it.
func (g *Gate) priceLocked(model string) Price {
	if p, ok := g.prices[model]; ok {
		return p
	}
	if p, ok := g.prices["*"]; ok {
		return p
	}
	return Price{}
}

// applyLocked installs a snapshot unless an older version; a block cuts the
// user's running streams. create=false ignores users no longer held.
func (g *Gate) applyLocked(s Snapshot, now time.Time, create bool) *entry {
	if s.Prices != nil {
		g.prices = s.Prices
		g.m.priced.Set(float64(len(s.Prices)))
	}
	e := g.entries[string(s.UserID)]
	created := false
	if e == nil {
		if !create {
			return nil
		}
		e, created = &entry{}, true
		g.entries[string(s.UserID)] = e
	} else if s.Version < e.version {
		g.m.staleSnapshots.Inc()
		return e
	}
	// A newer version carries a new amount, which already accounts for what
	// this router has spent so far: local spend restarts there. The same
	// version again (a TTL re-lookup, a resync) only reconfirms the state;
	// the spend counted against its amount stands, or a low user could spend
	// the amount again on every re-lookup.
	if created || s.Version > e.version {
		e.amount, e.localSpend = s.Amount, 0
		e.epoch++
	}
	e.authorized, e.reason, e.subscribers, e.low, e.version = s.Authorized, s.Reason, s.Subscribers, s.Low, s.Version
	e.confirmedAt = now
	if !e.authorized && cutsRunning(e.reason) {
		g.cutUserLocked(e, e.reason)
	}
	return e
}

// ---------- lookup ----------

// errUnknownUser: the service answered 404 for a lookup. It is an answer,
// not an outage: the account does not exist there, so the user is refused
// (402 unknown_account) instead of failing closed with a retryable 503.
var errUnknownUser = errors.New("billing: unknown account")

// ReasonUnknownAccount is the refusal reason for an account the service
// does not know.
const ReasonUnknownAccount = "unknown_account"

func (g *Gate) lookup(ctx context.Context, user string) (Snapshot, error) {
	g.sfMu.Lock()
	if c, ok := g.sf[user]; ok {
		g.sfMu.Unlock()
		select {
		case <-c.done:
			return c.snap, c.err
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		}
	}
	c := &lookupCall{done: make(chan struct{})}
	g.sf[user] = c
	g.sfMu.Unlock()

	// detached from ctx: the requests sharing this lookup must not fail
	// because the first one went away
	c.snap, c.err = g.doLookup(user)
	g.sfMu.Lock()
	delete(g.sf, user)
	g.sfMu.Unlock()
	close(c.done)
	return c.snap, c.err
}

// doLookup asks the current replica, then the next one.
func (g *Gate) doLookup(user string) (Snapshot, error) {
	var err error
	for range min(2, len(g.cfg.URLs)) {
		cur := g.cur.Load()
		var s Snapshot
		if s, err = g.lookupAt(g.url(), user); err == nil || errors.Is(err, errUnknownUser) {
			return s, err
		}
		g.next(cur)
	}
	return Snapshot{}, err
}

func (g *Gate) lookupAt(base, user string) (Snapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), g.cfg.LookupTimeout)
	defer cancel()
	var s Snapshot
	err := g.call(ctx, http.MethodGet, base+"/users/"+pathEscape(user), nil, &s)
	if err == nil && s.UserID == "" {
		s.UserID = ID(user)
	}
	if err == nil && string(s.UserID) != user {
		err = fmt.Errorf("lookup answered user %q, asked %q", s.UserID, user)
	}
	return s, err
}
