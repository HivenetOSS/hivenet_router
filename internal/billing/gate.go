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
// when it ends, and a heartbeat for this router instance so the service can
// close the streams of a router that died. The service keeps the balance and
// charges it; the router only stops users:
//
//   - blocked: new requests are refused (402); when the service says so
//     (Snapshot.Cut) running requests are stopped too;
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
// replays it. Streams that died with the process are closed as interrupted
// (not billed).
//
// The package is off unless the router runs with billing mode central-gate.
package billing

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	logging "github.com/ipfs/go-log/v2"
)

var log = logging.Logger("billing")

// Config configures a Gate. Zero durations take the defaults below.
type Config struct {
	// URLs of the billing service replicas (active/standby, not shards),
	// tried in turn. https unless AllowInsecure.
	URLs []string
	// RouterID names this router to the service (subscriptions, records).
	RouterID string
	// Site is stamped on usage records.
	Site string

	// TokenFile holds the bearer token sent on every call ("" = none). It
	// is read again when it changes, so a rotated token is picked up.
	TokenFile string
	// CAFile, when set, is the CA bundle the service's certificate must
	// chain to (instead of the system roots).
	CAFile string
	// AllowInsecure accepts http:// URLs. For tests and local rigs only.
	AllowInsecure bool

	TTLAllowed    time.Duration // re-ask about an allowed user after this (45 s)
	TTLBlocked    time.Duration // re-ask about a blocked user after this (10 s)
	StaleCeiling  time.Duration // service unreachable: serve a cached user at most this long (2 h)
	IdleEvict     time.Duration // forget a user unused this long (10 min)
	PushIdle      time.Duration // push stream silent this long: reconnect (15 s)
	DrainInterval time.Duration // usage drain period (1 s)
	LookupTimeout time.Duration // per lookup attempt (2 s)
	PostTimeout   time.Duration // usage and subscription calls (5 s)
	CloseGrace    time.Duration // Close: wait this long for running requests to finish (3 s)

	// UnpricedTokenCost is what one token costs when the service sent no
	// price for the model: a deliberately high stand-in, so that without a
	// price table the outage cap and the low-balance stop still bound a
	// user instead of turning off. 0 takes the default (1, i.e. Amount
	// read as a token count).
	UnpricedTokenCost float64

	// SpoolDir, when set, keeps the outage buffer on disk there (one file
	// per RouterID, locked).
	SpoolDir string
	// SpoolMaxRecords bounds the outage buffer (and spool); the oldest
	// running counts are dropped first, finals last (100k).
	SpoolMaxRecords int

	// HTTPClient for calls; nil builds one from TokenFile/CAFile.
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
	set(&c.CloseGrace, 3*time.Second)
	if c.UnpricedTokenCost <= 0 {
		c.UnpricedTokenCost = 1
	}
	if c.SpoolMaxRecords <= 0 {
		c.SpoolMaxRecords = 100_000
	}
}

// ValidateURLs checks billing service URLs: absolute, with a host, and https
// unless insecure is set. Config loading and New both call it.
func ValidateURLs(urls []string, insecure bool) ([]string, error) {
	if len(urls) == 0 {
		return nil, errors.New("billing: no service URL")
	}
	out := make([]string, 0, len(urls))
	for _, raw := range urls {
		s := strings.TrimRight(strings.TrimSpace(raw), "/")
		u, err := url.Parse(s)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
			return nil, fmt.Errorf("billing: service URL %q: want https://host[:port][/path]", raw)
		}
		if u.Scheme == "http" && !insecure {
			return nil, fmt.Errorf("billing: service URL %q is not https (set the insecure opt-out only for tests)", raw)
		}
		if u.User != nil {
			return nil, fmt.Errorf("billing: service URL %q: no credentials in the URL (use the token file)", raw)
		}
		if u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("billing: service URL %q: no query or fragment", raw)
		}
		out = append(out, s)
	}
	return out, nil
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
	cut         bool
	amount      float64
	subscribers int
	low         bool
	version     int64
	confirmedAt time.Time
	lastUsed    time.Time
	refreshing  bool    // a background refresh is in flight
	jitter      uint8   // spreads this user's refresh point
	localSpend  float64 // spend on this router since amount arrived
	epoch       uint64  // bumped when a newer amount arrives (localSpend restarts)
	running     map[*Ticket]struct{}
}

// Gate is the router side of the billing service. Safe for concurrent use.
type Gate struct {
	cfg      Config
	client   *http.Client
	sse      *http.Client
	token    *tokenSource
	instance string // this process; a restart is a new instance
	now      func() time.Time
	m        *gateMetrics

	mu      sync.Mutex
	entries map[string]*entry
	running map[*Ticket]struct{} // every running ticket, for the drain
	prices  map[string]Price
	finals  []UsageRecord          // finished, not drained yet
	cancels []func()               // cut functions to run once g.mu is released (see unlock)
	buf     map[string]UsageRecord // compacted outage buffer: request id (running) or "f:"+id (final)
	spool   *spool

	closed        bool  // Close started: no new background work
	pricesVersion int64 // version of g.prices (Snapshot.PricesVersion)

	refreshSem chan struct{} // bounds concurrent background refreshes

	droppedFinals int       // finals the buffer cap dropped since the last log line
	lastDropLog   time.Time // when that was last logged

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
	urls, err := ValidateURLs(cfg.URLs, cfg.AllowInsecure)
	if err != nil {
		return nil, err
	}
	cfg.URLs = urls
	if cfg.RouterID == "" {
		return nil, errors.New("billing: router id required")
	}
	cfg.defaults()
	g := &Gate{
		cfg:        cfg,
		client:     cfg.HTTPClient,
		instance:   newInstanceID(),
		now:        time.Now,
		m:          newGateMetrics(),
		entries:    map[string]*entry{},
		running:    map[*Ticket]struct{}{},
		buf:        map[string]UsageRecord{},
		sf:         map[string]*lookupCall{},
		refreshSem: make(chan struct{}, 8),
		stop:       make(chan struct{}),
	}
	if cfg.TokenFile != "" {
		if g.token, err = newTokenSource(cfg.TokenFile); err != nil {
			return nil, err
		}
	}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   5 * time.Second,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: cfg.PushIdle, // a push connect that never answers is a failure
		ForceAttemptHTTP2:     true,
	}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("billing: CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("billing: CA file %s: no certificate", cfg.CAFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	if g.client == nil {
		g.client = &http.Client{Transport: tr}
	}
	// The push stream lives as long as it is fed: no overall timeout, only
	// the header timeout above and the watchdog on silence.
	g.sse = &http.Client{Transport: g.client.Transport}
	g.drainUp.Store(true)
	if cfg.SpoolDir != "" {
		sp, recs, err := openSpool(cfg.SpoolDir, cfg.RouterID)
		if err != nil {
			return nil, err
		}
		g.spool = sp
		g.replayLocked(recs)
	}
	return g, nil
}

func newInstanceID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Instance is this process's instance id, sent on every usage record.
func (g *Gate) Instance() string { return g.instance }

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

// Close waits up to CloseGrace for running requests to finish with their
// own counts, then stops the background work, closes what still runs as
// interrupted (not billed) and drains once; what is not acked stays in the
// spool.
func (g *Gate) Close() {
	g.closing.Do(func() {
		deadline := time.Now().Add(g.cfg.CloseGrace)
		for time.Now().Before(deadline) {
			g.mu.Lock()
			n := len(g.running)
			g.mu.Unlock()
			if n == 0 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		g.mu.Lock()
		g.closed = true // under g.mu: no refresh starts after this (see refreshDueLocked)
		g.mu.Unlock()
		close(g.stop)
		g.stopped.Wait()
		g.mu.Lock()
		for t := range g.running {
			outcome, reason := OutcomeInterrupted, ReasonShutdown
			if t.cut != "" {
				// billing already cut it: its tokens were served, so billed
				outcome, reason = OutcomeAborted, t.cut
			}
			g.finishLocked(t, t.input, t.output, false, outcome, reason)
		}
		g.unlock()
		// Put what has not been shipped on disk before touching the network.
		// While the drain is healthy the finals live only in memory (the
		// spool loop skips then, and has stopped), and the POST below can
		// take up to PostTimeout; a caller that bounds Close and gives up
		// must not lose billed usage. A successful drainOnce clears the
		// spool again, and the service stores a final once per request_id,
		// so a re-send after a crash is safe.
		g.mu.Lock()
		for _, rec := range g.collectLocked() {
			g.bufferLocked(rec, true)
		}
		g.capBufferLocked()
		g.bufGaugeLocked()
		g.mu.Unlock()
		g.spoolSync()
		g.drainOnce()
		g.spoolSync()
		if g.spool != nil {
			g.spool.close()
		}
	})
}

// CloseBudget is how long a caller that bounds Close should allow it: the
// grace for running requests, one usage POST that is already in flight when
// Close starts, and a margin. By then the unshipped records are in the spool
// (see Close), so abandoning Close afterwards — it may still be waiting on
// the last drain POST — loses nothing the spool does not hold. It is not an
// unbounded wait on purpose: the spool lives on a volume that may be the
// faulted one.
func (g *Gate) CloseBudget() time.Duration {
	return g.cfg.CloseGrace + g.cfg.PostTimeout + 2*time.Second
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
// inputTokens is the prompt estimate, counted as spend at once (AddInput adds
// to it later).
func (g *Gate) Admit(ctx context.Context, user, key, model, kind, requestID string, inputTokens int) (*Ticket, Decision) {
	now := g.now()
	g.mu.Lock()
	if e := g.entries[user]; e != nil {
		e.lastUsed = now
		if d, ok := g.decideLocked(e, now); ok {
			t := g.admitLocked(d, e, user, key, model, kind, requestID, inputTokens, now)
			refresh := g.refreshDueLocked(e, now)
			g.unlock()
			if refresh {
				g.loop(func() { g.refresh(user) })
			}
			return t, d
		}
	}
	g.unlock()

	snap, err := g.lookup(ctx, user)
	if err != nil && ctx.Err() != nil && !errors.Is(err, errUnknownUser) {
		// the caller went away while waiting: not a service failure
		return nil, Decision{Status: http.StatusServiceUnavailable, Reason: "canceled"}
	}
	now = g.now()
	g.mu.Lock()
	defer g.unlock()
	if err == nil {
		g.m.lookups.WithLabelValues("ok").Inc()
		e := g.applyLookupLocked(snap, now)
		e.lastUsed = now
		d := Decision{}
		if !e.authorized {
			d = Decision{Status: http.StatusPaymentRequired, Reason: reasonOr(e.reason)}
		}
		return g.admitLocked(d, e, user, key, model, kind, requestID, inputTokens, now), d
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
		g.m.denials.WithLabelValues(reasonUnavailable).Inc()
		return nil, Decision{Status: http.StatusServiceUnavailable, Reason: reasonUnavailable}
	}
	d := g.outageRuleLocked(e, now)
	return g.admitLocked(d, e, user, key, model, kind, requestID, inputTokens, now), d
}

// reasonUnavailable is the fail-closed refusal: the single label to alert on.
const reasonUnavailable = "billing_unavailable"

func (g *Gate) admitLocked(d Decision, e *entry, user, key, model, kind, requestID string, inputTokens int, now time.Time) *Ticket {
	if !d.Admitted() {
		if d.Status == http.StatusPaymentRequired || d.Status == http.StatusServiceUnavailable {
			g.m.denials.WithLabelValues(d.Reason).Inc()
		}
		return nil
	}
	t := &Ticket{g: g, e: e, id: requestID, user: user, key: key, model: model, kind: kind,
		started: now, input: inputTokens, epoch: e.epoch}
	if e.running == nil {
		e.running = map[*Ticket]struct{}{}
	}
	e.running[t] = struct{}{}
	g.running[t] = struct{}{}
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

// refreshDueLocked reports whether an allowed, active user's state should be
// re-read in the background now, before its TTL runs out, so a hot user's
// request never waits on the lookup at expiry. Marks it refreshing.
func (g *Gate) refreshDueLocked(e *entry, now time.Time) bool {
	if !e.authorized || e.refreshing || !g.Reachable() {
		return false
	}
	if g.closed {
		return false // closing: Close is waiting on g.stopped, nothing new may join it
	}
	// Jittered per user (1/2 to 3/4 of the TTL) so a resync, which stamps
	// every user alike, does not make them all refresh at once.
	due := g.cfg.TTLAllowed/2 + time.Duration(e.jitter)*g.cfg.TTLAllowed/4/256
	if now.Sub(e.confirmedAt) < due {
		return false
	}
	select {
	case g.refreshSem <- struct{}{}:
	default:
		return false // enough refreshes in flight; the next request retries
	}
	e.refreshing = true
	return true
}

// refresh re-reads user's state in the background.
func (g *Gate) refresh(user string) {
	defer func() { <-g.refreshSem }()
	snap, err := g.lookup(context.Background(), user)
	now := g.now()
	g.mu.Lock()
	defer g.unlock()
	if e := g.entries[user]; e != nil {
		e.refreshing = false
	}
	if err == nil {
		g.m.lookups.WithLabelValues("refresh").Inc()
		g.applyLookupLocked(snap, now)
	}
}

// outageRuleLocked is the rule while the service cannot be asked.
func (g *Gate) outageRuleLocked(e *entry, now time.Time) Decision {
	if now.Sub(e.confirmedAt) > g.cfg.StaleCeiling {
		return Decision{Status: http.StatusServiceUnavailable, Reason: reasonUnavailable}
	}
	if !e.authorized {
		return Decision{Status: http.StatusPaymentRequired, Reason: reasonOr(e.reason)}
	}
	if g.overShareLocked(e) {
		return Decision{Status: http.StatusPaymentRequired, Reason: ReasonOutageCap}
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
		g.cutUserLocked(e, ReasonOutageCap)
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

func reasonOr(r string) string {
	if r == "" {
		return "blocked"
	}
	return r
}

// priceLocked is the cost of model's tokens from the service's price table
// (the service owns pricing; the router has no price setting). A model the
// table does not price, with no "*" entry, costs UnpricedTokenCost per
// token: a high stand-in so the outage cap and the low stop keep bounding
// the user rather than turning off.
func (g *Gate) priceLocked(model string) Price {
	if p, ok := g.prices[model]; ok {
		return p
	}
	if p, ok := g.prices["*"]; ok {
		return p
	}
	g.m.unpriced.Inc()
	c := g.cfg.UnpricedTokenCost
	return Price{Input: c, Output: c}
}

// applyLookupLocked installs a lookup answer. A lookup is authoritative: the
// service just answered for this user, so an older version than the cached
// one means the service's versions went backwards (a restart that did not
// keep them). The answer is taken anyway, so the user is not looked up on
// every request against a state that never refreshes.
func (g *Gate) applyLookupLocked(s Snapshot, now time.Time) *entry {
	if e := g.entries[string(s.UserID)]; e != nil && s.Version < e.version {
		g.m.staleSnapshots.Inc()
		log.Warnf("billing: lookup for %s answered version %d < cached %d: the service's versions went backwards; taking the answer",
			s.UserID, s.Version, e.version)
		e.version = s.Version - 1 // so the answer is newer and restarts the amount
	}
	return g.applyLocked(s, now, true)
}

// applyLocked installs a snapshot unless an older version; a blocking one
// with Cut stops the user's running requests. create=false ignores users no
// longer held.
func (g *Gate) applyLocked(s Snapshot, now time.Time, create bool) *entry {
	e := g.entries[string(s.UserID)]
	created := false
	if e == nil {
		if !create {
			return nil
		}
		e, created = &entry{jitter: newJitter()}, true
		g.entries[string(s.UserID)] = e
		g.m.cached.Set(float64(len(g.entries)))
	} else if s.Version < e.version {
		g.m.staleSnapshots.Inc()
		return e
	}
	// The price table is global but versions are per user: it has its own
	// version, and an older table (or an empty one) never replaces the
	// current one. A stale state already returned above.
	if len(s.Prices) > 0 {
		if s.PricesVersion >= g.pricesVersion {
			g.prices, g.pricesVersion = s.Prices, s.PricesVersion
			g.m.priced.Set(float64(len(s.Prices)))
		}
	} else {
		g.m.noPrices.Inc()
	}
	// A newer version carries a new amount, which already accounts for what
	// this router has spent and shipped so far: local spend restarts there.
	// Not while the drain is down: the new amount cannot include what this
	// router has not shipped, so restarting would grant a fresh outage share.
	// The same version again (a TTL re-lookup, a resync) only reconfirms the
	// state; the spend counted against its amount stands.
	if created || s.Version > e.version {
		e.amount = s.Amount
		if created || g.drainUp.Load() {
			e.localSpend = 0
			e.epoch++
		}
	}
	e.authorized, e.reason, e.cut, e.subscribers, e.low, e.version = s.Authorized, s.Reason, s.Cut, s.Subscribers, s.Low, s.Version
	e.confirmedAt = now
	if !e.authorized && e.cut {
		reason := e.reason
		if reason == "" || reason == ReasonOutageCap {
			reason = ReasonServiceCut
		}
		g.cutUserLocked(e, reason)
	}
	return e
}

// ---------- lookup ----------

// errUnknownUser: the service answered 404 for a lookup. It is an answer,
// not an outage: the account does not exist there, so the user is refused
// (402 unknown_account) instead of failing closed with a retryable 503.
var errUnknownUser = errors.New("billing: unknown account")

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

// newJitter is a random byte that spreads a user's background refresh point.
func newJitter() uint8 {
	var b [1]byte
	_, _ = rand.Read(b[:])
	return b[0]
}
