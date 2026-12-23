// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared

import (
	"context"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
)

// WakeVerdict is what the site decided for a request that would wake a
// model from zero.
type WakeVerdict int

const (
	// WakeStarted: no wake of the pool is in progress and the request is
	// within the limits; it starts the wake and was counted.
	WakeStarted WakeVerdict = iota
	// WakeJoined: a wake of the pool is already in progress (started by any
	// router, for any owner); the request joins it and is not counted.
	WakeJoined
	// WakeRefused: no wake is in progress and starting one would go over a
	// limit; nothing was counted.
	WakeRefused
)

// HourCounts are the wakes counted in the current fixed hour and the one
// before it. The sliding-hour estimate is Current + Previous × (1 − the
// fraction of the current hour elapsed).
type HourCounts struct {
	Current, Previous int
}

// WakeCheck is the answer of StartWake. For a refusal it carries the counts
// the decision was made on and how far into the current hour (0 to 1) the
// store's clock was, so the caller can tell when a wake frees up.
type WakeCheck struct {
	Verdict WakeVerdict
	Owner   HourCounts
	Total   HourCounts
	Elapsed float64
}

// wakeCountTTL keeps an hour's counts while they can still weigh on the
// sliding estimate: the current hour and the next one.
const wakeCountTTL = 2 * time.Hour

// StartWake decides, for the whole site in one step, whether a request for a
// model at zero in pool starts a wake, joins one in progress, or is refused:
// a wake is in progress while the pool's mark exists (set for markTTL by the
// request that started it, removed by EndWake); a request that starts one is
// counted to its owner and to all owners, within perOwner and total wakes
// per sliding hour (0 = no limit). The hour comes from the store's clock, so
// routers with skewed clocks still share one window. It fails at once,
// without connecting, while the store does not answer: the caller then
// decides on its own.
func (s *Store) StartWake(ctx context.Context, pool, owner string, perOwner, total int, markTTL time.Duration) (WakeCheck, error) {
	c, err := s.connected()
	if err != nil {
		return WakeCheck{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	keys := []string{s.key("wake", "mark", pool), s.key("wake", "owner", owner), s.key("wake", "total")}
	args := []string{strconv.Itoa(perOwner), strconv.Itoa(total),
		strconv.FormatInt(max(markTTL.Milliseconds(), 1), 10), strconv.FormatInt(wakeCountTTL.Milliseconds(), 10)}
	v, err := startWake.Exec(ctx, c, keys, args).ToArray()
	if err != nil {
		return WakeCheck{}, err
	}
	if len(v) != 6 {
		return WakeCheck{}, errShortReply
	}
	var n [5]int64
	for i := range n {
		if n[i], err = v[i].AsInt64(); err != nil {
			return WakeCheck{}, err
		}
	}
	ms, err := v[5].AsInt64()
	if err != nil {
		return WakeCheck{}, err
	}
	return WakeCheck{
		Verdict: WakeVerdict(n[0]),
		Owner:   HourCounts{Current: int(n[1]), Previous: int(n[2])},
		Total:   HourCounts{Current: int(n[3]), Previous: int(n[4])},
		Elapsed: float64(ms) / float64(time.Hour.Milliseconds()),
	}, nil
}

// RenewWake keeps the pool's wake in progress for markTTL more, counting
// nothing: a router that joins a wake through its own held requests,
// without asking the site, still renews the site's mark, so another router
// (or a retry after a hold that expired) joins the wake instead of starting
// and paying for a new one.
func (s *Store) RenewWake(ctx context.Context, pool string, markTTL time.Duration) error {
	c, err := s.connected()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	return c.Do(ctx, c.B().Set().Key(s.key("wake", "mark", pool)).Value("1").PxMilliseconds(max(markTTL.Milliseconds(), 1)).Build()).Error()
}

// EndWake removes the pool's wake mark, so the next time the pool is at
// zero its wake is counted again. Best effort: a mark left behind expires
// on its own. It fails at once while the store does not answer.
func (s *Store) EndWake(ctx context.Context, pool string) error {
	c, err := s.connected()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	return c.Do(ctx, c.B().Del().Key(s.key("wake", "mark", pool)).Build()).Error()
}

// startWake is StartWake's decision. A request that joins a wake renews the
// mark for another markTTL: clients still arriving, or retrying after a
// hold that expired before a slow cold start ended, keep the wake in
// progress instead of starting (and paying for) a new one. The counts live
// in one hash per owner
// and one for all owners, one field per hour index; fields older than the
// previous hour are dropped when the hash is written. The owner key and the
// total key are written only for a wake that starts, so a refusal or a join
// leaves nothing behind.
// KEYS: pool's wake mark, owner's counts, all owners' counts.
// ARGV: per-owner limit, total limit (0 = none), mark TTL ms, counts TTL ms.
// Returns {verdict, owner cur, owner prev, total cur, total prev, ms into
// the hour}; verdict 0 started, 1 joined, 2 refused.
var startWake = valkey.NewLuaScript(`
if redis.call('PEXPIRE', KEYS[1], ARGV[3]) == 1 then return {1, 0, 0, 0, 0, 0} end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local hour = math.floor(now / 3600000)
local into = now - hour * 3600000
local frac = into / 3600000
local function counts(k)
  local cur = tonumber(redis.call('HGET', k, tostring(hour)) or '0')
  local prev = tonumber(redis.call('HGET', k, tostring(hour - 1)) or '0')
  return cur, prev
end
local oc, op = counts(KEYS[2])
local tc, tp = counts(KEYS[3])
local lo, lt = tonumber(ARGV[1]), tonumber(ARGV[2])
if (lo > 0 and oc + op * (1 - frac) + 1 > lo) or (lt > 0 and tc + tp * (1 - frac) + 1 > lt) then
  return {2, oc, op, tc, tp, into}
end
local function charge(k)
  redis.call('HINCRBY', k, tostring(hour), 1)
  for _, f in ipairs(redis.call('HKEYS', k)) do
    if tonumber(f) < hour - 1 then redis.call('HDEL', k, f) end
  end
  redis.call('PEXPIRE', k, ARGV[4])
end
charge(KEYS[2])
charge(KEYS[3])
redis.call('SET', KEYS[1], '1', 'PX', ARGV[3])
return {0, oc + 1, op, tc + 1, tp, into}`)
