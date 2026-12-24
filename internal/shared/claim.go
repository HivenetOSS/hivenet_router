// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared

import (
	"context"
	"time"

	"github.com/valkey-io/valkey-go"
)

// claim sets the key to the holder for a time unless another holder has it,
// and returns who has it now. One step in the store, so two routers that
// claim the same name for two holders at the same moment get the same answer.
// KEYS: the claim. ARGV: holder, time to live (ms).
var claim = valkey.NewLuaScript(`
local cur = redis.call('GET', KEYS[1])
if not cur or cur == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return ARGV[1]
end
return cur`)

// Claim records for ttl that holder has name (of the given kind), unless
// another holder's claim is still alive, and returns the holder of the live
// claim: holder itself when the claim was taken or renewed, the other holder
// otherwise. A claim that is not renewed ends by itself after ttl. It fails
// at once, without connecting, while the store does not answer: the caller
// then decides with what it knows alone.
//
// The routers use it so that a name that must have one holder in the whole
// site (a replica ID, served by one agent) has one, whichever router is asked:
// each router sees only the agents connected to itself.
func (s *Store) Claim(ctx context.Context, kind, name, holder string, ttl time.Duration) (string, error) {
	c, err := s.connected()
	if err != nil {
		return "", err
	}
	if ttl < time.Millisecond {
		ttl = time.Millisecond
	}
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	return claim.Exec(ctx, c, []string{s.key("claim", kind, name)}, []string{holder, formatMs(ttl)}).ToString()
}
