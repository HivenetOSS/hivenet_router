// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
)

// validateReadiness refuses --ready-when-synced without a dynamic key
// registry: there would be no push to wait for.
func validateReadiness(cfg *config.Config, keys *auth.DynamicKeyProvider) error {
	if cfg.ReadyWhenSynced && keys == nil {
		return fmt.Errorf("--ready-when-synced (HIVENET_ROUTER_READY_WHEN_SYNCED) needs API auth mode dynamic: without it no key is pushed to this router")
	}
	if cfg.ReadyMaxSnapshotAge > 0 && cfg.ReadyMaxSnapshotAge < 2*keyStoreStampEvery {
		return fmt.Errorf("--ready-max-snapshot-age (HIVENET_ROUTER_READY_MAX_SNAPSHOT_AGE) is %s: it must be 0 (no limit) or at least %s, since a running router stamps its key store every %s",
			cfg.ReadyMaxSnapshotAge, 2*keyStoreStampEvery, keyStoreStampEvery)
	}
	if cfg.ReadyKeysMaxWait < 0 || cfg.ReadyAgentWait < 0 || cfg.ReadyMaxSnapshotAge < 0 {
		return fmt.Errorf("--ready-keys-max-wait, --ready-agent-wait and --ready-max-snapshot-age must not be negative")
	}
	return nil
}

// keyStoreStampEvery is how often a running router writes the time into its
// key store (see config.ReadyMaxSnapshotAge).
const keyStoreStampEvery = time.Minute

// stampKeyStore writes the time into the key store every keyStoreStampEvery
// until ctx ends, so that a restore can tell how long the router was stopped.
func (r *Router) stampKeyStore(ctx context.Context) {
	t := time.NewTicker(keyStoreStampEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// A failed write is reported by the key store's own error path.
			_ = r.keyRegistry.StampKeyStore()
		}
	}
}

// readinessLabel is the hivenet_ready_waiting label of each reason
// syncReadiness returns.
var readinessLabel = map[string]string{
	"waiting for the API keys":    "api_keys",
	"waiting for the sibling map": "sibling_map",
	"waiting for the agents":      "agents",
}

// readinessLogEvery is how often a router that is not ready says again what
// it waits for.
const readinessLogEvery = 2 * time.Minute

// syncReadiness returns what a router with --ready-when-synced still waits
// for before it reports ready, "" once nothing: the API keys, the sibling
// map when cross-site redirect is on, and, for at most ReadyAgentWait from
// now, the agents the site's other routers serve. Each condition stays met
// once met. Each change is logged once, at the probe that sees it.
func (r *Router) syncReadiness() func() string {
	none := ""
	r.readyWaiting.Store(&none)
	deadline := time.Now().Add(r.cfg.ReadyAgentWait)
	var agentsHere atomic.Bool
	var last atomic.Pointer[string]
	var lastKeysLog atomic.Int64
	return func() string {
		reason, missing, known := "", 0, true
		// One owner whose replace keeps being refused for a reason key-sync
		// has to fix (a stale version, a key held by another owner) is
		// waited for at most ReadyKeysMaxWait: it must not keep this router
		// out of service for every owner.
		if !r.keyRegistry.Complete() {
			for _, o := range r.keyRegistry.ReleaseOverdue(r.cfg.ReadyKeysMaxWait) {
				log.Warnf("Readiness: no longer waiting for the API keys of owner %q: its replace has been refused (stale version, or a key registered to another owner) for %v. This router serves without them until the key-sync service pushes a replace it can apply", o, r.cfg.ReadyKeysMaxWait)
			}
		}
		switch {
		case !r.keyRegistry.Complete():
			reason = "waiting for the API keys"
			// Said again every few minutes, with what is waited for: a
			// router that stays out must not go silent after one line.
			if now := time.Now().UnixNano(); now-lastKeysLog.Load() > int64(readinessLogEvery) {
				if lastKeysLog.Swap(now) != 0 {
					rep := r.keyRegistry.OwnerReport()
					log.Infof("Not ready: still waiting for the API keys (live-owner list received: %v, owners waited for: %d, refused: %d, released: %d)",
						rep.ListReceived, len(rep.Pending), len(rep.Refused), len(rep.Released))
				}
			}
		case r.redirect != nil && !r.redirect.Map.Received():
			reason = "waiting for the sibling map"
		case r.shared != nil && !agentsHere.Load():
			if missing, known = r.missingAgents(); (missing > 0 || !known) && time.Now().Before(deadline) {
				reason = "waiting for the agents"
			} else {
				agentsHere.Store(true)
			}
		}
		r.readyWaiting.Store(&reason)
		r.readyAgentsMissing.Store(int64(missing))
		if prev := last.Swap(&reason); prev == nil || *prev != reason {
			switch {
			case reason != "":
				log.Infof("Not ready: %s", reason)
			case !known:
				log.Warnf("Ready, but the shared store did not say within %v which agents the other routers of the site serve: some may not be connected to this one yet", r.cfg.ReadyAgentWait)
			case missing > 0:
				log.Warnf("Ready, but %d agent(s) that other routers of the site serve did not connect to this one within %v", missing, r.cfg.ReadyAgentWait)
			default:
				log.Info("Ready: everything this router waits for has arrived")
			}
		}
		return reason
	}
}

// missingAgents counts the agents that other routers of the site serve and
// this one does not. known is false while the shared store cannot
// tell (see shared.Store.PeerAgents).
func (r *Router) missingAgents() (n int, known bool) {
	peers, known := r.shared.PeerAgents()
	here := map[string]bool{}
	for _, id := range r.servedAgents() {
		here[id] = true
	}
	for _, id := range peers {
		if !here[id] {
			n++
		}
	}
	return n, known
}
