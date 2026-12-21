// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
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
	return nil
}

// syncReadiness returns what a router with --ready-when-synced still waits
// for before it reports ready, "" once nothing: the API keys, the sibling
// map when cross-site redirect is on, and, for at most ReadyAgentWait from
// now, the agents the site's other routers serve. Each condition stays met
// once met. Each change is logged once, at the probe that sees it.
func (r *Router) syncReadiness() func() string {
	deadline := time.Now().Add(r.cfg.ReadyAgentWait)
	var agentsHere atomic.Bool
	var last atomic.Pointer[string]
	return func() string {
		reason, missing, known := "", 0, true
		switch {
		case !r.keyRegistry.Complete():
			reason = "waiting for the API keys"
		case r.redirect != nil && !r.redirect.Map.Received():
			reason = "waiting for the sibling map"
		case r.shared != nil && !agentsHere.Load():
			if missing, known = r.missingAgents(); (missing > 0 || !known) && time.Now().Before(deadline) {
				reason = "waiting for the agents"
			} else {
				agentsHere.Store(true)
			}
		}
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
