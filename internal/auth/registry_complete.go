// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"sort"
	"time"
)

// A registry is COMPLETE once it holds every key the upstream key-sync
// service manages, as far as the router can know:
//   - one registry version: a full replace has been applied;
//   - per-owner versions: the live-owner list (ReconcileOwners) has been
//     received and every owner on it has been replaced since startup. An
//     owner whose replace was refused as invalid counts too: the router
//     cannot hold its keys whatever it waits for, and one bad key must not
//     keep the router from serving the other owners;
//   - or the key store restored, with nothing lost, a registry that was
//     complete when it was written.
//
// It never goes back to incomplete while the router runs: a new owner
// upstream must not take every router out of service until its first replace.
//
// The state is stored (OwnerState.Incomplete): a router restarted halfway
// through its first sync, or one that lost keys at a restore, serves what it
// restored but is not complete until every owner is replaced again.

// completeness is the bookkeeping of the complete state. Guarded by
// DynamicKeyProvider.mu, except the flag itself (keyStoreState.complete).
type completeness struct {
	// refused holds the owners whose last replace since startup was refused
	// as invalid.
	refused map[string]struct{}
	// listed says the live-owner list has been received since startup;
	// pending holds the owners on it still to be replaced.
	listed  bool
	pending map[string]struct{}
}

// Complete reports whether the registry holds every key the upstream key-sync
// service manages (see completeness). Lock-free: the readiness probe reads it.
func (r *DynamicKeyProvider) Complete() bool { return r.ks.complete.Load() }

// ReplaceRefused records that a replace for owner was refused because of what
// it contains (not for a stale version, or a write that failed), so the
// registry does not wait for that owner to become complete.
func (r *DynamicKeyProvider) ReplaceRefused(owner string) {
	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	if !r.perOwner || r.ks.complete.Load() || r.ownerConfirmed[owner] {
		r.mu.Unlock()
		return
	}
	r.comp.refused[owner] = struct{}{}
	became := r.ownerSettledLocked(owner)
	version := r.version
	r.mu.Unlock()
	if became {
		// A failed write marks the store dirty and is retried in the
		// background; the push was refused anyway.
		_ = r.persistLocked(false, nil, func(s KeyStore, now time.Time) error {
			return s.Touch(version, now, time.Time{})
		})
	}
}

// ownerSettledLocked takes owner off the pending list and reports whether
// that made the registry complete. Caller holds r.mu for writing.
func (r *DynamicKeyProvider) ownerSettledLocked(owner string) bool {
	delete(r.comp.pending, owner)
	return r.checkCompleteLocked()
}

// ownerListLocked records the live-owner list and reports whether that made
// the registry complete. Caller holds r.mu for writing.
func (r *DynamicKeyProvider) ownerListLocked(live map[string]struct{}) bool {
	if r.ks.complete.Load() {
		return false
	}
	r.comp.listed = true
	r.comp.pending = make(map[string]struct{})
	for o := range live {
		_, refused := r.comp.refused[o]
		if !r.ownerConfirmed[o] && !refused {
			r.comp.pending[o] = struct{}{}
		}
	}
	return r.checkCompleteLocked()
}

func (r *DynamicKeyProvider) checkCompleteLocked() bool {
	if r.ks.complete.Load() || !r.comp.listed || len(r.comp.pending) > 0 {
		return false
	}
	r.ks.complete.Store(true)
	return true
}

// OwnerStatus is one owner of a per-owner registry (OwnerStatuses).
type OwnerStatus struct {
	Owner   string `json:"owner"`
	Version string `json:"version"` // last version applied
	Count   int    `json:"count"`   // keys
	// Confirmed: a replace for this owner has been applied since startup.
	Confirmed bool `json:"confirmed"`
}

// OwnerStatuses returns every owner with a version or a key, sorted, and the
// owners of the live-owner list the registry still waits for, sorted. Both
// are read under one lock, so they describe the same moment. Empty without
// per-owner versions.
func (r *DynamicKeyProvider) OwnerStatuses() (owners []OwnerStatus, pending []string) {
	r.mu.RLock()
	owners = make([]OwnerStatus, 0, len(r.ownerVersions))
	// Every write of a per-owner registry records its owner's version, so
	// ownerVersions names every owner that has keys.
	for o, v := range r.ownerVersions {
		owners = append(owners, OwnerStatus{Owner: o, Version: v, Count: len(r.byOwner[o]), Confirmed: r.ownerConfirmed[o]})
	}
	pending = make([]string, 0, len(r.comp.pending))
	for o := range r.comp.pending {
		pending = append(pending, o)
	}
	r.mu.RUnlock()
	sort.Slice(owners, func(i, j int) bool { return owners[i].Owner < owners[j].Owner })
	sort.Strings(pending)
	return owners, pending
}
