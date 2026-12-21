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
//     owner whose replace was refused counts too (invalid content, or a key
//     registered to another owner; not a stale version): the router cannot
//     hold its keys whatever it waits for, and one owner must not keep the
//     router from serving the others;
//   - or the key store restored, with nothing lost, a registry that was
//     complete when it was written.
//
// It never goes back to incomplete while the router runs: a new owner
// upstream must not take every router out of service until its first replace.
//
// The state is stored (OwnerState.Complete): a router restarted halfway
// through its first sync, or one that lost keys at a restore, serves what it
// restored but is not complete until every owner is replaced again.

// completeness is the bookkeeping of the complete state. Guarded by
// DynamicKeyProvider.mu, except the flag itself (keyStoreState.complete).
type completeness struct {
	// refused holds the owners whose last replace since startup was refused.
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
// registry does not wait for that owner to become complete. It lasts until a
// replace for owner is applied, or a live-owner list leaves owner out.
func (r *DynamicKeyProvider) ReplaceRefused(owner string) {
	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	if !r.perOwner {
		r.mu.Unlock()
		return
	}
	r.comp.refused[owner] = struct{}{}
	became := r.ownerSettledLocked(owner)
	version := r.version
	r.mu.Unlock()
	if became {
		r.persistCompleteLocked(version)
	}
}

// persistCompleteLocked stores that the registry became complete through a
// push that was refused. A failed write marks the store dirty and is retried
// in the background; the push is answered with its own error anyway. Caller
// holds persistMu.
func (r *DynamicKeyProvider) persistCompleteLocked(version string) {
	_ = r.persistLocked(false, nil, func(s KeyStore, now time.Time) error {
		return s.Touch(version, now, time.Time{})
	})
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
	for o := range r.comp.refused {
		if _, ok := live[o]; !ok {
			delete(r.comp.refused, o)
		}
	}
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

// OwnerReport is the state of a per-owner registry at one moment.
type OwnerReport struct {
	Owners   []OwnerStatus // every owner with a version or a key, sorted
	Pending  []string      // owners of the live-owner list still waited for, sorted
	Refused  []string      // owners whose last replace was refused, sorted
	Complete bool
}

// OwnerReport returns the state of every owner, read under one lock. Its
// lists are empty without per-owner versions.
func (r *DynamicKeyProvider) OwnerReport() OwnerReport {
	r.mu.RLock()
	rep := OwnerReport{
		Owners:   make([]OwnerStatus, 0, len(r.ownerVersions)),
		Pending:  names(r.comp.pending),
		Refused:  names(r.comp.refused),
		Complete: r.ks.complete.Load(),
	}
	// Every write of a per-owner registry records its owner's version, so
	// ownerVersions names every owner that has keys.
	for o, v := range r.ownerVersions {
		rep.Owners = append(rep.Owners, OwnerStatus{Owner: o, Version: v, Count: len(r.byOwner[o]), Confirmed: r.ownerConfirmed[o]})
	}
	r.mu.RUnlock()
	sort.Slice(rep.Owners, func(i, j int) bool { return rep.Owners[i].Owner < rep.Owners[j].Owner })
	sort.Strings(rep.Pending)
	sort.Strings(rep.Refused)
	return rep
}

func names(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for o := range set {
		out = append(out, o)
	}
	return out
}
