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
//     received and no owner on it is still waited for;
//   - or the key store restored, with nothing lost, a registry that was
//     complete when it was written, recently enough (see KeyStoreLoadOptions).
//
// An owner of the list is waited for unless one of these holds:
//   - it has been replaced since startup;
//   - the key store restored it whole from a registry that was complete and
//     recent: a restart that lost one owner's keys waits for that owner, not
//     for a new replace of every owner;
//   - its replace was refused for what it contains (invalid content): the
//     router cannot hold its keys whatever it waits for;
//   - its replace was refused for a reason another push may cure (a stale
//     version, a key registered to another owner) and CurableWait has passed
//     since the first such refusal: it is released, so that one owner the
//     key-sync service cannot fix quickly does not keep the router out of
//     service for every owner. Without CurableWait it is waited for with no
//     limit.
//
// One owner must not keep the router from serving the others; but a registry
// in which no owner of the list could be loaded (every one refused or
// released) is not complete: that is a fault of the sync, not of one owner.
//
// It never goes back to incomplete while the router runs: a new owner
// upstream must not take every router out of service until its first replace.
//
// The state is stored (OwnerState.Complete): a router restarted halfway
// through its first sync, or one that lost keys at a restore, serves what it
// restored but is not complete until the owners concerned are replaced
// again. A registry that is complete only because an owner was released is
// stored as incomplete: after a restart that owner is waited for again.

// completeness is the bookkeeping of the complete state. Guarded by
// DynamicKeyProvider.mu, except the flag itself (keyStoreState.complete).
type completeness struct {
	// refused holds the owners whose last replace since startup was refused
	// for its content.
	refused map[string]struct{}
	// listed says the live-owner list has been received since startup; live
	// is that list, and pending the owners on it still waited for.
	listed  bool
	live    map[string]struct{}
	pending map[string]struct{}
	// intact holds the owners the key store restored whole from a registry
	// that was complete and recent: they are not waited for.
	intact map[string]struct{}
	// curable holds, for an owner whose replace was refused for a reason
	// another push may cure, when that first happened since startup;
	// released the owners no longer waited for because of it.
	curable  map[string]time.Time
	released map[string]struct{}
}

func newCompleteness() completeness {
	return completeness{
		refused: map[string]struct{}{}, pending: map[string]struct{}{}, intact: map[string]struct{}{},
		curable: map[string]time.Time{}, released: map[string]struct{}{},
	}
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
	delete(r.comp.curable, owner)
	r.dropReleasedLocked(owner)
	delete(r.comp.pending, owner)
	became := r.checkCompleteLocked()
	version := r.version
	r.mu.Unlock()
	if became {
		r.persistCompleteLocked(version)
	}
}

// ReplaceDeferred records that a replace for owner was refused for a reason
// another push may cure (a stale version, a key still registered to another
// owner). The owner stays waited for; ReleaseOverdue releases it once that
// has lasted too long.
func (r *DynamicKeyProvider) ReplaceDeferred(owner string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.perOwner || r.ownerConfirmed[owner] {
		return
	}
	if _, ok := r.comp.curable[owner]; !ok {
		r.comp.curable[owner] = r.now()
	}
}

// ReleaseOverdue stops waiting for the owners whose replace has been refused
// for a curable reason for at least wait (see completeness), and returns
// them, sorted. With wait <= 0 it releases nobody. The registry may become
// complete by it; that is not stored (see completeness). The readiness probe
// calls it.
func (r *DynamicKeyProvider) ReleaseOverdue(wait time.Duration) []string {
	if wait <= 0 || r.ks.complete.Load() {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.comp.listed {
		return nil
	}
	now := r.now()
	var out []string
	for o := range r.comp.pending {
		if since, ok := r.comp.curable[o]; ok && now.Sub(since) >= wait {
			out = append(out, o)
		}
	}
	for _, o := range out {
		delete(r.comp.pending, o)
		r.comp.released[o] = struct{}{}
	}
	r.ks.released.Store(int32(len(r.comp.released)))
	r.checkCompleteLocked()
	sort.Strings(out)
	return out
}

// dropReleasedLocked takes owner off the released set. Caller holds r.mu for
// writing.
func (r *DynamicKeyProvider) dropReleasedLocked(owner string) {
	if _, ok := r.comp.released[owner]; ok {
		delete(r.comp.released, owner)
		r.ks.released.Store(int32(len(r.comp.released)))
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

// ownerSettledLocked records that a replace for owner was applied: it takes
// owner off the pending list (and off the curable and released ones) and
// reports whether that made the registry complete. Caller holds r.mu for
// writing.
func (r *DynamicKeyProvider) ownerSettledLocked(owner string) bool {
	delete(r.comp.pending, owner)
	delete(r.comp.curable, owner)
	r.dropReleasedLocked(owner)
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
	for o := range r.comp.curable {
		if _, ok := live[o]; !ok {
			delete(r.comp.curable, o)
		}
	}
	for o := range r.comp.released {
		if _, ok := live[o]; !ok {
			r.dropReleasedLocked(o)
		}
	}
	r.comp.listed = true
	r.comp.live = live
	if r.ks.complete.Load() {
		return false
	}
	r.comp.pending = make(map[string]struct{})
	for o := range live {
		if !r.settledLocked(o) {
			if _, refused := r.comp.refused[o]; refused {
				continue
			}
			if _, released := r.comp.released[o]; released {
				continue
			}
			r.comp.pending[o] = struct{}{}
		}
	}
	return r.checkCompleteLocked()
}

// settledLocked reports whether the registry holds owner's keys as far as it
// can know: replaced since startup, or restored whole.
func (r *DynamicKeyProvider) settledLocked(owner string) bool {
	if r.ownerConfirmed[owner] {
		return true
	}
	_, intact := r.comp.intact[owner]
	return intact
}

func (r *DynamicKeyProvider) checkCompleteLocked() bool {
	if r.ks.complete.Load() || !r.comp.listed || len(r.comp.pending) > 0 {
		return false
	}
	// Not through refusals and releases alone: when no owner of the list
	// could be loaded, the sync itself is at fault (a contract drift, a
	// database rolled back), and a router in that state would answer 401 to
	// all of its traffic.
	if len(r.comp.live) > 0 {
		any := false
		for o := range r.comp.live {
			if r.settledLocked(o) {
				any = true
				break
			}
		}
		if !any {
			return false
		}
	}
	r.ks.complete.Store(true)
	return true
}

// Waiting returns what the registry still waits for, as counts: cheap enough
// for a metrics scrape.
func (r *DynamicKeyProvider) Waiting() (listReceived bool, pending, refused, released int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.comp.listed, len(r.comp.pending), len(r.comp.refused), len(r.comp.released)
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
	Refused  []string      // owners whose last replace was refused for its content, sorted
	Released []string      // owners no longer waited for after refusals another push may cure, sorted
	// ListReceived says the live-owner list has arrived since startup: until
	// then Pending is empty because nothing is known, not because nothing is
	// waited for.
	ListReceived bool
	Complete     bool
}

// OwnerReport returns the state of every owner, read under one lock. Its
// lists are empty without per-owner versions.
func (r *DynamicKeyProvider) OwnerReport() OwnerReport {
	r.mu.RLock()
	rep := OwnerReport{
		Owners:       make([]OwnerStatus, 0, len(r.ownerVersions)),
		Pending:      names(r.comp.pending),
		Refused:      names(r.comp.refused),
		Released:     names(r.comp.released),
		ListReceived: r.comp.listed,
		Complete:     r.ks.complete.Load(),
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
	sort.Strings(rep.Released)
	return rep
}

func names(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for o := range set {
		out = append(out, o)
	}
	return out
}
