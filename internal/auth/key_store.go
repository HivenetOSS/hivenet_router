// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"
)

// The persisted registry is a WARM-START CACHE of the upstream key-sync
// service (the source of truth), never a second source of truth. It lets a
// restarted router serve keys immediately instead of 401-ing until key-sync
// re-pushes. Everything below follows from that framing:
//   - a snapshot older than the configured max age is discarded (a key revoked
//     upstream while the router was down must not authenticate indefinitely);
//   - a restored registry is "unconfirmed" until the first ReplaceAll from
//     key-sync, and that state is observable (version endpoint + metric);
//   - a mutation that could not be persisted is reported to the caller
//     (ErrNotDurable → HTTP 503) so key-sync retries it, instead of
//     acknowledging a revocation that would come back after a restart;
//   - a broken cache never takes the router down: when the store cannot be
//     opened or read, the registry runs memory-only ("degraded") and starts
//     empty, which denies every key until key-sync pushes — exactly memory
//     mode. Only configuration errors stop startup.

// ErrNotDurable is returned (wrapped) by Upsert/Delete/ReplaceAll when the
// change was applied in memory — and is already in effect — but could not be
// written to the key store. The registry is marked dirty and a background
// retry rewrites the full registry until it succeeds; a replay of the same
// mutation (equal version is accepted) also retries the write.
var ErrNotDurable = errors.New("auth: key registry change applied in memory but not persisted")

// KeyStore is a persistence backend for the dynamic key registry. Calls are
// serialized by the provider (persistMu), but implementations must still be
// safe for concurrent use.
type KeyStore interface {
	// Load returns the persisted registry, or (nil, nil) for a fresh store.
	// An error means the backend could not be read (the caller degrades to
	// memory-only). An unusable snapshot is reported in
	// PersistedRegistry.Unusable, per-record problems in PersistedKey.Err.
	Load() (*PersistedRegistry, error)
	// Upsert durably writes one key and the registry version.
	Upsert(version string, e DynamicKeyEntry, savedAt time.Time) error
	// Delete durably removes one key and writes the registry version.
	Delete(version, id string, savedAt time.Time) error
	// ReplaceAll durably and atomically replaces the whole registry. A
	// non-zero confirmedAt records a full replace from upstream key-sync; zero
	// keeps the stored confirmation time (internal rewrites, resets).
	ReplaceAll(version string, entries []DynamicKeyEntry, savedAt, confirmedAt time.Time) error
	// Touch rewrites only the registry version and timestamps (a full
	// replace whose key set is already stored). Zero confirmedAt keeps it.
	Touch(version string, savedAt, confirmedAt time.Time) error
	// Reset durably replaces the store with an empty registry (version "")
	// and clears the confirmation time. Used when a snapshot is discarded, so
	// the discarded snapshot's confirmation cannot carry over to keys written
	// afterwards.
	Reset(savedAt time.Time) error
	// DeleteRecords removes individual records (entries skipped at load)
	// without touching the version.
	DeleteRecords(ids []string) error
	// Close releases the backend.
	Close() error
}

// OwnerState is the per-owner state of a registry that keeps one version per
// owner (SetPerOwnerVersions).
type OwnerState struct {
	// PerOwner marks a snapshot written by a per-owner registry. A
	// single-tenant registry stages the zero OwnerState, so its meta record
	// carries none of these fields (the same bytes as before they existed).
	PerOwner bool
	// Versions is each owner's last applied version.
	Versions map[string]string
	// ConfirmedAt is each owner's last replace from the upstream key-sync
	// service (an owner missing from it was never confirmed).
	ConfirmedAt map[string]time.Time
	// Complete says the registry was complete when it was written
	// (DynamicKeyProvider.Complete); set in either versioning mode.
	Complete bool
	// Removed lists the owners whose state a write drops (never set by Load).
	Removed []string
}

// OwnerVersionStore is implemented by a KeyStore that persists the per-owner
// state of a registry, one record per owner. The provider stages it with
// SetOwnerState, under its persistence lock, right before every write, and
// the store records it in that write's transaction: every owner before a
// ReplaceAll, only the owners the write changes before any other write, so
// a write does not grow with the number of owners. Without per-owner
// versions only Complete is staged. A store without this interface
// keeps only the registry-wide version.
type OwnerVersionStore interface {
	SetOwnerState(OwnerState)
}

// KeyStoreBatch is implemented by a KeyStore that can apply an owner-scoped
// change (ReplaceOwner, ReconcileOwners) in one transaction: put and del
// records plus the meta record. Without it, or when Apply returns
// ErrKeyStoreBatchTooLarge, the provider rewrites the whole store. A
// non-zero confirmedAt records a replace from key-sync, as in ReplaceAll.
type KeyStoreBatch interface {
	Apply(version string, put []DynamicKeyEntry, del []string, savedAt, confirmedAt time.Time) error
}

// ErrKeyStoreBatchTooLarge is returned by KeyStoreBatch.Apply when the change
// does not fit one transaction; nothing was written.
var ErrKeyStoreBatchTooLarge = errors.New("key store: change too large for one transaction")

// PersistedRegistry is what KeyStore.Load returns.
type PersistedRegistry struct {
	Version string
	// Owners is the per-owner state (zero when none was stored).
	Owners      OwnerState
	SavedAt     time.Time // last write
	ConfirmedAt time.Time // last full replace from upstream key-sync (zero = never); with per-owner versions, the last replace of any owner
	Keys        []PersistedKey
	// Unusable, when non-empty, says why the snapshot as a whole cannot be
	// used (meta integrity failure, corrupt meta, another schema version).
	// The provider discards it and rewrites the store.
	Unusable string
	// CleanupErr reports a failed removal of leftover records (non-fatal).
	CleanupErr error
}

// PersistedKey is one persisted record. Err is non-nil when the record could
// not be verified or decoded; Entry is then zero.
type PersistedKey struct {
	ID    string
	Entry DynamicKeyEntry
	Err   error
}

// KeyStoreLoadOptions controls how LoadKeyStore restores a snapshot.
type KeyStoreLoadOptions struct {
	// MaxAge discards a snapshot whose last write OR last confirmation by
	// upstream key-sync (whichever is older) is older than this, and one that
	// was never confirmed (start empty, exactly like memory mode). Measuring
	// from the confirmation too stops single-key pushes from keeping a
	// never-confirmed restored set "young" across restarts. 0 disables the
	// check — only for deployments with no upstream key-sync, where the
	// snapshot IS the data.
	//
	// With per-owner versions the same bound then applies to each owner: the
	// keys of an owner whose own last replace is older than MaxAge, or that
	// was never replaced, are dropped (KeyStoreLoadReport.StaleOwners), so an
	// owner key-sync stopped replacing does not stay young because other
	// owners are. A snapshot written without per-owner versions (by a
	// single-tenant router) is not restored by a multi-tenant one, and the
	// other way round: it is discarded (see modeMismatch).
	MaxAge time.Duration
	// CompleteMaxAge bounds how old a registry stored as complete may be
	// (its last write: the router stamps its store about once a minute
	// while it runs, see StampKeyStore) to be taken as complete at once. An
	// older one was written by a router that has been stopped since: its
	// keys are restored, but the registry is not complete, and no owner is
	// taken as restored whole, until key-sync has replaced every owner
	// again. Zero means no bound.
	CompleteMaxAge time.Duration
	// Admit runs the same cross-config admission check the admin handlers run
	// on writes (validateKeyAdmission), against the policies in force now. A
	// restored key that fails it is skipped. Nil = no check.
	Admit func(DynamicKeyEntry) error
}

// KeyStoreLoadReport summarizes a LoadKeyStore call (for logging).
type KeyStoreLoadReport struct {
	Restored    int           // keys installed into the registry
	Skipped     int           // records dropped (see SkippedReasons)
	Discarded   string        // non-empty when the whole snapshot was ignored, with the reason
	SnapshotAge time.Duration // age of the restored snapshot (from the older of last write / last confirmation)
	Version     string        // restored registry version ("" with per-owner versions)
	// SkippedReasons maps record ID → why it was skipped.
	SkippedReasons map[string]string
	// PerOwner: the registry keeps per-owner versions. Owners is then the
	// number of owners restored (with keys or a version).
	PerOwner bool
	Owners   int
	// StaleOwners maps each owner whose keys were dropped because its own
	// last replace is older than MaxAge (or absent) to its number of keys.
	StaleOwners map[string]int
	// CompleteTooOld: the registry was stored as complete but its last
	// write is older than CompleteMaxAge, so it is not complete now.
	CompleteTooOld bool
	// IntactOwners is how many owners were restored whole from a complete
	// and recent registry: they are not waited for.
	IntactOwners int
}

// KeyStoreStatus is a point-in-time view of persistence and restore state,
// exported as metrics and on GET /admin/api-keys/version.
type KeyStoreStatus struct {
	Persistent          bool // a KeyStore is wired
	Degraded            bool // badger was configured but the store is unusable; running memory-only
	DegradedReason      string
	Dirty               bool      // the last write failed; the store lags memory
	PersistErrors       uint64    // total failed writes
	LastPersistSuccess  time.Time // zero = never
	Restored            bool      // the registry was restored from the store at startup
	RestoredKeys        int64     // keys installed by that restore
	RestoredSnapshotAge time.Duration
	// Confirmed: a ReplaceAll from key-sync has been applied since startup.
	// With per-owner versions: a replace has been applied since startup and
	// every owner restored with keys has been replaced since (or has no keys
	// left); UnconfirmedOwners counts the restored owners still waiting.
	Confirmed         bool
	UnconfirmedOwners int
	// Complete: the registry holds every key the key-sync service manages
	// (DynamicKeyProvider.Complete).
	Complete       bool
	SkippedEntries uint64 // records dropped at load
}

// keyStoreState holds the provider's persistence bookkeeping. The atomics are
// read lock-free by metrics scrapes; retrying/closed are guarded by persistMu.
type keyStoreState struct {
	dirty         atomic.Bool
	persistErrors atomic.Uint64
	lastPersistOK atomic.Int64 // unix nanos; 0 = never
	skipped       atomic.Uint64
	restored      atomic.Bool
	restoredKeys  atomic.Int64
	restoredAgeNs atomic.Int64
	confirmed     atomic.Bool
	complete      atomic.Bool
	// released counts the owners no longer waited for after curable
	// refusals (completeness.released): while any, the registry is not
	// stored as complete.
	released       atomic.Int32
	degraded       atomic.Bool
	degradedReason atomic.Value // string
	retrying       bool
	closed         bool
	stop           chan struct{}
	retryMin       time.Duration
	retryMax       time.Duration
	retryCompleted chan struct{} // test hook: signalled after each retry attempt (nil = off)
}

// SetKeyStore wires a persistence backend into the registry. Must be called
// once before the registry serves traffic (i.e. before the admin endpoints
// are exposed). A nil store (the default) keeps the registry memory-only.
func (r *DynamicKeyProvider) SetKeyStore(s KeyStore) {
	r.store = s
	r.ks.stop = make(chan struct{})
	if r.ks.retryMin == 0 {
		r.ks.retryMin, r.ks.retryMax = time.Second, 30*time.Second
	}
}

// SetPersistRetryBackoff overrides the background retry backoff (tests).
func (r *DynamicKeyProvider) SetPersistRetryBackoff(initial, ceiling time.Duration) {
	r.ks.retryMin, r.ks.retryMax = initial, ceiling
}

// SetOnPersistError registers the sink for persistence failures (e.g. a log
// line). It is called for every failed write, including background retries.
func (r *DynamicKeyProvider) SetOnPersistError(fn func(error)) { r.onPersistError = fn }

// CloseKeyStore stops the background retry and closes the wired store. Safe
// to call when no store is wired. Mutations after Close are applied in
// memory only and report ErrNotDurable.
func (r *DynamicKeyProvider) CloseKeyStore() error {
	if r.store == nil {
		return nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()
	if r.ks.closed {
		return nil
	}
	r.ks.closed = true
	close(r.ks.stop)
	return r.store.Close()
}

// DegradeKeyStore switches the registry to memory-only after the configured
// key store turned out to be unusable at startup (cannot be opened, read, or
// reset). It closes the store if one is wired, empties the registry, and
// records reason for the version endpoint and the degraded metric. Must be
// called before the registry serves traffic.
func (r *DynamicKeyProvider) DegradeKeyStore(reason string) {
	if r.store != nil {
		r.CloseKeyStore() //nolint:errcheck // already unusable
		r.store = nil
	}
	r.mu.Lock()
	r.byHash = make(map[string]*DynamicKeyEntry)
	r.byID = make(map[string]*DynamicKeyEntry)
	r.rebuildTenantsLocked()
	r.version = ""
	r.unconfirmedOwners = make(map[string]struct{})
	r.ks.complete.Store(false)
	r.mu.Unlock()
	r.ks.restored.Store(false)
	r.ks.restoredKeys.Store(0)
	r.ks.restoredAgeNs.Store(0)
	r.ks.degradedReason.Store(reason)
	r.ks.degraded.Store(true)
}

// KeyStoreStatus returns the current persistence/restore state.
func (r *DynamicKeyProvider) KeyStoreStatus() KeyStoreStatus {
	reason, _ := r.ks.degradedReason.Load().(string)
	st := KeyStoreStatus{
		Persistent:          r.store != nil,
		Degraded:            r.ks.degraded.Load(),
		DegradedReason:      reason,
		Dirty:               r.ks.dirty.Load(),
		PersistErrors:       r.ks.persistErrors.Load(),
		Restored:            r.ks.restored.Load(),
		RestoredKeys:        r.ks.restoredKeys.Load(),
		RestoredSnapshotAge: time.Duration(r.ks.restoredAgeNs.Load()),
		Confirmed:           r.ks.confirmed.Load(),
		UnconfirmedOwners:   r.UnconfirmedOwners(),
		Complete:            r.ks.complete.Load(),
		SkippedEntries:      r.ks.skipped.Load(),
	}
	if ns := r.ks.lastPersistOK.Load(); ns != 0 {
		st.LastPersistSuccess = time.Unix(0, ns)
	}
	return st
}

// LoadKeyStore restores the persisted registry into this (empty) provider.
// No store wired or nothing persisted → zero report, nil error.
//
// An error means the store cannot be read, or an unusable snapshot could not
// be reset; the caller degrades to memory-only (DegradeKeyStore) and keeps
// serving. Everything below that level is handled here:
//   - an unusable snapshot (meta MAC failure, corrupt meta, older or newer
//     schema — e.g. after a release rollback), an over-age one, or one never
//     confirmed by key-sync is discarded as a whole and the store is reset to
//     an empty generation, so a later incremental write cannot resurrect it;
//   - an individual record that fails its MAC, does not decode, fails field
//     validation, is expired, fails the admission check, or duplicates an
//     earlier key's hash is skipped, counted, and deleted from the store.
//
// The snapshot is NOT rewritten on a clean load.
func (r *DynamicKeyProvider) LoadKeyStore(opts KeyStoreLoadOptions) (KeyStoreLoadReport, error) {
	var rep KeyStoreLoadReport
	if r.store == nil {
		return rep, nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()

	snap, err := r.store.Load()
	if err != nil {
		return rep, err
	}
	if snap == nil {
		return rep, nil
	}
	now := r.now()

	if snap.CleanupErr != nil && r.onPersistError != nil {
		r.onPersistError(snap.CleanupErr)
	}
	discard := func(reason string) (KeyStoreLoadReport, error) {
		rep.Discarded = reason
		if err := r.store.Reset(now); err != nil {
			return rep, fmt.Errorf("key store: snapshot discarded (%s) but resetting it failed: %w", reason, err)
		}
		r.ks.lastPersistOK.Store(now.UnixNano())
		return rep, nil
	}
	if snap.Unusable != "" {
		return discard(snap.Unusable)
	}
	// The snapshot must have been written in this router's versioning mode.
	// Converting one would need a version for owners the snapshot never
	// versioned (or one version from many owners' sequences); the store is a
	// warm-start cache, so it is discarded instead and key-sync's next pushes
	// bring the keys back.
	if reason := modeMismatch(snap, r.PerOwnerVersions()); reason != "" {
		return discard(reason)
	}
	ref := snap.SavedAt
	if !snap.ConfirmedAt.IsZero() && snap.ConfirmedAt.Before(ref) {
		ref = snap.ConfirmedAt
	}
	age := now.Sub(ref)
	if age < 0 {
		age = 0
	}
	rep.SnapshotAge = age
	if opts.MaxAge > 0 {
		if snap.ConfirmedAt.IsZero() {
			return discard("snapshot was never confirmed by a full replace from the upstream key-sync service")
		}
		if age > opts.MaxAge {
			return discard(fmt.Sprintf("snapshot is %s old (older of last write and last key-sync confirmation), older than the configured max age %s", age.Round(time.Second), opts.MaxAge))
		}
	}

	byHash := make(map[string]*DynamicKeyEntry, len(snap.Keys))
	byID := make(map[string]*DynamicKeyEntry, len(snap.Keys))
	var skipIDs []string
	lost := false                       // a dropped record's key may still be valid upstream
	lostOwners := map[string]struct{}{} // the owners of such records
	lostAll := false                    // one of them has no readable owner: it may be anyone's
	skip := func(id, owner, reason string) {
		if rep.SkippedReasons == nil {
			rep.SkippedReasons = make(map[string]string)
		}
		rep.SkippedReasons[id] = reason
		skipIDs = append(skipIDs, id)
		if reason == skipExpired {
			return
		}
		lost = true
		if owner == "" {
			lostAll = true
		} else {
			lostOwners[owner] = struct{}{}
		}
	}
	for _, pk := range snap.Keys {
		if pk.Err != nil {
			skip(pk.ID, "", pk.Err.Error())
			continue
		}
		e := pk.Entry
		if err := normalizeAndValidateKeyEntry(&e); err != nil {
			skip(pk.ID, "", "invalid: "+err.Error()) // its owner field is not to be trusted either
			continue
		}
		if e.ExpiresAt != nil && !now.Before(*e.ExpiresAt) {
			skip(pk.ID, e.Owner, skipExpired)
			continue
		}
		if opts.Admit != nil {
			if err := opts.Admit(e); err != nil {
				skip(pk.ID, e.Owner, "admission: "+err.Error())
				continue
			}
		}
		if other, ok := byHash[e.KeyHash]; ok {
			skip(pk.ID, e.Owner, fmt.Sprintf("duplicate key_hash (already restored for id %q)", other.ID))
			continue
		}
		entry := e
		byHash[entry.KeyHash] = &entry
		byID[entry.ID] = &entry
	}
	perOwner := r.PerOwnerVersions()
	var staleIDs []string
	if perOwner && opts.MaxAge > 0 {
		staleIDs = dropStaleOwners(byID, byHash, snap, now, opts.MaxAge, &rep)
	}
	rep.Skipped = len(skipIDs)
	rep.Restored = len(byID)
	rep.PerOwner = perOwner
	if !perOwner {
		rep.Version = snap.Version
	}
	if len(skipIDs) > 0 {
		r.ks.skipped.Add(uint64(len(skipIDs)))
	}
	for o := range rep.StaleOwners {
		lost = true
		lostOwners[o] = struct{}{}
	}
	// A registry that was complete when it was written is taken as complete
	// now only if it was written recently: the router stamps its store while
	// it runs (StampKeyStore), so an old stamp means the router was stopped
	// meanwhile, and keys may have been revoked or created upstream that it
	// has not heard of. Its keys are restored, but it is not complete until
	// key-sync has replaced every owner again.
	fresh := opts.CompleteMaxAge <= 0 || now.Sub(snap.SavedAt) <= opts.CompleteMaxAge
	rep.CompleteTooOld = snap.Owners.Complete && !fresh
	drop := append(append([]string(nil), skipIDs...), staleIDs...)
	var cleanupErr error
	if lost && snap.Owners.Complete {
		// Stored before the records are dropped: once they are gone, the next
		// start could not tell that keys are missing. When it fails, the
		// records stay, so a start before the repair below finds them again.
		r.stageOwnersLocked(nil)
		if err := r.store.Touch(snap.Version, now, time.Time{}); err != nil {
			drop = nil
			cleanupErr = fmt.Errorf("key store: marking the registry incomplete: %w", err)
		}
	}
	if len(drop) > 0 {
		if err := r.store.DeleteRecords(drop); err != nil {
			cleanupErr = fmt.Errorf("key store: removing %d skipped or stale record(s): %w", len(drop), err)
		}
	}

	r.mu.Lock()
	r.byHash, r.byID = byHash, byID
	r.rebuildTenantsLocked()
	// The version is restored even when no key survived: otherwise a stale
	// push below the persisted version would be accepted after a restart.
	// With per-owner versions each owner's comes back the same way.
	if perOwner {
		r.restoreOwnersLocked(snap, &rep)
	} else if snap.Version > r.version {
		r.version = snap.Version
	}
	r.ks.complete.Store(snap.Owners.Complete && !lost && fresh)
	// The owners restored whole from a complete and recent registry are not
	// waited for again: only those that lost a record are, and those the
	// router does not know. A lost record without a readable owner may be
	// anyone's, so then every owner is waited for.
	r.comp.intact = map[string]struct{}{}
	if perOwner && snap.Owners.Complete && fresh && !lostAll {
		for o := range r.ownerVersions {
			if _, lostOne := lostOwners[o]; !lostOne {
				r.comp.intact[o] = struct{}{}
			}
		}
		for o := range r.byOwner {
			if _, lostOne := lostOwners[o]; !lostOne {
				r.comp.intact[o] = struct{}{}
			}
		}
	}
	rep.IntactOwners = len(r.comp.intact)
	r.mu.Unlock()

	r.ks.restored.Store(true)
	r.ks.restoredKeys.Store(int64(rep.Restored))
	r.ks.restoredAgeNs.Store(int64(age))
	r.ks.confirmed.Store(false)
	r.ks.lastPersistOK.Store(snap.SavedAt.UnixNano())
	if cleanupErr != nil {
		// Not fatal, but the records left behind must go: a later replace of
		// their owner compares with memory, where they are not, and would
		// leave a revoked key on disk with a fresh confirmation. The next
		// write, or the background retry, rewrites the whole registry.
		r.markDirtyLocked(cleanupErr)
	}
	return rep, nil
}

// skipExpired is the one reason to skip a persisted key that loses nothing.
const skipExpired = "expired"

// modeMismatch says why snap cannot be restored into a registry with
// (perOwner) or without per-owner versions, "" when it can. The meta record
// says which mode wrote it. An empty single-tenant snapshot (no key, no
// version) fits either mode.
func modeMismatch(snap *PersistedRegistry, perOwner bool) string {
	if snap.Owners.PerOwner == perOwner {
		return ""
	}
	if !snap.Owners.PerOwner && len(snap.Keys) == 0 && snap.Version == "" {
		return ""
	}
	if perOwner {
		return "snapshot was written by a single-tenant router (one registry version), this router keeps one version per owner (--multi-tenant)"
	}
	return "snapshot was written by a multi-tenant router (one version per owner), this router is single-tenant"
}

// dropStaleOwners removes from byID/byHash the keys of every owner whose own
// last replace (snap.Owners.ConfirmedAt) is absent or, measured like the
// snapshot (older of it and the last write), older than maxAge. Returns the
// dropped record IDs and fills rep.StaleOwners.
func dropStaleOwners(byID, byHash map[string]*DynamicKeyEntry, snap *PersistedRegistry, now time.Time, maxAge time.Duration, rep *KeyStoreLoadReport) []string {
	stale := make(map[string]bool)
	var ids []string
	for id, e := range byID {
		isStale, seen := stale[e.Owner]
		if !seen {
			conf, ok := snap.Owners.ConfirmedAt[e.Owner]
			ref := snap.SavedAt
			if ok && conf.Before(ref) {
				ref = conf
			}
			isStale = !ok || now.Sub(ref) > maxAge
			stale[e.Owner] = isStale
		}
		if !isStale {
			continue
		}
		if rep.StaleOwners == nil {
			rep.StaleOwners = make(map[string]int)
		}
		rep.StaleOwners[e.Owner]++
		ids = append(ids, id)
		delete(byID, id)
		if cur, ok := byHash[e.KeyHash]; ok && cur == e {
			delete(byHash, e.KeyHash)
		}
	}
	sort.Strings(ids)
	return ids
}

// restoreOwnersLocked restores the per-owner state of a per-owner registry
// from a per-owner snapshot (see modeMismatch). Every owner restored with
// keys starts unconfirmed. Caller holds r.mu for writing.
func (r *DynamicKeyProvider) restoreOwnersLocked(snap *PersistedRegistry, rep *KeyStoreLoadReport) {
	for o, v := range snap.Owners.Versions {
		if cur, ok := r.ownerVersions[o]; !ok || v > cur {
			r.ownerVersions[o] = v
		}
	}
	for o, t := range snap.Owners.ConfirmedAt {
		if t.After(r.ownerConfirmedAt[o]) {
			r.ownerConfirmedAt[o] = t
		}
	}
	owners := make(map[string]struct{}, len(r.ownerVersions)+len(r.byOwner))
	for o := range r.ownerVersions {
		owners[o] = struct{}{}
	}
	for o := range r.byOwner {
		owners[o] = struct{}{}
		r.unconfirmedOwners[o] = struct{}{}
	}
	rep.Owners = len(owners)
}

// lockPersist serializes a whole mutation (memory change + store write) when
// a store is wired, so writes reach the store in the same order the
// mutations were applied in memory. Persistence is incremental per key now,
// so ordering is what prevents a stale write (e.g. an Upsert overtaken by a
// later Delete) from resurrecting a revoked key on disk. Authenticate never
// takes persistMu, so a slow disk only delays other admin mutations.
func (r *DynamicKeyProvider) lockPersist() func() {
	r.persistMu.Lock()
	return r.persistMu.Unlock
}

// persistLocked runs one store write for a mutation already applied in
// memory. Caller holds persistMu. When the store is dirty (an earlier write
// failed) the incremental write is replaced by a full rewrite of the current
// registry, which also repairs everything the failed writes missed; confirm
// marks that rewrite as a key-sync confirmation (the mutation is a ReplaceAll).
// owners lists the owners the mutation changed: only their state is written.
func (r *DynamicKeyProvider) persistLocked(confirm bool, owners []string, write func(s KeyStore, now time.Time) error) error {
	if r.store == nil {
		return nil
	}
	now := r.now()
	var err error
	switch {
	case r.ks.closed:
		err = errors.New("key store closed")
	case r.ks.dirty.Load():
		var confirmedAt time.Time
		if confirm {
			confirmedAt = now
		}
		err = r.rewriteLocked(now, confirmedAt)
	default:
		r.stageOwnersLocked(owners)
		err = write(r.store, now)
	}
	if err != nil {
		r.markDirtyLocked(err)
		return fmt.Errorf("%w: %v", ErrNotDurable, err)
	}
	r.ks.dirty.Store(false)
	r.ks.lastPersistOK.Store(now.UnixNano())
	return nil
}

// stageOwnersLocked hands the current state of owners to a store that
// persists it, so the next write records it; an owner without state any more
// is staged as removed. Without per-owner versions it stages only whether the
// registry is complete. Caller holds persistMu.
func (r *DynamicKeyProvider) stageOwnersLocked(owners []string) {
	ovs, ok := r.store.(OwnerVersionStore)
	if !ok {
		return
	}
	st := OwnerState{Complete: r.ks.complete.Load() && r.ks.released.Load() == 0}
	r.mu.RLock()
	if r.perOwner {
		st.PerOwner = true
		st.Versions = make(map[string]string, len(owners))
		st.ConfirmedAt = make(map[string]time.Time, len(owners))
		for _, o := range owners {
			v, ok := r.ownerVersions[o]
			if !ok {
				st.Removed = append(st.Removed, o)
				continue
			}
			st.Versions[o] = v
			if t, ok := r.ownerConfirmedAt[o]; ok {
				st.ConfirmedAt[o] = t
			}
		}
	}
	r.mu.RUnlock()
	ovs.SetOwnerState(st)
}

// StampKeyStore writes the time into the key store, so that a restore can
// tell a store whose router was running a moment ago from one that has been
// stopped for hours (KeyStoreLoadOptions.CompleteMaxAge). Nothing else is
// written. It does nothing without a store, or while the store lags memory
// (the retry of the failed write stamps it). Call it about once a minute.
func (r *DynamicKeyProvider) StampKeyStore() error {
	if r.store == nil {
		return nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()
	if r.ks.closed || r.ks.dirty.Load() {
		return nil
	}
	r.mu.RLock()
	version := r.version
	r.mu.RUnlock()
	return r.persistLocked(false, nil, func(s KeyStore, now time.Time) error {
		return s.Touch(version, now, time.Time{})
	})
}

// rewriteLocked writes the whole registry, every owner's state included.
// Caller holds persistMu.
func (r *DynamicKeyProvider) rewriteLocked(now, confirmedAt time.Time) error {
	r.mu.RLock()
	owners := make([]string, 0, len(r.ownerVersions))
	for o := range r.ownerVersions {
		owners = append(owners, o)
	}
	r.mu.RUnlock()
	r.stageOwnersLocked(owners)
	ver, entries := r.Snapshot()
	return r.store.ReplaceAll(ver, entries, now, confirmedAt)
}

func (r *DynamicKeyProvider) markDirtyLocked(err error) {
	r.ks.dirty.Store(true)
	r.ks.persistErrors.Add(1)
	if r.onPersistError != nil {
		r.onPersistError(err)
	}
	if !r.ks.retrying && !r.ks.closed {
		r.ks.retrying = true
		go r.retryLoop()
	}
}

// retryLoop rewrites the full registry with exponential backoff until a write
// succeeds (or a mutation's own write clears the dirty flag first), then exits.
func (r *DynamicKeyProvider) retryLoop() {
	delay := r.ks.retryMin
	for {
		select {
		case <-r.ks.stop:
			r.persistMu.Lock()
			r.ks.retrying = false
			r.persistMu.Unlock()
			return
		case <-time.After(delay):
		}
		r.persistMu.Lock()
		if r.ks.closed || !r.ks.dirty.Load() {
			r.ks.retrying = false
			r.persistMu.Unlock()
			r.signalRetry()
			return
		}
		now := r.now()
		if err := r.rewriteLocked(now, time.Time{}); err != nil {
			r.ks.persistErrors.Add(1)
			if r.onPersistError != nil {
				r.onPersistError(fmt.Errorf("background retry: %w", err))
			}
		} else {
			r.ks.dirty.Store(false)
			r.ks.lastPersistOK.Store(now.UnixNano())
			r.ks.retrying = false
			r.persistMu.Unlock()
			r.signalRetry()
			return
		}
		r.persistMu.Unlock()
		r.signalRetry()
		if delay *= 2; delay > r.ks.retryMax {
			delay = r.ks.retryMax
		}
	}
}

func (r *DynamicKeyProvider) signalRetry() {
	if r.ks.retryCompleted != nil {
		select {
		case r.ks.retryCompleted <- struct{}{}:
		default:
		}
	}
}
