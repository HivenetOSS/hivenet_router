// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"sync"
	"time"
)

// ErrStaleVersion is returned by Upsert/Delete when the incoming version string
// is not newer than the registry's current version. Callers should fetch the
// current version separately via Version() if they need to report it.
//
// Version comparison is lexicographic. The upstream key-sync service must generate
// monotonically increasing strings — e.g. zero-padded sequences ("rev_00000001")
// or ISO timestamps ("2026-05-06T14:30:00Z"). The initial empty version "" is
// less than any non-empty string, so the first operation always succeeds.
var ErrStaleVersion = errors.New("auth: stale version")

// ErrOwnerRequired is returned by the whole-registry operations (ReplaceAll,
// Delete without an owner) when the registry keeps one version per owner
// (SetPerOwnerVersions): every write must then name the owner it belongs to.
var ErrOwnerRequired = errors.New("auth: this registry keeps one version per owner: name the owner (owner query parameter)")

// ErrOwnerMismatch is returned when a write names an owner other than the one
// the key is registered to: a key never moves between owners in place. Delete
// it under its owner first, then create it under the new one.
var ErrOwnerMismatch = errors.New("auth: key belongs to another owner")

// DynamicKeyEntry is one API key managed by the upstream key-sync service.
// KeyHash is the SHA-256 hex of the raw bearer token — the raw key is never stored.
type DynamicKeyEntry struct {
	ID            string
	KeyHash       string // SHA-256 hex of raw bearer token (case-insensitive; stored lowercase)
	KeyPreview    string // e.g. "sk-...KJ4", for logs only
	Owner         string // → AuthResult.TenantID
	Name          string // human label, for audit logs
	Enabled       bool
	ExpiresAt     *time.Time // nil = never
	AllowedModels []string   // empty = unrestricted
	Quota         QuotaLimits
	// RoutingStrategies: the ranking strategies the key may use, the first
	// its default; empty = the models' policies decide. See AuthResult.
	RoutingStrategies []string
	// ScopeMax and HomeCountry bound where the key's requests may be served;
	// see AuthResult.
	ScopeMax    string
	HomeCountry string
	// Reservation names the dedicated replicas the key uses; see AuthResult.
	Reservation string
	// ExternalFallback is the client's own provider account (BYOK); nil =
	// no external fallback. See AuthResult.
	ExternalFallback *ExternalFallback
}

// DynamicKeyProvider is a mutable in-memory API key registry.
// Keys are pushed by the upstream key-sync service at runtime via admin endpoints.
// All state is lost on restart and rebuilt from the upstream key-sync service —
// unless a KeyStore is wired (SetKeyStore), in which case every mutation is
// persisted and the registry is warm-started from it (see key_store.go).
type DynamicKeyProvider struct {
	mu       sync.RWMutex
	byHash   map[string]*DynamicKeyEntry // SHA-256 hex → entry (for Authenticate)
	byID     map[string]*DynamicKeyEntry // key ID → entry (for Upsert/Delete)
	version  string                      // opaque version string, from the upstream key-sync service
	onChange func()                      // optional, fires after a successful registry mutation

	// perOwner switches versioning from one registry-wide version to one
	// version per owner (ownerVersions): a multi-tenant router receives each
	// tenant's keys from its own revision sequence, so a single version would
	// reject one tenant's writes as stale against another's. Set once before
	// the registry serves traffic; see SetPerOwnerVersions.
	perOwner      bool
	ownerVersions map[string]string // owner → last version applied (perOwner only)
	// With per-owner versions the registry version is not used: an owner
	// without a version of its own starts at "".

	// ownerConfirmedAt is, per owner, the time of its last replace from the
	// upstream key-sync service (perOwner only). Persisted, so a restore can
	// apply the max age to each owner on its own: an owner key-sync no longer
	// replaces does not stay young because other owners are.
	ownerConfirmedAt map[string]time.Time
	// ownerConfirmed holds the owners replaced since startup; anyConfirmed
	// says a replace was applied since startup;
	// unconfirmedOwners holds the owners restored with keys at startup and not
	// replaced since. The registry is confirmed when anyConfirmed is set and
	// no restored owner that still has keys is unconfirmed (perOwner only).
	ownerConfirmed    map[string]bool
	anyConfirmed      bool
	unconfirmedOwners map[string]struct{}

	// byOwner indexes the entries by owner (owner → ID → entry), so a write
	// for one owner costs the size of that owner's key set, not the registry.
	byOwner map[string]map[string]*DynamicKeyEntry

	// tenants maps every tenant with a key in the registry to its daily
	// budget (tenantBudgets; 0 = none). Updated under mu on every change.
	tenants map[string]int

	// store is the persistence backend (nil = memory-only, the default).
	// Wired once before the registry serves traffic; see SetKeyStore.
	store KeyStore

	// onPersistError reports persistence failures (nil = ignored).
	onPersistError func(error)

	// persistMu serializes whole mutations (memory change + store write) when
	// a store is wired, so the store sees writes in the order they were
	// applied in memory — see lockPersist. Lock order: persistMu before mu.
	persistMu sync.Mutex

	// ks is the persistence/restore bookkeeping (see key_store.go).
	ks keyStoreState

	// now is the clock (overridable in tests).
	now func() time.Time
}

// NewDynamicKeyProvider creates an empty key registry.
func NewDynamicKeyProvider() *DynamicKeyProvider {
	return &DynamicKeyProvider{
		byHash:            make(map[string]*DynamicKeyEntry),
		byID:              make(map[string]*DynamicKeyEntry),
		byOwner:           make(map[string]map[string]*DynamicKeyEntry),
		tenants:           make(map[string]int),
		ownerVersions:     make(map[string]string),
		ownerConfirmedAt:  make(map[string]time.Time),
		ownerConfirmed:    make(map[string]bool),
		unconfirmedOwners: make(map[string]struct{}),
		now:               time.Now,
	}
}

// SetClock overrides the provider clock (tests).
func (r *DynamicKeyProvider) SetClock(now func() time.Time) { r.now = now }

// SetPerOwnerVersions switches the registry to one version per owner (the
// router turns it on with --multi-tenant). Each write is then checked against
// the version of the owner it belongs to, never another owner's:
//   - Upsert: the entry's owner; a key registered to another owner is refused
//     (ErrOwnerMismatch);
//   - DeleteOwned and ReplaceOwner: the owner they name; ReplaceOwner swaps
//     that owner's keys only;
//   - ReplaceAll and Delete (no owner) are refused with ErrOwnerRequired, so
//     one caller's push can never replace every tenant's keys.
//
// Must be called before the registry serves traffic (before LoadKeyStore).
func (r *DynamicKeyProvider) SetPerOwnerVersions(on bool) {
	r.mu.Lock()
	r.perOwner = on
	r.mu.Unlock()
}

// PerOwnerVersions reports whether the registry keeps one version per owner.
func (r *DynamicKeyProvider) PerOwnerVersions() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.perOwner
}

// versionForLocked is the version a write for owner is checked against: the
// owner's own with per-owner versions ("" for an owner without one), else
// the registry's. Caller holds r.mu.
func (r *DynamicKeyProvider) versionForLocked(owner string) string {
	if r.perOwner {
		return r.ownerVersions[owner]
	}
	return r.version
}

// setVersionLocked records version as the last one applied for owner (or for
// the registry without per-owner versions). Caller holds r.mu for writing.
func (r *DynamicKeyProvider) setVersionLocked(owner, version string) {
	if r.perOwner {
		r.ownerVersions[owner] = version
		return
	}
	r.version = version
}

// OwnerVersions returns a copy of the per-owner versions (empty without
// per-owner versions).
func (r *DynamicKeyProvider) OwnerVersions() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.perOwner {
		return map[string]string{}
	}
	out := make(map[string]string, len(r.ownerVersions))
	for o, v := range r.ownerVersions {
		out[o] = v
	}
	return out
}

// OwnerConfirmed reports whether a replace for owner has been applied since
// startup (per-owner versions).
func (r *DynamicKeyProvider) OwnerConfirmed(owner string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.ownerConfirmed[owner]
}

// UnconfirmedOwners returns how many owners restored from the key store with
// keys still have them and have not been replaced since startup (per-owner
// versions; 0 otherwise).
func (r *DynamicKeyProvider) UnconfirmedOwners() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for o := range r.unconfirmedOwners {
		if len(r.byOwner[o]) > 0 {
			n++
		}
	}
	return n
}

// refreshConfirmedLocked recomputes the registry-wide confirmed state of a
// per-owner registry: a replace (for any owner) has been applied since
// startup, and every owner restored with keys has been replaced since, or no
// longer has keys (deleted, or removed by ReconcileOwners). Caller holds r.mu for writing.
func (r *DynamicKeyProvider) refreshConfirmedLocked() {
	for o := range r.unconfirmedOwners {
		if len(r.byOwner[o]) == 0 {
			delete(r.unconfirmedOwners, o)
		}
	}
	r.ks.confirmed.Store(r.anyConfirmed && len(r.unconfirmedOwners) == 0)
}

// putEntryLocked installs entry, replacing the entry with the same ID if any
// (its hash mapping and owner index included). Caller holds r.mu for writing
// and has checked that entry's hash is not registered to another ID.
func (r *DynamicKeyProvider) putEntryLocked(entry *DynamicKeyEntry) {
	if old, ok := r.byID[entry.ID]; ok {
		r.removeEntryLocked(old)
	}
	r.byID[entry.ID] = entry
	r.byHash[entry.KeyHash] = entry
	ids := r.byOwner[entry.Owner]
	if ids == nil {
		ids = make(map[string]*DynamicKeyEntry)
		r.byOwner[entry.Owner] = ids
	}
	ids[entry.ID] = entry
}

// removeEntryLocked removes entry from every index. The byHash entry is only
// removed when it still points to THIS entry, by pointer identity: a defence
// against any future regression that lets two IDs share a hash (today
// Upsert prevents that). Caller holds r.mu for writing.
func (r *DynamicKeyProvider) removeEntryLocked(entry *DynamicKeyEntry) {
	if cur, ok := r.byHash[entry.KeyHash]; ok && cur == entry {
		delete(r.byHash, entry.KeyHash)
	}
	if cur, ok := r.byID[entry.ID]; ok && cur == entry {
		delete(r.byID, entry.ID)
	}
	if ids := r.byOwner[entry.Owner]; ids != nil {
		if cur, ok := ids[entry.ID]; ok && cur == entry {
			delete(ids, entry.ID)
		}
		if len(ids) == 0 {
			delete(r.byOwner, entry.Owner)
		}
	}
}

// Snapshot returns a copy of the current entries (deterministic ID order)
// plus the registry version. Slices and the per-model map are deep-copied so
// a persisted (or inspected) snapshot cannot alias live registry state; the
// ExpiresAt pointer is shared on purpose (time values are immutable once
// minted).
func (r *DynamicKeyProvider) Snapshot() (string, []DynamicKeyEntry) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entries := make([]DynamicKeyEntry, 0, len(r.byID))
	for _, e := range r.byID {
		cp := *e
		cp.AllowedModels = append([]string(nil), e.AllowedModels...)
		cp.RoutingStrategies = append([]string(nil), e.RoutingStrategies...)
		if e.Quota.PerModel != nil {
			cp.Quota.PerModel = make(map[string]PerModelQuotaLimits, len(e.Quota.PerModel))
			for model, lim := range e.Quota.PerModel {
				cp.Quota.PerModel[model] = lim
			}
		}
		entries = append(entries, cp)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	return r.version, entries
}

// SetOnChange registers a callback fired after every successful registry
// mutation (Upsert, Delete, ReplaceAll). Used by the router to refresh
// per-tenant Prometheus quota gauges. Safe to call once during wiring before
// the provider is exposed; not safe to swap concurrently with mutations.
// Callback runs synchronously after the lock is released.
func (r *DynamicKeyProvider) SetOnChange(fn func()) {
	r.onChange = fn
}

// Authenticate extracts the bearer token, SHA-256-hashes it, and looks it up
// in the registry (O(1)). Checks Enabled and expiry.
// Returns ErrMissingCredentials if no token is present.
// Returns ErrInvalidCredentials if the hash is not found, disabled, or expired.
func (r *DynamicKeyProvider) Authenticate(req *http.Request) (*AuthResult, error) {
	token := extractBearerToken(req)
	if token == "" {
		return nil, ErrMissingCredentials
	}
	h := sha256.Sum256([]byte(token))
	hash := hex.EncodeToString(h[:])

	r.mu.RLock()
	entry, ok := r.byHash[hash]
	budget := r.tenantBudgetLocked(entry)
	r.mu.RUnlock()
	return resultFor(entry, ok, budget)
}

// AuthenticateKeyID authenticates by key ID instead of by bearer token. It is
// used for a request redirected from another site, whose key the client did
// not re-send: a signed redirect token names the key ID instead. The same
// enabled and expiry checks apply.
func (r *DynamicKeyProvider) AuthenticateKeyID(keyID string) (*AuthResult, error) {
	r.mu.RLock()
	entry, ok := r.byID[keyID]
	budget := r.tenantBudgetLocked(entry)
	r.mu.RUnlock()
	return resultFor(entry, ok, budget)
}

// tenantBudgetLocked returns the daily budget of entry's tenant (0 for a nil
// entry). Caller holds r.mu.
func (r *DynamicKeyProvider) tenantBudgetLocked(entry *DynamicKeyEntry) int {
	if entry == nil {
		return 0
	}
	return r.tenants[entry.Owner]
}

// rebuildTenantsLocked rebuilds the owner index from byID and recomputes
// every tenant's daily budget from the keys in the registry, enabled or not:
// the budget belongs to the tenant, and a key carries the value its control
// service last pushed. Used when the whole registry changes. Caller holds
// r.mu for writing.
func (r *DynamicKeyProvider) rebuildTenantsLocked() {
	r.byOwner = make(map[string]map[string]*DynamicKeyEntry, len(r.tenants))
	byTenant := make(map[string][]QuotaLimits, len(r.tenants))
	for id, e := range r.byID {
		ids := r.byOwner[e.Owner]
		if ids == nil {
			ids = make(map[string]*DynamicKeyEntry)
			r.byOwner[e.Owner] = ids
		}
		ids[id] = e
		byTenant[e.Owner] = append(byTenant[e.Owner], e.Quota)
	}
	r.tenants = tenantBudgets(byTenant)
}

// refreshTenantLocked recomputes one tenant's daily budget from its keys
// (the owner index), after a write that touched only that tenant's keys.
// Caller holds r.mu for writing.
func (r *DynamicKeyProvider) refreshTenantLocked(owner string) {
	ids := r.byOwner[owner]
	if len(ids) == 0 {
		delete(r.tenants, owner)
		return
	}
	quotas := make([]QuotaLimits, 0, len(ids))
	for _, e := range ids {
		quotas = append(quotas, e.Quota)
	}
	r.tenants[owner] = tenantBudgets(map[string][]QuotaLimits{owner: quotas})[owner]
}

// KeysWithoutModelAllowlist returns how many keys in the registry have
// neither allowed_models nor per-model quotas: keys that may use every model,
// or none when an allowlist is required.
func (r *DynamicKeyProvider) KeysWithoutModelAllowlist() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, e := range r.byID {
		if len(e.AllowedModels) == 0 && e.Quota.PerModel == nil {
			n++
		}
	}
	return n
}

// TenantIDs returns every tenant with a key in the registry, in no
// particular order. Cheaper than Tenants: no ceilings are computed.
func (r *DynamicKeyProvider) TenantIDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.tenants))
	for t := range r.tenants {
		out = append(out, t)
	}
	return out
}

// resultFor applies the enabled and expiry checks shared by both lookups;
// tenantBudget is the daily budget of the entry's tenant.
func resultFor(entry *DynamicKeyEntry, ok bool, tenantBudget int) (*AuthResult, error) {
	if !ok {
		return nil, ErrInvalidCredentials
	}
	if !entry.Enabled {
		return nil, ErrInvalidCredentials
	}
	if entry.ExpiresAt != nil && !time.Now().UTC().Before(*entry.ExpiresAt) {
		return nil, ErrInvalidCredentials
	}

	quota := entry.Quota
	quota.TenantTokensPerDay = tenantBudget
	return &AuthResult{
		TenantID:          entry.Owner,
		KeyID:             entry.ID,
		KeyPreview:        entry.KeyPreview,
		AllowedModels:     entry.AllowedModels,
		RoutingStrategies: entry.RoutingStrategies,
		ScopeMax:          entry.ScopeMax,
		HomeCountry:       entry.HomeCountry,
		Reservation:       entry.Reservation,
		ExternalFallback:  entry.ExternalFallback,
		QuotaLimits:       quota,
	}, nil
}

// normalizeAndValidateKeyEntry lowercases KeyHash, then checks required fields
// and hex format. Mutates the entry in place. Returns a descriptive error if any
// field is invalid. SHA-256 hashes are case-insensitive — accepting uppercase
// avoids spurious 400s when callers use stdlib formatters that emit uppercase.
// ValidateDynamicKeyEntry reports whether the registry would accept e
// (Upsert, ReplaceAll), without changing anything: the admin handlers check
// each entry of a push with it, so a refused push names the entry at fault.
func ValidateDynamicKeyEntry(e DynamicKeyEntry) error {
	return normalizeAndValidateKeyEntry(&e)
}

func normalizeAndValidateKeyEntry(e *DynamicKeyEntry) error {
	if e.ID == "" {
		return fmt.Errorf("auth: key entry: id must not be empty")
	}
	label := fmt.Sprintf("key entry %q", e.ID)
	if err := validateKeyID(label, "id", e.ID); err != nil {
		return err
	}
	hash, err := normalizeKeyHash(label, e.KeyHash)
	if err != nil {
		return err
	}
	e.KeyHash = hash
	if e.Owner == "" {
		return fmt.Errorf("auth: key entry %q: owner must not be empty", e.ID)
	}
	if err := validateOwner(label, "owner", e.Owner); err != nil {
		return err
	}
	if e.Name == "" {
		return fmt.Errorf("auth: key entry %q: name must not be empty", e.ID)
	}
	// The same quota bounds static keys get at load (static_key.go):
	// max_occupancy_share must be in (0, 1] (0 means unset) — above 1 one key
	// could out-reserve the whole pool — and negative per-minute buckets are
	// nonsense. Enforced here — not only in the HTTP DTO layer — so every
	// registry mutation path is covered.
	if err := validateOccupancyShare(fmt.Sprintf("key entry %q", e.ID), e.Quota.MaxOccupancyShare); err != nil {
		return err
	}
	if err := validateKeyScope(fmt.Sprintf("key entry %q", e.ID), e.ScopeMax, e.HomeCountry); err != nil {
		return err
	}
	if err := validateReservation(fmt.Sprintf("key entry %q", e.ID), e.Reservation); err != nil {
		return err
	}
	if err := validateExternalFallback(fmt.Sprintf("key entry %q", e.ID), e.ExternalFallback, e.ScopeMax); err != nil {
		return err
	}
	if e.Quota.InputTokensPerMinute < 0 || e.Quota.OutputTokensPerMinute < 0 {
		return fmt.Errorf("auth: key entry %q: input_tokens_per_minute and output_tokens_per_minute must be >= 0", e.ID)
	}
	// An empty non-nil per-model block is invalid (matching the auth.yaml
	// loader, which rejects it at load): accepting it would let a key flip
	// from per-model mode to legacy flat mode after a restart, when the
	// persisted (omitted) map comes back as nil.
	if e.Quota.PerModel != nil && len(e.Quota.PerModel) == 0 {
		return fmt.Errorf("auth: key entry %q: quota per_model must not be an empty object", e.ID)
	}
	return nil
}

// Upsert adds or updates a key entry. Rejects if version < current version.
// Equal version is accepted as a no-op replay (idempotent at-least-once delivery).
// Validates required fields and KeyHash format (same rules as StaticKeyProvider).
// With a key store wired, a failed write returns an error wrapping
// ErrNotDurable; the change is nevertheless in effect in memory.
func (r *DynamicKeyProvider) Upsert(version string, e DynamicKeyEntry) error {
	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	// The stored credential is read under the lock that applies the write,
	// so it is the one of the entry this write replaces (same owner only).
	keepStoredCredential(&e, r.byID[e.ID])
	if err := normalizeAndValidateKeyEntry(&e); err != nil {
		r.mu.Unlock()
		return err
	}
	if version < r.versionForLocked(e.Owner) {
		r.mu.Unlock()
		return ErrStaleVersion
	}
	// With per-owner versions a key never changes owner in place: the new
	// owner's version says nothing about the old owner's sequence, so a stale
	// write from one tenant could otherwise take another tenant's key.
	old, existed := r.byID[e.ID]
	if existed && r.perOwner && old.Owner != e.Owner {
		r.mu.Unlock()
		return fmt.Errorf("%w: key %q is registered to another owner; delete it under that owner first", ErrOwnerMismatch, e.ID)
	}

	// Reject key_hash collisions across different IDs. Allowing two IDs to
	// share a hash desynchronizes byHash/byID: the second Upsert overwrites
	// byHash silently, and a later Delete on either ID removes the lookup
	// entry the other key relies on. Force the operator to delete the old ID
	// first. With per-owner versions a hash registered to another owner's key
	// is that owner's key: a conflict (ErrOwnerMismatch), like its ID.
	if existing, ok := r.byHash[e.KeyHash]; ok && existing.ID != e.ID {
		r.mu.Unlock()
		if r.perOwner && existing.Owner != e.Owner {
			return fmt.Errorf("%w: key_hash of key %q is registered to another owner's key", ErrOwnerMismatch, e.ID)
		}
		return fmt.Errorf("auth: key_hash already registered to id %q — delete that key before assigning the same hash to id %q", existing.ID, e.ID)
	}

	entry := &DynamicKeyEntry{
		ID:            e.ID,
		KeyHash:       e.KeyHash,
		KeyPreview:    e.KeyPreview,
		Owner:         e.Owner,
		Name:          e.Name,
		Enabled:       e.Enabled,
		ExpiresAt:     e.ExpiresAt,
		AllowedModels: e.AllowedModels,
		Quota:         e.Quota,

		RoutingStrategies: e.RoutingStrategies,
		ScopeMax:          e.ScopeMax,
		HomeCountry:       e.HomeCountry,
		Reservation:       e.Reservation,
		ExternalFallback:  e.ExternalFallback,
	}

	// Rotation (same ID, new hash) drops the previous hash mapping so it
	// stops authenticating; a move between owners (single-tenant only)
	// updates both owners' indexes.
	r.putEntryLocked(entry)
	r.refreshTenantLocked(e.Owner)
	if existed && old.Owner != e.Owner {
		r.refreshTenantLocked(old.Owner)
	}
	r.setVersionLocked(e.Owner, version)
	storeVersion := r.version // the registry-wide version; per-owner ones are written per owner, see persistLocked
	r.mu.Unlock()

	if r.onChange != nil {
		r.onChange()
	}
	persisted := *entry // entries are replaced, never mutated in place
	return r.persistLocked(false, []string{persisted.Owner}, func(s KeyStore, now time.Time) error {
		return s.Upsert(storeVersion, persisted, now)
	})
}

// Delete removes a key by ID. Rejects if version < current version.
// Equal version is accepted as a no-op replay (idempotent at-least-once delivery).
// Idempotent — returns nil even if the key does not exist. With a key store
// wired, a failed write returns an error wrapping ErrNotDurable; the
// revocation is nevertheless in effect in memory. With per-owner versions it
// returns ErrOwnerRequired: use DeleteOwned.
//
// There is no tombstone per key: a delete records the version only. An
// upsert of the same key at the SAME version is accepted (an equal version
// is a replay) and brings the key back, so the upstream key-sync service
// must never reuse one revision for a delete and an upsert of the same key.
func (r *DynamicKeyProvider) Delete(version string, keyID string) error {
	return r.deleteKey(version, "", keyID)
}

// DeleteOwned removes a key by ID on behalf of owner. The version is checked
// against owner's (with per-owner versions), and a key registered to another
// owner is refused with ErrOwnerMismatch. A key that does not exist is a
// no-op success, like Delete, and still records owner's version so a stale
// upsert cannot bring it back. Without per-owner versions the owner is only
// checked against the key's.
func (r *DynamicKeyProvider) DeleteOwned(version, owner, keyID string) error {
	if owner == "" {
		return fmt.Errorf("auth: delete: owner must not be empty")
	}
	if err := ValidateOwner(owner); err != nil {
		return err
	}
	return r.deleteKey(version, owner, keyID)
}

func (r *DynamicKeyProvider) deleteKey(version, owner, keyID string) error {
	if keyID == "" {
		return fmt.Errorf("auth: delete: keyID must not be empty")
	}
	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	if r.perOwner && owner == "" {
		r.mu.Unlock()
		return ErrOwnerRequired
	}
	if version < r.versionForLocked(owner) {
		r.mu.Unlock()
		return ErrStaleVersion
	}

	if entry, ok := r.byID[keyID]; ok {
		if owner != "" && entry.Owner != owner {
			r.mu.Unlock()
			return fmt.Errorf("%w: key %q is not registered to owner %q", ErrOwnerMismatch, keyID, owner)
		}
		r.removeEntryLocked(entry)
		r.refreshTenantLocked(entry.Owner)
	}

	r.setVersionLocked(owner, version)
	if r.perOwner {
		r.refreshConfirmedLocked()
	}
	storeVersion := r.version
	r.mu.Unlock()

	if r.onChange != nil {
		r.onChange()
	}
	return r.persistLocked(false, []string{owner}, func(s KeyStore, now time.Time) error {
		return s.Delete(storeVersion, keyID, now)
	})
}

// checkDuplicates returns an error if any two entries share the same ID or hash.
func checkDuplicates(entries []DynamicKeyEntry) error {
	seenIDs := make(map[string]int, len(entries))
	seenHashes := make(map[string]int, len(entries))
	for i, e := range entries {
		if j, ok := seenIDs[e.ID]; ok {
			return fmt.Errorf("auth: key[%d]: duplicate ID %q (first seen at index %d)", i, e.ID, j)
		}
		seenIDs[e.ID] = i
		if j, ok := seenHashes[e.KeyHash]; ok {
			return fmt.Errorf("auth: key[%d]: duplicate key_hash (first seen at index %d)", i, j)
		}
		seenHashes[e.KeyHash] = i
	}
	return nil
}

// ReplaceAll atomically swaps the entire registry. Rejects if version < current
// version; equal version is accepted as a no-op replay (idempotent at-least-once
// delivery). Works for bootstrap (r.version == "") because any non-empty version
// satisfies the strict-less check.
// Validates all entries and rejects duplicates before replacing; partial
// updates are not applied. Each entry is copied into a fresh struct so the
// registry is independent of the caller's slice.
// A successful in-memory replace marks a restored registry as confirmed by
// the upstream key-sync service. With a key store wired, a failed write
// returns an error wrapping ErrNotDurable (the replace is still in effect).
//
// With per-owner versions it returns ErrOwnerRequired: one push must not be
// able to replace every tenant's keys; use ReplaceOwner.
func (r *DynamicKeyProvider) ReplaceAll(version string, entries []DynamicKeyEntry) error {
	if r.PerOwnerVersions() {
		return ErrOwnerRequired
	}
	for i := range entries {
		r.KeepStoredCredential(&entries[i])
	}
	for i := range entries {
		if err := normalizeAndValidateKeyEntry(&entries[i]); err != nil {
			return fmt.Errorf("auth: key[%d]: %w", i, err)
		}
	}
	if err := checkDuplicates(entries); err != nil {
		return err
	}
	byHash := make(map[string]*DynamicKeyEntry, len(entries))
	byID := make(map[string]*DynamicKeyEntry, len(entries))
	for i := range entries {
		entry := &DynamicKeyEntry{
			ID:            entries[i].ID,
			KeyHash:       entries[i].KeyHash,
			KeyPreview:    entries[i].KeyPreview,
			Owner:         entries[i].Owner,
			Name:          entries[i].Name,
			Enabled:       entries[i].Enabled,
			ExpiresAt:     entries[i].ExpiresAt,
			AllowedModels: entries[i].AllowedModels,
			Quota:         entries[i].Quota,

			RoutingStrategies: entries[i].RoutingStrategies,
			ScopeMax:          entries[i].ScopeMax,
			HomeCountry:       entries[i].HomeCountry,
			Reservation:       entries[i].Reservation,
			ExternalFallback:  entries[i].ExternalFallback,
		}
		byHash[entry.KeyHash] = entry
		byID[entry.ID] = entry
	}

	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	if version < r.version {
		r.mu.Unlock()
		return ErrStaleVersion
	}
	unchanged := r.store != nil && sameEntries(r.byID, byID)
	r.byHash = byHash
	r.byID = byID
	r.rebuildTenantsLocked()
	r.version = version
	r.mu.Unlock()
	r.ks.confirmed.Store(true)

	if r.onChange != nil {
		r.onChange()
	}
	return r.persistLocked(true, nil, func(s KeyStore, now time.Time) error {
		if unchanged {
			// The periodic full re-push from key-sync usually carries the set
			// already stored: rewrite only the meta record instead of fsyncing
			// N records + N tombstones under persistMu.
			return s.Touch(version, now, now)
		}
		return r.rewriteLocked(now, now)
	})
}

// ReplaceOwner atomically swaps the keys of one owner and leaves every other
// owner's keys alone. It needs per-owner versions (SetPerOwnerVersions): the
// version is checked against owner's, and recorded as owner's. Every entry
// must belong to owner (a body entry of another owner is a malformed push);
// an entry whose ID or key_hash is registered to another owner is refused
// with ErrOwnerMismatch, so one tenant's push can never
// take or drop another tenant's key. An empty set removes all of owner's keys.
//
// A success confirms owner (OwnerConfirmed; its confirmation time is
// persisted, see KeyStoreLoadOptions.MaxAge) and counts towards the
// registry-wide confirmed state. With a key store wired only owner's changed
// records are written, with owner's own record and the meta record, in one
// transaction (a store that cannot do that, or a change too large for one
// transaction, rewrites the whole store); an unchanged set rewrites only the
// last two. Costs the size of owner's key set, not of the registry.
func (r *DynamicKeyProvider) ReplaceOwner(version, owner string, entries []DynamicKeyEntry) error {
	if !r.PerOwnerVersions() {
		return fmt.Errorf("auth: replace for one owner needs per-owner versions (multi-tenant mode); without them use the full replace")
	}
	if owner == "" {
		return fmt.Errorf("auth: replace: owner must not be empty")
	}
	if err := ValidateOwner(owner); err != nil {
		return err
	}
	// KeepStoredCredential reads outside the write lock, but only ever takes
	// the credential of a stored entry of the same owner: a key re-created
	// under another owner meanwhile cannot hand its credential over.
	for i := range entries {
		r.KeepStoredCredential(&entries[i])
	}
	for i := range entries {
		if err := normalizeAndValidateKeyEntry(&entries[i]); err != nil {
			return fmt.Errorf("auth: key[%d]: %w", i, err)
		}
		if entries[i].Owner != owner {
			return fmt.Errorf("auth: key[%d]: key %q has owner %q, the replace is for owner %q", i, entries[i].ID, entries[i].Owner, owner)
		}
	}
	if err := checkDuplicates(entries); err != nil {
		return err
	}

	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	if version < r.versionForLocked(owner) {
		r.mu.Unlock()
		return ErrStaleVersion
	}
	for i := range entries {
		e := &entries[i]
		if cur, ok := r.byID[e.ID]; ok && cur.Owner != owner {
			r.mu.Unlock()
			return fmt.Errorf("auth: key[%d]: %w: id %q is registered to another owner", i, ErrOwnerMismatch, e.ID)
		}
		if cur, ok := r.byHash[e.KeyHash]; ok && cur.Owner != owner {
			r.mu.Unlock()
			return fmt.Errorf("auth: key[%d]: %w: key_hash of id %q is registered to another owner's key", i, ErrOwnerMismatch, e.ID)
		}
	}

	old := r.byOwner[owner] // replaced below, never mutated while iterated
	next := make(map[string]*DynamicKeyEntry, len(entries))
	for i := range entries {
		entry := entries[i] // copy: the registry is independent of the caller's slice
		next[entry.ID] = &entry
	}
	// The store change: records to delete and records to (re)write.
	var del []string
	var put []DynamicKeyEntry
	for id := range old {
		if _, ok := next[id]; !ok {
			del = append(del, id)
		}
	}
	for id, entry := range next {
		if cur, ok := old[id]; !ok || !reflect.DeepEqual(*cur, *entry) {
			put = append(put, *entry)
		}
	}
	sort.Strings(del)
	sort.Slice(put, func(i, j int) bool { return put[i].ID < put[j].ID })

	oldEntries := make([]*DynamicKeyEntry, 0, len(old))
	for _, cur := range old {
		oldEntries = append(oldEntries, cur)
	}
	for _, cur := range oldEntries {
		r.removeEntryLocked(cur)
	}
	for _, entry := range next {
		r.putEntryLocked(entry)
	}
	r.refreshTenantLocked(owner)
	r.ownerVersions[owner] = version
	r.ownerConfirmedAt[owner] = r.now().UTC()
	r.ownerConfirmed[owner] = true
	r.anyConfirmed = true
	delete(r.unconfirmedOwners, owner)
	r.refreshConfirmedLocked()
	storeVersion := r.version
	r.mu.Unlock()

	if r.onChange != nil {
		r.onChange()
	}
	return r.persistLocked(true, []string{owner}, func(s KeyStore, now time.Time) error {
		return r.applyLocked(s, storeVersion, put, del, now, now)
	})
}

// applyLocked writes an owner-scoped change to the store in one transaction:
// the changed key records (KeyStoreBatch), if any, with the staged owner
// records and the meta record. A change too large for one transaction, or a
// store without KeyStoreBatch, falls back to a full rewrite. Caller holds
// persistMu.
func (r *DynamicKeyProvider) applyLocked(s KeyStore, version string, put []DynamicKeyEntry, del []string, now, confirmedAt time.Time) error {
	err := ErrKeyStoreBatchTooLarge
	if len(put) == 0 && len(del) == 0 {
		err = s.Touch(version, now, confirmedAt)
	} else if b, ok := s.(KeyStoreBatch); ok {
		err = b.Apply(version, put, del, now, confirmedAt)
	}
	if errors.Is(err, ErrKeyStoreBatchTooLarge) {
		return r.rewriteLocked(now, confirmedAt)
	}
	return err
}

// ErrEmptyOwnerList is returned by ReconcileOwners for an empty owner list
// without allowEmpty: a push that lost its list must not remove every tenant.
var ErrEmptyOwnerList = errors.New("auth: the owner list is empty: it would remove every owner's keys (set allow_empty to do that on purpose)")

// ReconcileOwners removes the keys, the version and the confirmation state
// of every owner not in owners, the complete list of live owners upstream:
// an owner the upstream key-sync service no longer replaces (deleted
// upstream, a lost delete) would otherwise keep its keys forever. It needs
// per-owner versions. An empty list is refused with ErrEmptyOwnerList unless
// allowEmpty is set. Returns the removed owners with the number of keys each
// had (an owner with a version but no key counts 0). With a key store wired
// the removal is persisted like any write (ErrNotDurable on failure).
//
// An owner removed here that is pushed again starts from version "".
func (r *DynamicKeyProvider) ReconcileOwners(owners []string, allowEmpty bool) (map[string]int, error) {
	if !r.PerOwnerVersions() {
		return nil, fmt.Errorf("auth: reconciling owners needs per-owner versions (multi-tenant mode)")
	}
	if len(owners) == 0 && !allowEmpty {
		return nil, ErrEmptyOwnerList
	}
	live := make(map[string]struct{}, len(owners))
	for i, o := range owners {
		if o == "" {
			return nil, fmt.Errorf("auth: owners[%d]: owner must not be empty", i)
		}
		if err := ValidateOwner(o); err != nil {
			return nil, fmt.Errorf("auth: owners[%d]: %w", i, err)
		}
		live[o] = struct{}{}
	}

	unlock := r.lockPersist()
	defer unlock()
	r.mu.Lock()
	removed := make(map[string]int)
	for o, ids := range r.byOwner {
		if _, ok := live[o]; !ok {
			removed[o] = len(ids)
		}
	}
	// Owners with state but no key left (every key deleted) are pruned too.
	stateOnly := func(o string) {
		if _, ok := live[o]; ok {
			return
		}
		if _, seen := removed[o]; !seen {
			removed[o] = 0
		}
	}
	for o := range r.ownerVersions {
		stateOnly(o)
	}
	for o := range r.ownerConfirmedAt {
		stateOnly(o)
	}
	if len(removed) == 0 {
		r.mu.Unlock()
		return removed, nil
	}
	var del []string
	for o := range removed {
		for id, entry := range r.byOwner[o] {
			del = append(del, id)
			r.removeEntryLocked(entry)
		}
		delete(r.tenants, o)
		delete(r.ownerVersions, o)
		delete(r.ownerConfirmedAt, o)
		delete(r.ownerConfirmed, o)
		delete(r.unconfirmedOwners, o)
	}
	sort.Strings(del)
	r.refreshConfirmedLocked()
	storeVersion := r.version
	r.mu.Unlock()

	if r.onChange != nil {
		r.onChange()
	}
	gone := make([]string, 0, len(removed))
	for o := range removed {
		gone = append(gone, o)
	}
	return removed, r.persistLocked(false, gone, func(s KeyStore, now time.Time) error {
		return r.applyLocked(s, storeVersion, nil, del, now, time.Time{})
	})
}

// VersionOf returns owner's last applied version and its key count (per-owner
// versions; without them the version is the registry's).
func (r *DynamicKeyProvider) VersionOf(owner string) (string, int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.versionForLocked(owner), len(r.byOwner[owner])
}

// sameEntries reports whether two registries hold identical entries.
func sameEntries(a, b map[string]*DynamicKeyEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for id, x := range a {
		y, ok := b[id]
		if !ok || !reflect.DeepEqual(*x, *y) {
			return false
		}
	}
	return true
}

// Version returns the current registry version string and key count.
func (r *DynamicKeyProvider) Version() (string, int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.version, len(r.byID)
}

// ListKeys returns all active key entries without key hashes (for operator
// visibility and drift detection). The returned slice is a copy — safe to
// iterate without holding the lock.
func (r *DynamicKeyProvider) ListKeys() []DynamicKeyEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entries := make([]DynamicKeyEntry, 0, len(r.byID))
	for _, e := range r.byID {
		entry := *e
		entry.KeyHash = "" // never expose hashes
		entries = append(entries, entry)
	}
	return entries
}

// GetKey returns a single key entry by ID without the key hash.
// Returns zero value and false if not found.
func (r *DynamicKeyProvider) GetKey(keyID string) (DynamicKeyEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.byID[keyID]
	if !ok {
		return DynamicKeyEntry{}, false
	}
	entry := *e
	entry.KeyHash = "" // never expose hash
	return entry, true
}

// Tenants returns every tenant's total ceiling: the limits of its keys
// summed (see tenantCeilings). Used by the router to pre-populate the
// per-tenant Prometheus quota gauges so the Grafana $tenant_id variable is
// populated within the first scrape; re-published on every registry change.
// Mirrors StaticKeyProvider.Tenants(). Enforcement is per key and never
// reads this. Iterates byID in sorted order so the result is deterministic.
func (r *DynamicKeyProvider) Tenants() map[string]QuotaLimits {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := make([]string, 0, len(r.byID))
	for id := range r.byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	byTenant := make(map[string][]QuotaLimits)
	for _, id := range ids {
		e := r.byID[id]
		byTenant[e.Owner] = append(byTenant[e.Owner], e.Quota)
	}
	out := make(map[string]QuotaLimits, len(byTenant))
	for tenant, keys := range byTenant {
		out[tenant] = tenantCeilings(keys)
	}
	return out
}

// KeepStoredCredential gives e the provider credential stored for its key ID
// when e's external fallback names the same provider and leaves api_key out,
// or sends back the preview a read returned: a read-modify-write of a key
// keeps the credential reads never show. Upsert and ReplaceAll apply it; the
// admin API applies it before its own validation.
//
// Only the credential of a stored entry of the same owner is kept: a key ID
// re-created under another owner never inherits the previous owner's
// provider credential.
func (r *DynamicKeyProvider) KeepStoredCredential(e *DynamicKeyEntry) {
	r.mu.RLock()
	stored := r.byID[e.ID]
	r.mu.RUnlock()
	keepStoredCredential(e, stored)
}
