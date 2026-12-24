// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"hivenet_router/internal/diskkv"

	"golang.org/x/crypto/hkdf"
)

// On-disk layout of the dedicated key-store BadgerDB (its own directory,
// --key-store-path — never the history diskDB, so --reset-disk-db and
// --reset-key-store each wipe only their own data):
//
//	keyStore:v1:meta                     → MAC ‖ JSON keyStoreMeta
//	keyStore:v1:g<gen>:key:<id>          → MAC ‖ JSON keyStoreEntry
//
// One record per key keeps Upsert/Delete O(1) in registry size: a single
// small transaction writes that key's record plus the meta record. An
// owner-scoped change (multi-tenant replace of one owner, owner reconcile)
// is one transaction too (Apply), sized by that owner's changed keys; when it
// does not fit one transaction the provider falls back to ReplaceAll.
// ReplaceAll writes a whole new generation with a WriteBatch (not bounded by badger's
// per-transaction size limit), flips meta.gen to it in one transaction, then
// deletes the previous generation. A crash before the flip leaves meta on the
// previous generation; orphaned generations are removed on the next Load.
//
// Every value is prefixed with an HMAC-SHA256 over (record key ‖ 0x00 ‖
// payload), keyed by a secret derived from the router's JWT secret. Binding
// the record key into the MAC stops a valid record from being moved to
// another ID or generation.
const (
	keyStoreKeyPrefix = "keyStore:v1:"
	keyStoreMetaKey   = keyStoreKeyPrefix + "meta"
	keyStoreGenPrefix = keyStoreKeyPrefix + "g"
	// keyStoreOwnerPrefix holds the owner records ("o<gen>:<owner>"), outside
	// the generation prefix so an older router leaves them alone.
	keyStoreOwnerPrefix = keyStoreKeyPrefix + "o"
)

// keyStoreSchema is the on-disk schema version (meta.schema). Load reports any
// other version as unusable and the provider discards and rewrites the store:
// the persisted registry is a warm-start cache of the upstream key-sync
// service, so an older snapshot (after an upgrade) or a newer one (after a
// release rollback) costs one cold start, never an outage. Bump it on any
// shape change.
const keyStoreSchema = 3

// keyStoreHMACSalt / Info domain-separate the record MAC key derived from the
// router-only key-store secret (--key-store-secret-file /
// HIVENET_ROUTER_KEY_STORE_SECRET). It is deliberately NOT the JWT secret:
// that one is also held by every agent.
const (
	keyStoreHMACSalt = "hivenet-router-keystore-hmac-v1"
	keyStoreHMACInfo = "hmac-sha256"
	// keyStoreSealInfo derives, from the same secret, the AES-256-GCM key
	// that encrypts the credentials a record holds (a key's BYOK provider
	// key): the MAC proves a record was written by a router, the encryption
	// keeps the credential unreadable on disk.
	keyStoreSealInfo = "aes-256-gcm credentials"
)

// keyStoreMeta is the on-disk shape of the meta record.
type keyStoreMeta struct {
	Schema  int       `json:"schema"`
	Gen     uint64    `json:"gen"`      // generation holding the live key records
	Version string    `json:"version"`  // registry version (from upstream key-sync)
	SavedAt time.Time `json:"saved_at"` // time of the last successful write
	// ConfirmedAt is the time of the last full replace from the upstream
	// key-sync service (zero = never). Incremental writes keep it, so the
	// max age can be applied to the older of SavedAt and ConfirmedAt.
	ConfirmedAt time.Time `json:"confirmed_at"`
	// PerOwner marks a registry that keeps one version per owner
	// (multi-tenant); each owner's state is in its own record
	// (keyStoreOwner). Omitted on a single-tenant router, so its store reads
	// and writes the same bytes as before the field existed; an older router
	// ignores it (additive field, no schema bump).
	PerOwner bool `json:"per_owner,omitempty"`
	// Complete marks a registry that held every key when it was written
	// (OwnerState.Complete). Absent means it did not, or that an older
	// router, which does not track it, wrote the record last.
	Complete bool `json:"complete,omitempty"`
}

// keyStoreOwner is the on-disk shape of an owner record: one per owner of a
// per-owner registry, written in the transaction that changes the owner, so
// a write costs the same however many owners the router serves.
type keyStoreOwner struct {
	Owner       string    `json:"owner"`
	Version     string    `json:"version"`      // last version applied
	ConfirmedAt time.Time `json:"confirmed_at"` // last replace from key-sync (zero = never)
}

// keyStoreEntry is the explicit on-disk shape of a registry entry. The wire
// format is pinned by these tags — NOT by Go field names — so renaming a
// field in DynamicKeyEntry cannot silently zero persisted data on Unmarshal
// (the dynamic entry type has no JSON tags of its own; the admin HTTP API
// uses its own DTO).
type keyStoreEntry struct {
	ID            string        `json:"id"`
	KeyHash       string        `json:"key_hash"`
	KeyPreview    string        `json:"key_preview"`
	Owner         string        `json:"owner"`
	Name          string        `json:"name"`
	Enabled       bool          `json:"enabled"`
	ExpiresAt     *time.Time    `json:"expires_at"` // RFC3339; null = never
	AllowedModels []string      `json:"allowed_models"`
	Quota         keyStoreQuota `json:"quota"`
	// RoutingStrategies is omitted when empty, so a snapshot written before
	// the field existed reads back the same.
	RoutingStrategies []string `json:"routing_strategies,omitempty"`
	ScopeMax          string   `json:"scope_max,omitempty"`
	HomeCountry       string   `json:"home_country,omitempty"`
	Reservation       string   `json:"reservation,omitempty"`
	// ExternalFallback holds the key's BYOK provider account, its credential
	// encrypted (never written in clear).
	ExternalFallback *keyStoreFallback `json:"external_fallback,omitempty"`
}

// keyStoreFallback is ExternalFallback on disk: APIKeySealed is the
// credential encrypted with AES-256-GCM (nonce || ciphertext, base64), the
// record ID as additional data so a sealed credential cannot move to
// another key.
type keyStoreFallback struct {
	Provider     string `json:"provider"`
	Model        string `json:"model"`
	APIKeySealed string `json:"api_key_sealed"`
}

// keyStoreQuota / keyStorePerModel mirror auth.QuotaLimits /
// auth.PerModelQuotaLimits with an explicit wire shape.
type keyStoreQuota struct {
	RequestsPerMinute     int                         `json:"requests_per_minute"`
	TokensPerDay          int                         `json:"tokens_per_day"`
	InputTokensPerMinute  int                         `json:"input_tokens_per_minute"`
	OutputTokensPerMinute int                         `json:"output_tokens_per_minute"`
	MaxOccupancyShare     float64                     `json:"max_occupancy_share"`
	PerModel              map[string]keyStorePerModel `json:"per_model,omitempty"`
	TenantTokensPerDay    int                         `json:"tenant_tokens_per_day,omitempty"`

	// ServerlessLimitFactor is omitted when unset, so a record without a
	// factor is byte-for-byte what earlier versions wrote. An earlier
	// version reading a record with one ignores the field (it verifies the
	// record's MAC over the bytes, then decodes): the key works with a
	// factor of 1 there, and a write by that version drops the factor.
	ServerlessLimitFactor float64 `json:"serverless_limit_factor,omitempty"`
}

type keyStorePerModel struct {
	RequestsPerMinutePerReplica int `json:"requests_per_minute_per_replica"`
	TokensPerDay                int `json:"tokens_per_day"`
}

// errRecordIntegrity marks a record whose MAC does not verify.
var errRecordIntegrity = errors.New("integrity check failed")

// BadgerKeyStore is the KeyStore backend that persists the dynamic key
// registry into a dedicated BadgerDB. It is wired when config
// KeyStoreBackend = "badger" (--key-store / HIVENET_ROUTER_KEY_STORE).
//
// Only key hashes (SHA-256 of the raw bearer) plus metadata are written to
// disk — raw bearer tokens are never persisted. The DB is opened with
// SyncWrites, so every acknowledged write (revocations included) survives a
// node crash or power loss.
type BadgerKeyStore struct {
	kv     diskkv.Store
	macKey []byte
	// sealKey encrypts the credentials inside a record (AES-256-GCM).
	sealKey []byte

	mu          sync.Mutex // guards gen/confirmedAt/owners; callers are already serialized, this is belt-and-braces
	gen         uint64     // live generation (0 = nothing written yet)
	confirmedAt time.Time  // meta.ConfirmedAt of the live generation
	// owners is the per-owner state staged for the next write (see
	// OwnerVersionStore); zero without per-owner versions.
	owners OwnerState
}

// SetOwnerState implements OwnerVersionStore. The store takes ownership of
// st's maps.
func (b *BadgerKeyStore) SetOwnerState(st OwnerState) {
	b.mu.Lock()
	b.owners = st
	b.mu.Unlock()
}

// DeriveKeyStoreMACKey derives the record-MAC key from the router-only
// key-store secret via HKDF-SHA256 (same pattern as DeriveGRPCCredentials).
func DeriveKeyStoreMACKey(secret []byte) ([]byte, error) {
	if len(secret) == 0 {
		return nil, fmt.Errorf("key store: empty MAC secret")
	}
	key := make([]byte, sha256.Size)
	if _, err := io.ReadFull(hkdf.New(sha256.New, secret, []byte(keyStoreHMACSalt), []byte(keyStoreHMACInfo)), key); err != nil {
		return nil, fmt.Errorf("key store: derive MAC key: %w", err)
	}
	return key, nil
}

// OpenBadgerKeyStore opens (creating if needed) the key-store DB at path.
// The directory is created with mode 0700 and tightened to 0700 if it
// already exists. secret is the router-only key-store secret (the MAC key is
// derived from it; see DeriveKeyStoreMACKey).
func OpenBadgerKeyStore(path string, secret []byte) (*BadgerKeyStore, error) {
	return OpenBadgerKeyStoreVia(path, secret, func(p string) (diskkv.Store, error) {
		return diskkv.OpenLocal(diskkv.LocalOptions{Path: p, SyncWrites: true})
	})
}

// OpenBadgerKeyStoreVia is OpenBadgerKeyStore with the database opened by
// open, which must return a store with synchronous writes (acknowledged
// revocations have to survive a crash). The router passes an opener that runs
// the database in a helper process, so a stalled volume cannot stall the
// router. The key store owns the returned store and closes it in Close.
func OpenBadgerKeyStoreVia(path string, secret []byte, open func(path string) (diskkv.Store, error)) (*BadgerKeyStore, error) {
	// Reject a bad secret before touching the disk.
	if _, err := DeriveKeyStoreMACKey(secret); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, fmt.Errorf("key store: create %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return nil, fmt.Errorf("key store: chmod %s: %w", path, err)
	}
	kv, err := open(path)
	if err != nil {
		return nil, fmt.Errorf("key store: open %s: %w", path, err)
	}
	ks, err := OpenBadgerKeyStoreWithDisk(kv, secret)
	if err != nil {
		kv.Close() //nolint:errcheck
		return nil, err
	}
	return ks, nil
}

// OpenBadgerKeyStoreWithDisk builds the key store on kv, which must be opened
// with synchronous writes (acknowledged revocations have to survive a crash).
// The key store owns kv and closes it in Close. The router passes a
// diskkv.Remote so the database runs in a helper process and a stalled volume
// cannot stall the router.
func OpenBadgerKeyStoreWithDisk(kv diskkv.Store, secret []byte) (*BadgerKeyStore, error) {
	macKey, err := DeriveKeyStoreMACKey(secret)
	if err != nil {
		return nil, err
	}
	sealKey := make([]byte, 32)
	if _, err := io.ReadFull(hkdf.New(sha256.New, secret, []byte(keyStoreHMACSalt), []byte(keyStoreSealInfo)), sealKey); err != nil {
		return nil, fmt.Errorf("key store: derive seal key: %w", err)
	}
	return &BadgerKeyStore{kv: kv, macKey: macKey, sealKey: sealKey}, nil
}

// Close implements KeyStore.
func (b *BadgerKeyStore) Close() error { return b.kv.Close() }

func genPrefix(gen uint64) string { return fmt.Sprintf("%s%016x:key:", keyStoreGenPrefix, gen) }

func ownerPrefix(gen uint64) string { return fmt.Sprintf("%s%016x:", keyStoreOwnerPrefix, gen) }

func ownerKey(gen uint64, owner string) []byte { return []byte(ownerPrefix(gen) + owner) }

func recordKey(gen uint64, id string) []byte { return []byte(genPrefix(gen) + id) }

// seal returns MAC ‖ payload for the given record key.
func (b *BadgerKeyStore) seal(key, payload []byte) []byte {
	m := hmac.New(sha256.New, b.macKey)
	m.Write(key)
	m.Write([]byte{0})
	m.Write(payload)
	return append(m.Sum(nil), payload...)
}

// open verifies MAC ‖ payload for the given record key and returns payload.
func (b *BadgerKeyStore) open(key, val []byte) ([]byte, error) {
	if len(val) < sha256.Size {
		return nil, fmt.Errorf("%w: record too short", errRecordIntegrity)
	}
	mac, payload := val[:sha256.Size], val[sha256.Size:]
	m := hmac.New(sha256.New, b.macKey)
	m.Write(key)
	m.Write([]byte{0})
	m.Write(payload)
	if !hmac.Equal(mac, m.Sum(nil)) {
		return nil, errRecordIntegrity
	}
	return payload, nil
}

func (b *BadgerKeyStore) metaFor(gen uint64, version string, savedAt, confirmedAt time.Time) keyStoreMeta {
	return keyStoreMeta{
		Schema: keyStoreSchema, Gen: gen, Version: version, SavedAt: savedAt.UTC(), ConfirmedAt: confirmedAt.UTC(),
		PerOwner: b.owners.PerOwner, Complete: b.owners.Complete,
	}
}

func (b *BadgerKeyStore) sealMeta(meta keyStoreMeta) ([]byte, error) {
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("key store: encode meta: %w", err)
	}
	return b.seal([]byte(keyStoreMetaKey), raw), nil
}

func (b *BadgerKeyStore) sealEntry(gen uint64, e DynamicKeyEntry) ([]byte, []byte, error) {
	w, err := entryToWire(e, b.sealKey)
	if err != nil {
		return nil, nil, fmt.Errorf("key store: encode key %q: %w", e.ID, err)
	}
	raw, err := json.Marshal(w)
	if err != nil {
		return nil, nil, fmt.Errorf("key store: encode key %q: %w", e.ID, err)
	}
	k := recordKey(gen, e.ID)
	return k, b.seal(k, raw), nil
}

// ownerOps returns the writes that record the staged per-owner state in
// generation gen. Caller holds b.mu.
func (b *BadgerKeyStore) ownerOps(gen uint64) ([]diskkv.Op, error) {
	if !b.owners.PerOwner {
		return nil, nil
	}
	ops := make([]diskkv.Op, 0, len(b.owners.Versions)+len(b.owners.Removed))
	for o, v := range b.owners.Versions {
		raw, err := json.Marshal(keyStoreOwner{Owner: o, Version: v, ConfirmedAt: b.owners.ConfirmedAt[o].UTC()})
		if err != nil {
			return nil, fmt.Errorf("key store: encode owner %q: %w", o, err)
		}
		k := ownerKey(gen, o)
		ops = append(ops, diskkv.Op{Key: k, Value: b.seal(k, raw)})
	}
	for _, o := range b.owners.Removed {
		ops = append(ops, diskkv.Op{Key: ownerKey(gen, o), Delete: true})
	}
	return ops, nil
}

// commitLocked applies ops to the live generation in one transaction with
// the staged owner records and the meta record. A zero confirmedAt keeps the
// stored one. ErrKeyStoreBatchTooLarge means nothing was written.
func (b *BadgerKeyStore) commitLocked(version string, ops []diskkv.Op, savedAt, confirmedAt time.Time) error {
	conf := b.confirmedAt
	if !confirmedAt.IsZero() {
		conf = confirmedAt
	}
	owners, err := b.ownerOps(b.gen)
	if err != nil {
		return err
	}
	mv, err := b.sealMeta(b.metaFor(b.gen, version, savedAt, conf))
	if err != nil {
		return err
	}
	ops = append(append(ops, owners...), diskkv.Op{Key: []byte(keyStoreMetaKey), Value: mv})
	if err := b.kv.Apply(context.Background(), ops, true); err != nil {
		if errors.Is(err, diskkv.ErrTooLarge) {
			return ErrKeyStoreBatchTooLarge
		}
		return err
	}
	b.confirmedAt = conf
	return nil
}

// loadOwners reads the owner records of the live generation. Every other
// owner record (another generation's, one that does not verify, any of them
// when the meta record is not per-owner) is returned in drop.
func (b *BadgerKeyStore) loadOwners(ctx context.Context, gen uint64, perOwner bool) (st OwnerState, drop [][]byte, err error) {
	st.PerOwner = perOwner
	if perOwner {
		st.Versions, st.ConfirmedAt = make(map[string]string), make(map[string]time.Time)
	}
	records, err := b.kv.Scan(ctx, []byte(keyStoreOwnerPrefix), false)
	if err != nil {
		return st, nil, fmt.Errorf("key store: read owner records: %w", err)
	}
	live := []byte(ownerPrefix(gen))
	for _, rec := range records {
		var w keyStoreOwner
		ok := perOwner && bytes.HasPrefix(rec.Key, live)
		if ok {
			payload, err := b.open(rec.Key, rec.Value)
			ok = err == nil && json.Unmarshal(payload, &w) == nil && w.Owner == string(rec.Key[len(live):])
		}
		if !ok {
			drop = append(drop, rec.Key)
			continue
		}
		st.Versions[w.Owner] = w.Version
		if !w.ConfirmedAt.IsZero() {
			st.ConfirmedAt[w.Owner] = w.ConfirmedAt
		}
	}
	return st, drop, nil
}

// errNoOwnerRecord marks a key of a per-owner snapshot whose owner has no
// valid owner record: without the owner's version and confirmation time a
// stale push could not be told from a new one, so the key is not restored.
var errNoOwnerRecord = errors.New("its owner has no valid owner record")

// Load implements KeyStore. A fresh store returns (nil, nil). Only a read
// error from the DB itself is returned as an error. A meta record that fails
// its MAC, does not decode, or carries another schema version is reported in
// Unusable (the caller discards and rewrites the store). Individual key
// records are decoded independently: one that fails its MAC or JSON decode
// is returned with Err set. Generations other than the live one (left behind
// by an interrupted ReplaceAll) are deleted; a failure there is reported in
// CleanupErr, not as an error (leftovers are harmless and retried next time).
func (b *BadgerKeyStore) Load() (*PersistedRegistry, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	var (
		out      *PersistedRegistry
		orphans  [][]byte
		metaRead bool
	)
	ctx := context.Background()
	err := func() error {
		val, err := b.kv.Get(ctx, []byte(keyStoreMetaKey))
		if errors.Is(err, diskkv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("key store: read meta: %w", err)
		}
		metaRead = true
		// Nothing in an unusable meta record is trusted, its generation
		// included. Restart the counter: the next write clears the
		// generation it targets, and records in any other generation can
		// never become live without a validly sealed meta pointing at them
		// (the next usable Load deletes them as orphans).
		unusable := func(reason string) error {
			b.gen, b.confirmedAt = 0, time.Time{}
			out = &PersistedRegistry{Unusable: reason}
			return nil
		}
		payload, macErr := b.open([]byte(keyStoreMetaKey), val)
		if macErr != nil {
			return unusable("integrity check on the meta record failed (key-store secret changed, or the store was modified outside the router)")
		}
		var meta keyStoreMeta
		if err := json.Unmarshal(payload, &meta); err != nil {
			return unusable(fmt.Sprintf("corrupt meta record: %v", err))
		}
		if meta.Schema != keyStoreSchema {
			if meta.Schema > keyStoreSchema {
				return unusable(fmt.Sprintf("snapshot schema %d is newer than this router's %d (release rollback?)", meta.Schema, keyStoreSchema))
			}
			return unusable(fmt.Sprintf("snapshot schema %d is older than this router's %d", meta.Schema, keyStoreSchema))
		}
		owners, dropOwners, err := b.loadOwners(ctx, meta.Gen, meta.PerOwner)
		if err != nil {
			return err
		}
		owners.Complete = meta.Complete
		orphans = append(orphans, dropOwners...)
		b.gen, b.confirmedAt = meta.Gen, meta.ConfirmedAt
		b.owners = OwnerState{PerOwner: meta.PerOwner, Complete: meta.Complete} // no owner staged
		out = &PersistedRegistry{Version: meta.Version, Owners: owners, SavedAt: meta.SavedAt, ConfirmedAt: meta.ConfirmedAt}

		live := []byte(genPrefix(meta.Gen))
		records, err := b.kv.Scan(ctx, []byte(keyStoreGenPrefix), false)
		if err != nil {
			return fmt.Errorf("key store: read records: %w", err)
		}
		for _, rec := range records {
			k, v := rec.Key, rec.Value
			if !bytes.HasPrefix(k, live) {
				orphans = append(orphans, k)
				continue
			}
			id := string(k[len(live):])
			pk := PersistedKey{ID: id}
			payload, err := b.open(k, v)
			if err != nil {
				pk.Err = err
				out.Keys = append(out.Keys, pk)
				continue
			}
			var w keyStoreEntry
			if err := json.Unmarshal(payload, &w); err != nil {
				pk.Err = fmt.Errorf("corrupt record: %w", err)
				out.Keys = append(out.Keys, pk)
				continue
			}
			if w.ID != id {
				pk.Err = fmt.Errorf("record id %q does not match its key", w.ID)
				out.Keys = append(out.Keys, pk)
				continue
			}
			entry, err := wireToEntry(w, b.sealKey)
			if err != nil {
				pk.Err = err
				out.Keys = append(out.Keys, pk)
				continue
			}
			if _, ok := owners.Versions[entry.Owner]; owners.PerOwner && !ok {
				pk.Err = errNoOwnerRecord
				out.Keys = append(out.Keys, pk)
				continue
			}
			pk.Entry = entry
			out.Keys = append(out.Keys, pk)
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}
	if !metaRead {
		return nil, nil
	}
	if out.Unusable != "" {
		return out, nil
	}
	if len(orphans) > 0 {
		if err := b.deleteKeys(orphans); err != nil {
			out.CleanupErr = fmt.Errorf("key store: remove %d orphaned record(s): %w", len(orphans), err)
		}
	}
	return out, nil
}

// Upsert implements KeyStore: one transaction writing the key's record in the
// live generation plus its owner's record and the meta record.
func (b *BadgerKeyStore) Upsert(version string, e DynamicKeyEntry, savedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gen == 0 {
		// Nothing written yet: start generation 1 the same way ReplaceAll does
		// so the meta record exists from the first write on.
		return b.writeGenerationLocked(version, []DynamicKeyEntry{e}, savedAt, time.Time{})
	}
	k, v, err := b.sealEntry(b.gen, e)
	if err != nil {
		return err
	}
	if err := b.commitLocked(version, []diskkv.Op{{Key: k, Value: v}}, savedAt, time.Time{}); err != nil {
		return fmt.Errorf("key store: write key %q: %w", e.ID, err)
	}
	return nil
}

// Delete implements KeyStore: one transaction deleting the key's record and
// updating the meta record. Deleting an absent key still advances meta.
func (b *BadgerKeyStore) Delete(version, id string, savedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gen == 0 {
		return b.writeGenerationLocked(version, nil, savedAt, time.Time{})
	}
	if err := b.commitLocked(version, []diskkv.Op{{Key: recordKey(b.gen, id), Delete: true}}, savedAt, time.Time{}); err != nil {
		return fmt.Errorf("key store: delete key %q: %w", id, err)
	}
	return nil
}

// ReplaceAll implements KeyStore: write a new generation, flip meta to it,
// then delete the previous generation. A zero confirmedAt keeps the stored one.
func (b *BadgerKeyStore) ReplaceAll(version string, entries []DynamicKeyEntry, savedAt, confirmedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.writeGenerationLocked(version, entries, savedAt, confirmedAt)
}

// Reset implements KeyStore: write an empty generation with version "" and
// no confirmation time. Unlike ReplaceAll with a zero confirmedAt, it does not
// keep the stored confirmation time.
func (b *BadgerKeyStore) Reset(savedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	prev, prevOwners := b.confirmedAt, b.owners
	b.confirmedAt, b.owners = time.Time{}, OwnerState{}
	if err := b.writeGenerationLocked("", nil, savedAt, time.Time{}); err != nil {
		b.confirmedAt, b.owners = prev, prevOwners
		return err
	}
	return nil
}

// Apply implements KeyStoreBatch: one transaction deleting del's records,
// writing put's, the staged owner records and the meta record (version, saved_at and, when non-zero,
// confirmed_at), so an owner-scoped change is all-or-nothing on disk without
// rewriting a whole generation. A change too large for one
// transaction returns ErrKeyStoreBatchTooLarge with nothing written.
func (b *BadgerKeyStore) Apply(version string, put []DynamicKeyEntry, del []string, savedAt, confirmedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gen == 0 {
		// Nothing written yet: start generation 1 with put, as Upsert does.
		return b.writeGenerationLocked(version, put, savedAt, confirmedAt)
	}
	ops := make([]diskkv.Op, 0, len(del)+len(put)+2)
	for _, id := range del {
		ops = append(ops, diskkv.Op{Key: recordKey(b.gen, id), Delete: true})
	}
	for _, e := range put {
		k, v, err := b.sealEntry(b.gen, e)
		if err != nil {
			return err
		}
		ops = append(ops, diskkv.Op{Key: k, Value: v})
	}
	if err := b.commitLocked(version, ops, savedAt, confirmedAt); err != nil {
		return fmt.Errorf("key store: apply: %w", err)
	}
	return nil
}

// Touch implements KeyStore: rewrite only the meta record (version, saved_at
// and, when non-zero, confirmed_at) and the staged owner records. Used for a full replace whose key set
// equals what is already stored.
func (b *BadgerKeyStore) Touch(version string, savedAt, confirmedAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gen == 0 {
		return b.writeGenerationLocked(version, nil, savedAt, confirmedAt)
	}
	if err := b.commitLocked(version, nil, savedAt, confirmedAt); err != nil {
		return fmt.Errorf("key store: write meta: %w", err)
	}
	return nil
}

func (b *BadgerKeyStore) writeGenerationLocked(version string, entries []DynamicKeyEntry, savedAt, confirmedAt time.Time) error {
	oldGen, newGen := b.gen, b.gen+1
	conf := b.confirmedAt
	if !confirmedAt.IsZero() {
		conf = confirmedAt
	}

	// 0. The target generation must start empty. It normally is, but after an
	//    untrusted meta record (whose generation could not be read) b.gen may
	//    point below a generation that still holds stale records.
	if err := b.deleteGeneration(newGen); err != nil {
		return fmt.Errorf("key store: clear generation %d: %w", newGen, err)
	}

	// 1. Write the new generation. WriteBatch splits into as many
	//    transactions as needed, so a large registry cannot hit ErrTxnTooBig.
	//    Until step 2 commits these records are invisible to Load (orphans).
	ops, err := b.ownerOps(newGen)
	if err != nil {
		return err
	}
	for _, e := range entries {
		k, v, err := b.sealEntry(newGen, e)
		if err != nil {
			return err
		}
		ops = append(ops, diskkv.Op{Key: k, Value: v})
	}
	if err := b.kv.Apply(context.Background(), ops, false); err != nil {
		return fmt.Errorf("key store: write generation %d: %w", newGen, err)
	}

	// 2. Flip meta to the new generation — the single atomic commit point.
	mv, err := b.sealMeta(b.metaFor(newGen, version, savedAt, conf))
	if err != nil {
		return err
	}
	if err := b.kv.Apply(context.Background(), []diskkv.Op{{Key: []byte(keyStoreMetaKey), Value: mv}}, true); err != nil {
		return fmt.Errorf("key store: commit generation %d: %w", newGen, err)
	}
	b.gen, b.confirmedAt = newGen, conf

	// 3. Drop the previous generation. A failure here is not a durability
	//    problem (meta already points at newGen); Load removes leftovers.
	if oldGen != 0 {
		if err := b.deleteGeneration(oldGen); err != nil {
			return fmt.Errorf("key store: generation %d committed, but removing generation %d failed: %w", newGen, oldGen, err)
		}
	}
	return nil
}

// DeleteRecords implements KeyStore: remove the given IDs' records from the
// live generation (used to drop entries skipped at load). Meta is untouched.
func (b *BadgerKeyStore) DeleteRecords(ids []string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gen == 0 || len(ids) == 0 {
		return nil
	}
	keys := make([][]byte, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, recordKey(b.gen, id))
	}
	return b.deleteKeys(keys)
}

// deleteGeneration removes gen's key records and owner records.
func (b *BadgerKeyStore) deleteGeneration(gen uint64) error {
	if err := b.deletePrefix([]byte(genPrefix(gen))); err != nil {
		return err
	}
	return b.deletePrefix([]byte(ownerPrefix(gen)))
}

func (b *BadgerKeyStore) deletePrefix(prefix []byte) error {
	records, err := b.kv.Scan(context.Background(), prefix, true)
	if err != nil {
		return err
	}
	keys := make([][]byte, 0, len(records))
	for _, rec := range records {
		keys = append(keys, rec.Key)
	}
	return b.deleteKeys(keys)
}

func (b *BadgerKeyStore) deleteKeys(keys [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	ops := make([]diskkv.Op, 0, len(keys))
	for _, k := range keys {
		ops = append(ops, diskkv.Op{Key: k, Delete: true})
	}
	return b.kv.Apply(context.Background(), ops, false)
}

// entryToWire maps a registry entry to its explicit on-disk shape.
func entryToWire(e DynamicKeyEntry, sealKey []byte) (keyStoreEntry, error) {
	q := e.Quota
	wq := keyStoreQuota{
		RequestsPerMinute:     q.RequestsPerMinute,
		TokensPerDay:          q.TokensPerDay,
		InputTokensPerMinute:  q.InputTokensPerMinute,
		OutputTokensPerMinute: q.OutputTokensPerMinute,
		MaxOccupancyShare:     q.MaxOccupancyShare,
		ServerlessLimitFactor: q.ServerlessLimitFactor,
		TenantTokensPerDay:    q.TenantTokensPerDay,
	}
	if len(q.PerModel) > 0 {
		wq.PerModel = make(map[string]keyStorePerModel, len(q.PerModel))
		for model, pm := range q.PerModel {
			wq.PerModel[model] = keyStorePerModel(pm)
		}
	}
	w := keyStoreEntry{
		ID:            e.ID,
		KeyHash:       e.KeyHash,
		KeyPreview:    e.KeyPreview,
		Owner:         e.Owner,
		Name:          e.Name,
		Enabled:       e.Enabled,
		ExpiresAt:     e.ExpiresAt,
		AllowedModels: e.AllowedModels,
		Quota:         wq,

		RoutingStrategies: e.RoutingStrategies,
		ScopeMax:          e.ScopeMax,
		HomeCountry:       e.HomeCountry,
		Reservation:       e.Reservation,
	}
	if fb := e.ExternalFallback; fb != nil {
		sealed, err := sealCredential(sealKey, e.ID, fb.APIKey.Reveal())
		if err != nil {
			return keyStoreEntry{}, err
		}
		w.ExternalFallback = &keyStoreFallback{Provider: fb.Provider, Model: fb.Model, APIKeySealed: sealed}
	}
	return w, nil
}

// wireToEntry maps the on-disk shape back to a registry entry.
func wireToEntry(w keyStoreEntry, sealKey []byte) (DynamicKeyEntry, error) {
	q := QuotaLimits{
		RequestsPerMinute:     w.Quota.RequestsPerMinute,
		TokensPerDay:          w.Quota.TokensPerDay,
		InputTokensPerMinute:  w.Quota.InputTokensPerMinute,
		OutputTokensPerMinute: w.Quota.OutputTokensPerMinute,
		MaxOccupancyShare:     w.Quota.MaxOccupancyShare,
		ServerlessLimitFactor: w.Quota.ServerlessLimitFactor,
		TenantTokensPerDay:    w.Quota.TenantTokensPerDay,
	}
	if len(w.Quota.PerModel) > 0 {
		q.PerModel = make(map[string]PerModelQuotaLimits, len(w.Quota.PerModel))
		for model, pm := range w.Quota.PerModel {
			q.PerModel[model] = PerModelQuotaLimits(pm)
		}
	}
	e := DynamicKeyEntry{
		ID:            w.ID,
		KeyHash:       w.KeyHash,
		KeyPreview:    w.KeyPreview,
		Owner:         w.Owner,
		Name:          w.Name,
		Enabled:       w.Enabled,
		ExpiresAt:     w.ExpiresAt,
		AllowedModels: w.AllowedModels,
		Quota:         q,

		RoutingStrategies: w.RoutingStrategies,
		ScopeMax:          w.ScopeMax,
		HomeCountry:       w.HomeCountry,
		Reservation:       w.Reservation,
	}
	if fb := w.ExternalFallback; fb != nil {
		key, err := openCredential(sealKey, w.ID, fb.APIKeySealed)
		if err != nil {
			return DynamicKeyEntry{}, err
		}
		e.ExternalFallback = &ExternalFallback{Provider: fb.Provider, Model: fb.Model, APIKey: NewSecret(key)}
	}
	return e, nil
}

// sealCredential encrypts a credential with AES-256-GCM; the record ID is
// the additional data.
func sealCredential(key []byte, id, plain string) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("key store: seal credential: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("key store: seal credential: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("key store: seal credential: %w", err)
	}
	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, []byte(plain), []byte(id))), nil
}

// openCredential decrypts a credential sealed by sealCredential for id.
func openCredential(key []byte, id, sealed string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return "", fmt.Errorf("sealed credential: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("sealed credential: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("sealed credential: %w", err)
	}
	if len(raw) < gcm.NonceSize() {
		return "", fmt.Errorf("sealed credential: too short")
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], []byte(id))
	if err != nil {
		return "", fmt.Errorf("sealed credential does not open: %w", err)
	}
	return string(plain), nil
}
