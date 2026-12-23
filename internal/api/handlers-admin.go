// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/policy"
	"hivenet_router/internal/storage"

	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
)

// errDynamicNotActive is returned when dynamic key registry endpoints are called
// but the registry is not configured (HIVENET_ROUTER_AUTH_MODE != dynamic).
const errDynamicNotActive = "dynamic key registry not active"

// ListRoutingTable handles GET /admin/routing-table.
// Returns a full snapshot of the routing table — live agent state merged with
// SRTT, success rate, and the latest engine metrics (KV cache, etc.).
// Intended for operational visibility without requiring a Grafana setup.
func (h *Handlers) ListRoutingTable(c *gin.Context) {
	agents := h.routingTable.GetRoutingTable()
	c.JSON(http.StatusOK, gin.H{
		"agents": agents,
		"total":  len(agents),
	})
}

// StorageInfo handles GET /admin/storage.
// Returns live key counts and disk usage for both BadgerDB instances.
func (h *Handlers) StorageInfo(c *gin.Context) {
	bs, ok := h.storage.(*storage.BadgerStorage)
	if !ok {
		c.JSON(http.StatusOK, gin.H{"error": "storage stats not available for this backend"})
		return
	}
	c.JSON(http.StatusOK, bs.Stats())
}

// GetPolicy handles GET /admin/policy.
// Returns the currently active routing policy as JSON.
func (h *Handlers) GetPolicy(c *gin.Context) {
	c.JSON(http.StatusOK, h.executor.GetPolicy())
}

// PutPolicy handles PUT /admin/policy.
// Accepts a YAML body, validates it, and atomically replaces the active policy.
// The change is ephemeral — on router restart the policy file on disk is loaded again.
// Returns 400 with a validation error message if the YAML is invalid or exceeds 1 MB.
func (h *Handlers) PutPolicy(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20) // 1 MB cap
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body (max 1 MB)"})
		return
	}
	p, err := policy.LoadBytes(body)
	if err == nil {
		err = h.checkPolicyKeys(p)
	}
	if err != nil {
		if h.policyReloadObserver != nil {
			h.policyReloadObserver("api", "error")
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	h.executor.SetPolicy(p)
	if h.policyReloadObserver != nil {
		h.policyReloadObserver("api", "success")
	}
	log.Infof("Routing policy updated via PUT /admin/policy")
	c.JSON(http.StatusOK, gin.H{"status": "policy updated"})
}

// SetPolicyKeyCheck sets the check a policy pushed through PUT /admin/policy
// or PUT /admin/policy/models/{name} must pass against the API keys in
// force before it replaces the active one: the same cross-config admission
// invariants a policy reload checks (a serverless key's own input bucket
// must hold one maximum-size prompt of every model it reaches). Call once
// during wiring; nil (the default) checks nothing.
func (h *Handlers) SetPolicyKeyCheck(check func([]*policy.Policy) error) { h.policyKeyCheck = check }

// checkPolicyKeys runs the policy key check on p, if one is set.
func (h *Handlers) checkPolicyKeys(p *policy.Policy) error {
	if h.policyKeyCheck == nil {
		return nil
	}
	return h.policyKeyCheck([]*policy.Policy{p})
}

// GetModelPolicies handles GET /admin/policy/models.
// Returns all named policy documents as JSON, keyed by document name.
// An empty object {} is returned when no named policies are active.
func (h *Handlers) GetModelPolicies(c *gin.Context) {
	c.JSON(http.StatusOK, h.executor.GetNamedPolicies())
}

// policyName is the policy document name in the URL (the *name catch-all),
// or false after answering 400: a name is required, and it has no empty,
// "." or ".." segment, so a name cannot read as a path that leaves
// /admin/policy/models.
func policyName(c *gin.Context) (string, bool) {
	name := strings.TrimPrefix(c.Param("name"), "/")
	if name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "policy name is required in URL"})
		return "", false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			c.JSON(http.StatusBadRequest, gin.H{"error": "policy name must not have an empty, \".\" or \"..\" segment"})
			return "", false
		}
	}
	return name, true
}

// GetModelPolicy handles GET /admin/policy/models/*name.
// The URL segment identifies the policy document name (not a model name).
// Returns 404 if no document with that name exists.
func (h *Handlers) GetModelPolicy(c *gin.Context) {
	name, ok := policyName(c)
	if !ok {
		return
	}
	p, ok := h.executor.GetNamedPolicy(name)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "no policy named: " + name})
		return
	}
	c.JSON(http.StatusOK, p)
}

// PutModelPolicy handles PUT /admin/policy/models/*name.
// The URL segment is the policy document name (analogous to a filename).
// The body is a YAML policy document; the 'models:' field inside it declares
// which model names this policy applies to — exactly as in a .yaml file on disk.
// The change is ephemeral — on router restart the policy model dir on disk is loaded.
func (h *Handlers) PutModelPolicy(c *gin.Context) {
	name, ok := policyName(c)
	if !ok {
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20) // 1 MB cap
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body (max 1 MB)"})
		return
	}
	p, err := policy.LoadModelDocBytes(body)
	if err == nil {
		err = h.checkPolicyKeys(p)
	}
	if err != nil {
		if h.policyReloadObserver != nil {
			h.policyReloadObserver("api", "error")
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if len(p.Models) == 0 {
		if h.policyReloadObserver != nil {
			h.policyReloadObserver("api", "error")
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": "policy body must include a 'models:' field with at least one model name"})
		return
	}
	if err := h.executor.SetNamedPolicy(name, p); err != nil {
		if h.policyReloadObserver != nil {
			h.policyReloadObserver("api", "error")
		}
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	if h.policyReloadObserver != nil {
		h.policyReloadObserver("api", "success")
	}
	log.Infof("Named routing policy %q updated via PUT /admin/policy/models/%s (models: %v)", name, name, p.Models)
	c.JSON(http.StatusOK, gin.H{"status": "policy updated", "name": name, "models": p.Models})
}

// ResetMetrics handles POST /admin/metrics/reset. It clears all persisted lifetime
// per-agent counters (success/failure/tokens/disconnections/SRTT) from diskDB, the
// in-memory counter state, and the matching Prometheus series — so dashboards reflect
// behaviour since the reset rather than historical totals. Typical use: run it right
// after deploying a change to observe its effect against a clean baseline.
//
// Routing-level request counters live only in memory and already reset when the router
// process restarts (e.g. on deploy). Tenant/billing counters and agent metadata are
// never touched.
func (h *Handlers) ResetMetrics(c *gin.Context) {
	if h.resetMetrics == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "metrics reset is not available (no counter store configured)"})
		return
	}
	if err := h.resetMetrics(); err != nil {
		log.Warnf("POST /admin/metrics/reset failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to reset metrics: " + err.Error()})
		return
	}
	log.Infof("Per-agent lifetime metrics reset via POST /admin/metrics/reset")
	c.JSON(http.StatusOK, gin.H{
		"status":  "metrics reset",
		"message": "per-agent lifetime counters cleared (disk, in-memory, and Prometheus series)",
	})
}

// DeleteModelPolicy handles DELETE /admin/policy/models/*name.
// Removes the named policy document; all models it served revert to the global
// policy. Returns 200 even if no document with that name existed (idempotent).
func (h *Handlers) DeleteModelPolicy(c *gin.Context) {
	name, ok := policyName(c)
	if !ok {
		return
	}
	h.executor.DeleteNamedPolicy(name)
	log.Infof("Named routing policy %q deleted via DELETE /admin/policy/models/%s", name, name)
	c.JSON(http.StatusOK, gin.H{"status": "policy deleted", "name": name})
}

// apiKeyQuota is the JSON shape for per-key quota limits accepted by the
// dynamic admin API. It aliases auth.QuotaConfig directly — the struct already
// carries matching `json:` tags, so the same type deserialises from YAML and
// JSON. The dual-tag setup keeps validation in one place (auth.QuotaConfig.
// Validate) and prevents the two formats from drifting apart silently.
type apiKeyQuota = auth.QuotaConfig

// apiKeyEntryRequest is the JSON shape for a single key entry, reused inside
// ReplaceAll. Field validation lives in auth.DynamicKeyProvider so this DTO
// only describes the wire format.
type apiKeyEntryRequest struct {
	ID            string      `json:"id"`
	KeyHash       string      `json:"key_hash"`
	KeyPreview    string      `json:"key_preview"`
	Owner         string      `json:"owner"`
	Name          string      `json:"name"`
	Enabled       bool        `json:"enabled"`
	ExpiresAt     string      `json:"expires_at"`
	AllowedModels []string    `json:"allowed_models"`
	Quota         apiKeyQuota `json:"quota"`

	// RoutingStrategies lists the ranking strategies the key may use, the
	// first its default (see auth.AuthResult). Unknown or repeated names are
	// rejected with 400.
	RoutingStrategies []string `json:"routing_strategies"`

	// ScopeMax and HomeCountry bound where the key's requests may be served
	// (see auth.AuthResult); validated by the registry.
	ScopeMax    string `json:"scope_max"`
	HomeCountry string `json:"home_country"`

	// Reservation sends the key's requests only to the agents reserved for
	// it (see auth.AuthResult); validated by the registry.
	Reservation string `json:"reservation"`

	// ExternalFallback is the client's own provider account (bring your own
	// key). api_key is write-only: reads show only its preview.
	ExternalFallback *apiKeyFallback `json:"external_fallback"`

	// MaxOccupancyShare is the key-level serverless occupancy share, matching
	// the static auth.yaml field of the same name (it sits outside quota there
	// too, because it is a fraction of the replica pool's admit budget rather
	// than a per-minute rate). Valid range (0, 1]; 0 means unset.
	MaxOccupancyShare float64 `json:"max_occupancy_share"`

	// ServerlessLimitFactor scales the per-key limits a serverless model
	// derives from its certified numbers, matching the static auth.yaml
	// field of the same name. Valid range (0, 100]; 0 means unset (1).
	ServerlessLimitFactor float64 `json:"serverless_limit_factor"`
}

// upsertAPIKeyRequest is the JSON body for PUT /admin/api-keys/:id.
// Wraps a key entry plus the registry version. The :id URL parameter is the
// source of truth for the entry ID; any id field in the body is ignored.
type upsertAPIKeyRequest struct {
	Version           string          `json:"version"`
	KeyHash           string          `json:"key_hash"`
	KeyPreview        string          `json:"key_preview"`
	Owner             string          `json:"owner"`
	Name              string          `json:"name"`
	Enabled           bool            `json:"enabled"`
	ExpiresAt         string          `json:"expires_at"`
	AllowedModels     []string        `json:"allowed_models"`
	Quota             apiKeyQuota     `json:"quota"`
	MaxOccupancyShare float64         `json:"max_occupancy_share"` // see apiKeyEntryRequest
	RoutingStrategies []string        `json:"routing_strategies"`  // see apiKeyEntryRequest
	ScopeMax          string          `json:"scope_max"`           // see apiKeyEntryRequest
	HomeCountry       string          `json:"home_country"`        // see apiKeyEntryRequest
	Reservation       string          `json:"reservation"`         // see apiKeyEntryRequest
	ExternalFallback  *apiKeyFallback `json:"external_fallback"`   // see apiKeyEntryRequest

	ServerlessLimitFactor float64 `json:"serverless_limit_factor"` // see apiKeyEntryRequest
}

// apiKeyFallback is the wire form of a key's external fallback.
type apiKeyFallback struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	APIKey   string `json:"api_key"`
}

// toAuth converts the wire form; nil stays nil.
func (f *apiKeyFallback) toAuth() *auth.ExternalFallback {
	if f == nil {
		return nil
	}
	return &auth.ExternalFallback{Provider: f.Provider, Model: f.Model, APIKey: auth.NewSecret(f.APIKey)}
}

// replaceAPIKeysRequest is the JSON body for POST /admin/api-keys/replace.
type replaceAPIKeysRequest struct {
	Version string `json:"version"`
	// Keys is required: absent or null is refused, so a client that lost
	// its key list does not remove every key; "keys": [] removes them on
	// purpose.
	Keys *[]apiKeyEntryRequest `json:"keys"`
}

// toEntry converts the wire DTO into the domain struct, parsing expires_at and
// validating the quota block (mixed flat+per_model shapes are rejected here so
// the dynamic admin API enforces the same rules as auth.yaml — both formats
// share auth.QuotaConfig.Validate, so they cannot drift).
func (k apiKeyEntryRequest) toEntry() (auth.DynamicKeyEntry, error) {
	expiresAt, err := auth.ParseExpiresAtRFC3339(k.ExpiresAt)
	if err != nil {
		return auth.DynamicKeyEntry{}, fmt.Errorf("invalid expires_at: %w", err)
	}
	quota, err := k.Quota.Validate(fmt.Sprintf("key %q", k.ID))
	if err != nil {
		return auth.DynamicKeyEntry{}, err
	}
	if err := policy.ValidateKeyStrategies(k.RoutingStrategies); err != nil {
		return auth.DynamicKeyEntry{}, fmt.Errorf("key %q: %w", k.ID, err)
	}
	// The share and the factor sit at the key level, like the static
	// auth.yaml fields; the registry validates their ranges on every
	// mutation.
	quota.MaxOccupancyShare = k.MaxOccupancyShare
	quota.ServerlessLimitFactor = k.ServerlessLimitFactor
	return auth.DynamicKeyEntry{
		ID:            k.ID,
		KeyHash:       k.KeyHash,
		KeyPreview:    k.KeyPreview,
		Owner:         k.Owner,
		Name:          k.Name,
		Enabled:       k.Enabled,
		ExpiresAt:     expiresAt,
		AllowedModels: k.AllowedModels,
		Quota:         quota,

		RoutingStrategies: k.RoutingStrategies,
		ScopeMax:          k.ScopeMax,
		HomeCountry:       k.HomeCountry,
		Reservation:       k.Reservation,
		ExternalFallback:  k.ExternalFallback.toAuth(),
	}, nil
}

// validateKeyAdmission runs the cross-config admission invariants for one
// dynamic key against the policies currently in force — the same check static
// auth.yaml keys get at startup and on reload: on a serverless policy the key
// can reach, its ITPM bucket must hold at least one maximum-size prompt, or
// the cap silently shrinks the model's usable context for that key (the D16
// failure). Rejecting at upsert keeps the misconfiguration out of the
// registry, mirroring how the static loader refuses to start on it.
func (h *Handlers) validateKeyAdmission(e auth.DynamicKeyEntry) error {
	if h.executor == nil {
		return nil
	}
	check := func(p *policy.Policy) error {
		if p == nil || !p.IsServerless() || p.MaxInputTokens <= 0 || !p.GovernsAnyOf(e.AllowedModels) {
			return nil
		}
		label := fmt.Sprintf("key %q on serverless models %v", e.ID, p.Models)
		return auth.ValidateITPMCoversMaxInput(label, e.Quota.InputTokensPerMinute, p.MaxInputTokens)
	}
	if err := check(h.executor.GetPolicy()); err != nil {
		return err
	}
	for _, p := range h.executor.GetNamedPolicies() {
		if err := check(p); err != nil {
			return err
		}
	}
	return nil
}

// writeNotDurable answers a mutation that is in effect in memory but could not
// be persisted with 503: the upstream key-sync service treats 5xx as
// retryable and keeps its watermark behind, and the registry accepts the
// equal-version replay, so the retry re-persists. Returning 200 here would
// acknowledge e.g. a revocation that comes back after a restart.
func writeNotDurable(c *gin.Context, err error) {
	c.JSON(http.StatusServiceUnavailable, gin.H{
		"error":   err.Error(),
		"applied": true, // in effect in memory; only durability failed
	})
}

// writeRegistryError translates a registry-level error into a 503 (applied
// but not persisted), 409 (stale version) or 400 (validation/format)
// response with a current_version hint where available.
//
// owner is the owner the write was for ("" = none named): with per-owner
// versions the current_version hint is that owner's. A key registered to
// another owner is a 409 conflict, a write without the owner a per-owner
// registry needs a 400.
func (h *Handlers) writeRegistryError(c *gin.Context, owner string, err error) {
	if errors.Is(err, auth.ErrNotDurable) {
		writeNotDurable(c, err)
		return
	}
	if errors.Is(err, auth.ErrStaleVersion) {
		ver, _ := h.keyRegistry.Version()
		if h.keyRegistry.PerOwnerVersions() {
			ver, _ = h.keyRegistry.VersionOf(owner)
		}
		c.JSON(http.StatusConflict, gin.H{"error": "stale version", "current_version": ver})
		return
	}
	if errors.Is(err, auth.ErrOwnerMismatch) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
}

// SetKeyPushRejectedObserver sets the function told when a key push is
// refused for an invalid entry (hivenet_api_key_push_rejected_total).
func (h *Handlers) SetKeyPushRejectedObserver(f func(endpoint string)) { h.keyPushRejected = f }

// rejectKeyPush answers a key push refused because one entry is invalid: 400,
// a warning that names the entry, and the rejection counter. Nothing in the
// push is applied, so a refused full replace also leaves keys it would have
// revoked in force: the warning and the counter are how an operator finds
// out. The ID is quoted, so an ID with control characters cannot forge log
// lines; the error quotes the values it names.
func (h *Handlers) rejectKeyPush(c *gin.Context, endpoint, keyID string, err error) {
	log.Warnf("API key push refused (%s): key %q: %v. Nothing in this push was applied", endpoint, keyID, err)
	if h.keyPushRejected != nil {
		h.keyPushRejected(endpoint)
	}
	c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
}

// checkPushedEntry runs every check a pushed entry must pass before the
// registry sees it: the identity rules (auth.ValidateDynamicKeyEntry, which
// the registry repeats), then the admission invariants.
func (h *Handlers) checkPushedEntry(e auth.DynamicKeyEntry) error {
	if err := auth.ValidateDynamicKeyEntry(e); err != nil {
		return err
	}
	return h.validateKeyAdmission(e)
}

// The ?owner= rule of the key endpoints (documented in security/api-keys,
// "One version per owner"):
//   - PUT: the body's owner is the key's owner; ?owner= is optional in both
//     modes and, when given, must equal it (400 otherwise);
//   - DELETE: required on a multi-tenant router (per-owner versions), where it
//     selects the version and must be the key's owner (409 otherwise); on a
//     single-tenant router it is accepted and ignored, as before per-owner
//     versions existed: a delete is by ID against the one registry version,
//     and a key-sync service that always names the owner works on both;
//   - POST replace: required on a multi-tenant router, refused (400) on a
//     single-tenant one, where ignoring it would turn a one-owner replace
//     into a replace of the whole registry;
//   - GET version: optional; that owner's version (multi-tenant) or the
//     registry version (single-tenant), and that owner's key count.
//
// An owner that is named must pass the owner identifier rules (400).

// queryOwner returns ?owner= and whether it is a valid owner; an invalid one
// has been answered with 400.
func queryOwner(c *gin.Context) (string, bool) {
	owner := c.Query("owner")
	if owner == "" {
		return "", true
	}
	if err := auth.ValidateOwner(owner); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid owner query parameter: " + err.Error()})
		return "", false
	}
	return owner, true
}

// UpsertAPIKey handles PUT /admin/api-keys/:id.
// Adds or updates a single key entry. The :id URL parameter sets the entry ID;
// field validation is delegated to the registry. ?owner=, if given, must be
// the body's owner.
func (h *Handlers) UpsertAPIKey(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	var req upsertAPIKeyRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body: " + err.Error()})
		return
	}
	if req.Version == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "version is required"})
		return
	}
	owner, ok := queryOwner(c)
	if !ok {
		return
	}
	if owner != "" && owner != req.Owner {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("owner query parameter %q differs from the body's owner %q", owner, req.Owner)})
		return
	}
	entry, err := apiKeyEntryRequest{
		ID:                c.Param("id"),
		KeyHash:           req.KeyHash,
		KeyPreview:        req.KeyPreview,
		Owner:             req.Owner,
		Name:              req.Name,
		Enabled:           req.Enabled,
		ExpiresAt:         req.ExpiresAt,
		AllowedModels:     req.AllowedModels,
		Quota:             req.Quota,
		MaxOccupancyShare: req.MaxOccupancyShare,
		RoutingStrategies: req.RoutingStrategies,
		ScopeMax:          req.ScopeMax,
		HomeCountry:       req.HomeCountry,
		Reservation:       req.Reservation,
		ExternalFallback:  req.ExternalFallback,

		ServerlessLimitFactor: req.ServerlessLimitFactor,
	}.toEntry()
	if err == nil {
		h.keyRegistry.KeepStoredCredential(&entry)
		err = h.checkPushedEntry(entry)
	}
	if err != nil {
		h.rejectKeyPush(c, "upsert", c.Param("id"), err)
		return
	}
	if err := h.keyRegistry.Upsert(req.Version, entry); err != nil {
		h.writeRegistryError(c, entry.Owner, err)
		return
	}
	log.Infof("API key %q upserted via PUT /admin/api-keys/%s", entry.ID, entry.ID)
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// DeleteAPIKey handles DELETE /admin/api-keys/:id.
// Revokes a key by ID. Idempotent — 200 even if key doesn't exist. A
// multi-tenant router (per-owner versions) requires ?owner=: the version is
// checked against that owner's and a key registered to another owner is
// refused (409). A single-tenant router ignores ?owner= (see the rule above).
func (h *Handlers) DeleteAPIKey(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	version := c.Query("version")
	if version == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "version query parameter is required"})
		return
	}
	keyID := strings.TrimSpace(c.Param("id"))
	if keyID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "key id must not be empty"})
		return
	}
	var owner string
	var err error
	if h.keyRegistry.PerOwnerVersions() {
		var ok bool
		if owner, ok = queryOwner(c); !ok {
			return
		}
	}
	if owner != "" {
		err = h.keyRegistry.DeleteOwned(version, owner, keyID)
	} else {
		err = h.keyRegistry.Delete(version, keyID) // ErrOwnerRequired (400) with per-owner versions
	}
	if err != nil {
		h.writeRegistryError(c, owner, err)
		return
	}
	log.Infof("API key %q deleted via DELETE /admin/api-keys/%s", keyID, keyID)
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// ReplaceAPIKeys handles POST /admin/api-keys/replace.
// Atomically replaces the entire key registry. A version below the current
// one is rejected with 409 (stale), like the single-key endpoints.
// Body is capped at 16 MB to allow fleet-wide snapshots (~50k keys at 300 B each).
// With ?owner= only that owner's keys are replaced, against that owner's
// version; every key in the body must belong to it. A multi-tenant router
// (per-owner versions) refuses a replace without an owner.
func (h *Handlers) ReplaceAPIKeys(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	// The owner rule is checked before the body: a request refused for its
	// owner is not a push with invalid content (no rejection warning, no
	// hivenet_api_key_push_rejected_total), and a refusal for its content
	// names the owner.
	owner, ok := queryOwner(c)
	if !ok {
		return
	}
	switch perOwner := h.keyRegistry.PerOwnerVersions(); {
	case perOwner && owner == "":
		c.JSON(http.StatusBadRequest, gin.H{"error": auth.ErrOwnerRequired.Error()})
		return
	case !perOwner && owner != "":
		c.JSON(http.StatusBadRequest, gin.H{"error": "owner query parameter: a replace for one owner needs a multi-tenant router (per-owner versions); without it the replace covers the whole registry"})
		return
	}
	// refuse answers a push that can never be applied as sent. The registry
	// stops waiting for its owner (Complete).
	refuse := func(keyID string, err error) {
		h.rejectKeyPush(c, "replace", keyID, err)
		h.keyRegistry.ReplaceRefused(owner)
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 16<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if err = fmt.Errorf("invalid request body: %w", err); errors.As(err, &tooLarge) {
			refuse("", err)
		} else { // cut off on the way: the same push may pass next time
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		}
		return
	}
	var req replaceAPIKeysRequest
	if err := binding.JSON.BindBody(body, &req); err != nil {
		refuse("", fmt.Errorf("invalid request body: %w", err))
		return
	}
	if req.Version == "" {
		refuse("", errors.New("version is required"))
		return
	}
	if req.Keys == nil {
		refuse("", errors.New(`keys is required: send "keys": [] to remove every key on purpose`))
		return
	}
	entries := make([]auth.DynamicKeyEntry, 0, len(*req.Keys))
	for i, k := range *req.Keys {
		entry, err := k.toEntry()
		if err == nil {
			h.keyRegistry.KeepStoredCredential(&entry)
			err = h.checkPushedEntry(entry)
		}
		if err != nil {
			refuse(k.ID, fmt.Errorf("key[%d]: %w", i, err))
			return
		}
		entries = append(entries, entry)
	}
	if owner != "" {
		err = h.keyRegistry.ReplaceOwner(req.Version, owner, entries)
	} else {
		err = h.keyRegistry.ReplaceAll(req.Version, entries)
	}
	if err != nil {
		// What every entry passes on its own but the set fails (one key_hash
		// or ID twice, an entry of another owner than ?owner=) is refused
		// here, like an invalid entry; a stale version (409), a key
		// registered to another owner (409), a missing owner (400) or a save
		// that failed (503) is not an invalid push. A stale version and a
		// key registered to another owner are refusals another push may
		// cure (the key-sync service moves its revision; the other owner is
		// replaced first): the registry goes on waiting for this owner, for
		// a bounded time (ReleaseOverdue).
		if !errors.Is(err, auth.ErrStaleVersion) && !errors.Is(err, auth.ErrNotDurable) && !errors.Is(err, auth.ErrOwnerMismatch) && !errors.Is(err, auth.ErrOwnerRequired) {
			refuse("", err)
			return
		}
		if owner != "" && (errors.Is(err, auth.ErrStaleVersion) || errors.Is(err, auth.ErrOwnerMismatch)) {
			h.keyRegistry.ReplaceDeferred(owner)
		}
		h.writeRegistryError(c, owner, err) // 503 not durable, 409 stale or another owner's key
		return
	}
	if owner != "" {
		log.Infof("API keys of owner %q replaced via POST /admin/api-keys/replace (%d keys)", owner, len(entries))
		c.JSON(http.StatusOK, gin.H{"ok": true, "count": len(entries)})
		return
	}
	log.Infof("API key registry replaced via POST /admin/api-keys/replace (%d keys)", len(entries))
	c.JSON(http.StatusOK, gin.H{"ok": true, "count": len(entries)})
}

// The limits of one POST /admin/api-keys/replace-owners call.
const (
	maxReplaceOwnersBody  = 64 << 20
	maxReplaceOwnersCount = 10000
)

// replaceOwnersRequest is the body of POST /admin/api-keys/replace-owners.
type replaceOwnersRequest struct {
	Owners []replaceOwnerItem `json:"owners"`
}

// replaceOwnerItem is one owner's replace in that body: what
// POST /admin/api-keys/replace?owner=<owner> takes.
type replaceOwnerItem struct {
	Owner   string                `json:"owner"`
	Version string                `json:"version"`
	Keys    *[]apiKeyEntryRequest `json:"keys"`
}

// replaceOwnerResult is the outcome of one owner's replace in the answer.
// Status is the HTTP status the same replace would get on its own.
type replaceOwnerResult struct {
	Owner          string `json:"owner"`
	Status         int    `json:"status"`
	Count          int    `json:"count,omitempty"`
	Error          string `json:"error,omitempty"`
	CurrentVersion string `json:"current_version,omitempty"`
}

// ReplaceAPIKeyOwners handles POST /admin/api-keys/replace-owners
// (multi-tenant routers): the replaces of many owners in one call. Each
// owner is treated exactly as POST /admin/api-keys/replace?owner= treats it
// (its own version, its own checks, its own refusal), one owner's refusal
// does not affect the others, and those that apply are saved together. It is
// what fills a router that starts empty in seconds: one call and a few store
// transactions instead of one call and one transaction per owner.
//
// 200 with one result per owner, in order, whatever each result is: read
// "status" of each. An entry that is wrong on its own (an invalid owner name,
// an owner named twice, invalid keys) is refused alone. 400 only for a body
// that is not usable as a whole (not JSON, no owners, more than 10,000),
// nothing applied. 503 when what applied could not be saved, with the results
// and "applied": true.
func (h *Handlers) ReplaceAPIKeyOwners(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	if !h.keyRegistry.PerOwnerVersions() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "replacing several owners needs a multi-tenant router (per-owner versions); on a single-tenant router the full replace covers the whole registry"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxReplaceOwnersBody)
	var req replaceOwnersRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body: " + err.Error()})
		return
	}
	switch {
	case len(req.Owners) == 0:
		c.JSON(http.StatusBadRequest, gin.H{"error": "owners is required: one entry per owner to replace"})
		return
	case len(req.Owners) > maxReplaceOwnersCount:
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("%d owners in one call, more than %d: send several calls", len(req.Owners), maxReplaceOwnersCount)})
		return
	}
	// One owner's bad entry must not stop the others: everything from here
	// on is a result of that owner alone.
	times := make(map[string]int, len(req.Owners))
	for _, it := range req.Owners {
		times[it.Owner]++
	}
	results := make([]replaceOwnerResult, len(req.Owners))
	// refuse records a replace that can never be applied as sent: the
	// registry stops waiting for its owner (Complete), as for a single replace.
	refuse := func(i int, keyID string, err error) {
		owner := req.Owners[i].Owner
		log.Warnf("API key push refused (replace-owners): owner %q, key %q: %v. Nothing of this owner's push was applied", owner, keyID, err)
		if h.keyPushRejected != nil {
			h.keyPushRejected("replace-owners")
		}
		h.keyRegistry.ReplaceRefused(owner)
		results[i] = replaceOwnerResult{Owner: owner, Status: http.StatusBadRequest, Error: err.Error()}
	}
	batch := make([]auth.OwnerReplace, 0, len(req.Owners))
	index := make([]int, 0, len(req.Owners)) // batch position -> request position
	for i, it := range req.Owners {
		switch {
		case it.Owner == "":
			results[i] = replaceOwnerResult{Status: http.StatusBadRequest, Error: "owner is required"}
			continue
		case auth.ValidateOwner(it.Owner) != nil:
			// Not a name the registry can hold: nothing to stop waiting for.
			results[i] = replaceOwnerResult{Owner: it.Owner, Status: http.StatusBadRequest, Error: auth.ValidateOwner(it.Owner).Error()}
			continue
		case times[it.Owner] > 1:
			// Which of its entries is meant cannot be told: none is applied,
			// the owner stays as it was, and a correct push cures it.
			h.keyRegistry.ReplaceDeferred(it.Owner)
			results[i] = replaceOwnerResult{Owner: it.Owner, Status: http.StatusBadRequest, Error: "the owner appears more than once in this call: none of its entries was applied"}
			continue
		case it.Version == "":
			refuse(i, "", errors.New("version is required"))
			continue
		case it.Keys == nil:
			refuse(i, "", errors.New(`keys is required: send "keys": [] to remove every key on purpose`))
			continue
		}
		entries := make([]auth.DynamicKeyEntry, 0, len(*it.Keys))
		bad := false
		for k, key := range *it.Keys {
			entry, err := key.toEntry()
			if err == nil {
				h.keyRegistry.KeepStoredCredential(&entry)
				err = h.checkPushedEntry(entry)
			}
			if err != nil {
				refuse(i, key.ID, fmt.Errorf("key[%d]: %w", k, err))
				bad = true
				break
			}
			entries = append(entries, entry)
		}
		if bad {
			continue
		}
		batch = append(batch, auth.OwnerReplace{Owner: it.Owner, Version: it.Version, Entries: entries})
		index = append(index, i)
	}

	errs, persistErr := h.keyRegistry.ReplaceOwners(batch)
	applied := 0
	for b, err := range errs {
		i, owner := index[b], batch[b].Owner
		switch {
		case err == nil:
			applied++
			results[i] = replaceOwnerResult{Owner: owner, Status: http.StatusOK, Count: len(batch[b].Entries)}
		case errors.Is(err, auth.ErrStaleVersion):
			// Another push may cure it: still waited for, a bounded time.
			h.keyRegistry.ReplaceDeferred(owner)
			ver, _ := h.keyRegistry.VersionOf(owner)
			results[i] = replaceOwnerResult{Owner: owner, Status: http.StatusConflict, Error: "stale version", CurrentVersion: ver}
		case errors.Is(err, auth.ErrOwnerMismatch):
			h.keyRegistry.ReplaceDeferred(owner)
			results[i] = replaceOwnerResult{Owner: owner, Status: http.StatusConflict, Error: err.Error()}
		default: // what the set fails as a whole: one key_hash or ID twice
			refuse(i, "", err)
		}
	}
	log.Infof("API keys of %d owner(s) replaced via POST /admin/api-keys/replace-owners (%d sent, %d not applied)", applied, len(req.Owners), len(req.Owners)-applied)
	out := gin.H{"results": results, "applied_owners": applied, "refused_owners": len(req.Owners) - applied}
	if persistErr != nil {
		out["error"], out["applied"] = persistErr.Error(), true // in effect in memory; only durability failed
		c.JSON(http.StatusServiceUnavailable, out)
		return
	}
	c.JSON(http.StatusOK, out)
}

// ListAPIKeys handles GET /admin/api-keys.
// Returns all active key entries — key_hash is never exposed.
func (h *Handlers) ListAPIKeys(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	keys := h.keyRegistry.ListKeys()
	c.JSON(http.StatusOK, gin.H{"keys": keys, "count": len(keys)})
}

// GetAPIKey handles GET /admin/api-keys/:id.
// Returns a single key entry — key_hash is never exposed.
func (h *Handlers) GetAPIKey(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	keyID := strings.TrimSpace(c.Param("id"))
	if keyID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "key id must not be empty"})
		return
	}
	entry, ok := h.keyRegistry.GetKey(keyID)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "key not found: " + keyID})
		return
	}
	c.JSON(http.StatusOK, gin.H{"key": entry})
}

// GetAPIKeyVersion handles GET /admin/api-keys/version.
// Returns the current registry version and key count, plus the key store
// state: restored (warm-started from the key store at startup), confirmed
// (the upstream key-sync service has sent a full replace since startup) and
// dirty (the key store lags memory). A drift check upstream compares version
// against its own revision and re-pushes when they differ. With ?owner= the
// version and count are that owner's; a multi-tenant router (per_owner: true)
// has no registry-wide version, so the drift check asks per owner.
func (h *Handlers) GetAPIKeyVersion(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	owner, ok := queryOwner(c)
	if !ok {
		return
	}
	ver, count := h.keyRegistry.Version()
	perOwner := h.keyRegistry.PerOwnerVersions()
	st := h.keyRegistry.KeyStoreStatus()
	confirmed := st.Confirmed
	if owner != "" {
		ver, count = h.keyRegistry.VersionOf(owner)
		if perOwner {
			confirmed = h.keyRegistry.OwnerConfirmed(owner)
		}
	} else if perOwner {
		ver = "" // no registry-wide version: ask per owner
	}
	out := gin.H{
		"version":    ver,
		"count":      count,
		"per_owner":  perOwner,
		"persistent": st.Persistent,
		"degraded":   st.Degraded,
		"restored":   st.Restored,
		"confirmed":  confirmed,
		"dirty":      st.Dirty,
		"complete":   st.Complete,
	}
	if perOwner && owner == "" {
		out["unconfirmed_owners"] = st.UnconfirmedOwners
	}
	c.JSON(http.StatusOK, out)
}

// ListAPIKeyOwners handles GET /admin/api-keys/owners (multi-tenant routers):
// every owner with its version, key count and whether it was replaced since
// startup, in one answer, so key-sync can compare them all with its own
// revisions and replace only the owners that are behind. pending_owners are
// the owners of the last live-owner list the router still waits for before
// its registry is complete (empty until owner_list_received), refused_owners
// those whose last replace was refused for its content, released_owners
// those it stopped waiting for after refusals another push may cure. The
// answer carries an ETag; with If-None-Match set to it, an unchanged answer
// is 304 without a body. 400 on a single-tenant router.
func (h *Handlers) ListAPIKeyOwners(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	if !h.keyRegistry.PerOwnerVersions() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "listing owners needs a multi-tenant router (per-owner versions); a single-tenant router has one registry version (GET /admin/api-keys/version)"})
		return
	}
	rep := h.keyRegistry.OwnerReport()
	body, err := json.Marshal(gin.H{
		"owners":              rep.Owners,
		"count":               len(rep.Owners),
		"complete":            rep.Complete,
		"owner_list_received": rep.ListReceived,
		"pending_owners":      rep.Pending,
		"refused_owners":      rep.Refused,
		"released_owners":     rep.Released,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encoding the owner list failed"})
		return
	}
	// The answer grows with the owners (megabytes with tens of thousands),
	// and key-sync asks every router at every sweep, mostly to learn that
	// nothing changed: the ETag lets it ask "anything new since this?" and
	// get 304 with no body.
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	c.Header("ETag", etag)
	if match := c.GetHeader("If-None-Match"); match != "" && match == etag {
		c.AbortWithStatus(http.StatusNotModified)
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", body)
}

// reconcileOwnersRequest is the body of POST /admin/api-keys/owners.
type reconcileOwnersRequest struct {
	// Owners is the complete list of live owners upstream.
	Owners []string `json:"owners"`
	// Force applies a list the router would refuse as likely wrong: an empty
	// one, one that removes every owner with keys, or more than 5 of them and
	// more than 20%. AllowEmpty is its older name, kept for compatibility.
	Force      bool `json:"force"`
	AllowEmpty bool `json:"allow_empty"`
}

// removedOwner is one owner a reconcile removed, with its key count.
type removedOwner struct {
	Owner string `json:"owner"`
	Keys  int    `json:"keys"`
}

// ReconcileAPIKeyOwners handles POST /admin/api-keys/owners (multi-tenant
// routers): the body lists every live owner upstream; the keys, version and
// confirmation state of every other owner are removed. The upstream key-sync
// service calls it after each full sync cycle, so an owner it no longer
// replaces (deleted upstream, a lost delete) does not keep its keys forever.
// 400 on a single-tenant router, for an invalid owner, and for an empty list
// without "force": true; 409, removing nothing, for a list that would remove
// every owner with keys or more than 5 and more than 20% of them, without
// "force": true; 503 when applied but not persisted.
func (h *Handlers) ReconcileAPIKeyOwners(c *gin.Context) {
	if h.keyRegistry == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": errDynamicNotActive})
		return
	}
	if !h.keyRegistry.PerOwnerVersions() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "reconciling owners needs a multi-tenant router (per-owner versions); on a single-tenant router the full replace removes keys no longer sent"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 16<<20)
	var req reconcileOwnersRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body: " + err.Error()})
		return
	}
	removed, err := h.keyRegistry.ReconcileOwners(req.Owners, req.Force || req.AllowEmpty)
	var refused *auth.OwnerListRefusedError
	if errors.As(err, &refused) {
		log.Warnf("POST /admin/api-keys/owners refused: the list would remove %d of %d owners with keys (likely a truncated or wrong list; send \"force\": true to apply it)", refused.Removing, refused.OwnersWithKeys)
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "would_remove_owners": refused.Removing, "owners_with_keys": refused.OwnersWithKeys})
		return
	}
	if err != nil && !errors.Is(err, auth.ErrNotDurable) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	list := make([]removedOwner, 0, len(removed))
	total := 0
	for o, n := range removed {
		list = append(list, removedOwner{Owner: o, Keys: n})
		total += n
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Owner < list[j].Owner })
	for _, r := range list {
		log.Warnf("API keys of owner %q removed via POST /admin/api-keys/owners: not in the live owner list (%d keys)", r.Owner, r.Keys)
	}
	if err != nil {
		writeNotDurable(c, err)
		return
	}
	log.Infof("API key owners reconciled via POST /admin/api-keys/owners (%d live, %d removed, %d keys removed)", len(req.Owners), len(list), total)
	c.JSON(http.StatusOK, gin.H{"ok": true, "removed_owners": list, "removed_keys": total})
}
