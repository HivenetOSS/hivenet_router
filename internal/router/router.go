// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"hivenet_router/internal/shared"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"hivenet_router/internal/admission"
	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/billing"
	"hivenet_router/internal/cachesalt"
	"hivenet_router/internal/config"
	"hivenet_router/internal/diskkv"
	"hivenet_router/internal/domain"
	boundedlog "hivenet_router/internal/logging"
	"hivenet_router/internal/metrics"
	"hivenet_router/internal/policy"
	"hivenet_router/internal/prefixindex"
	"hivenet_router/internal/redirect"
	"hivenet_router/internal/semantic"
	"hivenet_router/internal/slots"
	"hivenet_router/internal/storage"
	"hivenet_router/internal/tokenizer"
	"hivenet_router/internal/transport/grpc"
	"hivenet_router/internal/transport/p2p"
	"hivenet_router/internal/wake"
	pb "hivenet_router/proto"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	p2phttp "github.com/libp2p/go-libp2p/p2p/http"
	"github.com/multiformats/go-multiaddr"
)

// routerProtocolID is the libp2p HTTP protocol ID for all router management
// endpoints (agent registration and heartbeats). Agents discover its URL
// prefix via the /.well-known/libp2p resource and use NamespacedClient to
// call it, so there is no need for separate protocol IDs per endpoint.
const routerProtocolID = "/hivenet_router/router/1.0.0"

// inferenceProtocolID is the protocol ID exposed by agents for inference
// requests. The router uses NamespacedClient to forward chat completions.
const inferenceProtocolID = "/hivenet_router/inference/1.0.0"

// connProtectTag marks registered agents' connections as protected in the
// libp2p connection manager. The router never dials agents — every inference
// stream rides the connection the agent opened — so losing that connection to
// a connmgr trim would make the agent unreachable until it re-registers.
const connProtectTag = "registered-agent"

// agentRegistrationPayload is the JSON body sent by an agent on registration.
// The router never dials agents (inference streams reuse the agent-initiated
// connection), so no dial addresses are exchanged.
type agentRegistrationPayload struct {
	SessionToken string `json:"session_token"`
	PeerID       string `json:"peer_id"`
	DeploymentID string `json:"deployment_id,omitempty"` // logical deployment id; empty when the agent was not given one
	ReplicaID    string `json:"replica_id,omitempty"`    // replica id; empty when the agent was not given one
	// EngineVersion is the backend's version as the agent read it; empty
	// when unknown (or an agent older than the field).
	EngineVersion string `json:"engine_version,omitempty"`
}

// maxAgentControlBody bounds the body of /register, /heartbeat and
// /routing-signals. They are read before the session is checked, so the
// bound applies to any peer that reaches the libp2p port; a real one is a
// few kilobytes.
const maxAgentControlBody = 1 << 20

// maxAgentIDLen bounds the deployment and replica IDs an agent registers
// with: they label metrics, logs and registration events.
const maxAgentIDLen = 256

// validAgentID reports whether an agent-supplied deployment or replica ID
// is usable: empty, or at most maxAgentIDLen bytes of valid UTF-8 without a
// control character (which would start a log line of the agent's making).
// Anything else an operator may have chosen, such as a space or a non-ASCII
// letter, is accepted as before: the ID is the key an external scheduler
// joins on, so it is never rewritten.
func validAgentID(v string) bool {
	return len(v) <= maxAgentIDLen && utf8.ValidString(v) && !strings.ContainsFunc(v, unicode.IsControl)
}

// boundedEngineVersion keeps an agent-reported engine version to what can
// name a release or build: at most 64 printable ASCII characters, else
// unknown ("").
func boundedEngineVersion(v string) string {
	if len(v) > 64 {
		return ""
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7e {
			return ""
		}
	}
	return v
}

// agentRoutingSignalPayload is the JSON body sent by the agent every RoutingSignalInterval
// to /routing-signals. It carries only instantaneous routing-critical snapshots.
// It does NOT update LastSeen or health state — the heartbeat owns those concerns.
type agentRoutingSignalPayload struct {
	SessionToken   string                   `json:"session_token"`
	BackendMetrics *domain.BackendMetrics   `json:"backend_metrics,omitempty"`
	Hardware       *domain.HardwareSnapshot `json:"hardware,omitempty"`
	// InFlight is the agent's count of requests in flight from all routers;
	// absent from older agents.
	InFlight *int `json:"in_flight,omitempty"`
	// Routers lists the routers the agent is connected to right now (peer
	// ID → requests in flight for it); absent from older agents.
	Routers map[string]int64 `json:"routers,omitempty"`
	// ReportEveryMs is how often the agent sends routing signals; absent
	// from older agents.
	ReportEveryMs int64 `json:"report_every_ms,omitempty"`
	// PendingPrefill is the prompt tokens the agent's requests not yet
	// answered still have to prefill, from all routers; absent from older
	// agents.
	PendingPrefill *int `json:"pending_prefill_tokens,omitempty"`
}

// agentHeartbeatPayload is the JSON body sent by an agent on each heartbeat.
// Hardware is absent only before the agent's first sample completes (startup
// window up to one HardwareSampleInterval) or when collection keeps failing.
// CPU-only agents (NullCollector) still send hardware — it carries CPU and
// memory metrics even when the GPU slice is empty.
// BackendMetrics is absent when the engine does not implement MetricsProvider
// (e.g. CustomEngine) or before the first successful scrape completes.
// BackendHealthy reflects the agent's most recent periodic GET /health check
// on its inference backend; false means the model server is down.
type agentHeartbeatPayload struct {
	SessionToken   string                   `json:"session_token"`
	Hardware       *domain.HardwareSnapshot `json:"hardware,omitempty"`
	BackendMetrics *domain.BackendMetrics   `json:"backend_metrics,omitempty"`
	BackendHealthy bool                     `json:"backend_healthy"`
}

var log = logging.Logger("router")

// Router is the main Hivenet Router
type Router struct {
	// decisionLog records semantic alias decisions when configured (nil = off).
	decisionLog *semantic.DecisionLog

	cfg *config.Config

	// P2P networking
	p2pHost  host.Host
	httpHost *p2phttp.Host

	// Core components
	storage        storage.RoutingStorage
	sessionManager *auth.SessionManager
	jwtValidator   *auth.JWTValidator
	// grpcCert returns the certificate of the agents' gRPC endpoint;
	// grpcCerts reloads it from files (nil when derived from the JWT secret).
	grpcCert  func(*tls.ClientHelloInfo) (*tls.Certificate, error)
	grpcCerts *api.CertReloader
	// agentTokens verifies signed agent tokens (nil: the JWT secret).
	agentTokens *auth.AgentTokenVerifier
	// agentKeysMu orders the reloads of the agent token keys (ticker and
	// SIGHUP), so the session manager always ends with the latest keys.
	agentKeysMu sync.Mutex
	// adminCerts serves HTTPS on the admin listener (nil = no admin TLS).
	adminCerts *api.CertReloader
	// readyWaiting is what syncReadiness said at the last /ready probe ("" =
	// nothing), readyAgentsMissing the agents missing then; both exported
	// as metrics, registered once (readyMetrics).
	// agentKeysRead is when the agent token public keys file was last read
	// and found valid, agentKeysFailed the reads that were not.
	agentKeysRead   atomic.Value // time.Time
	agentKeysFailed atomic.Uint64
	// metricsTokenRead is when the /metrics token file was last read and
	// found valid, metricsTokenFailed the reads that were not.
	metricsTokenRead   atomic.Value // time.Time
	metricsTokenFailed atomic.Uint64
	readyWaiting       atomic.Pointer[string]
	readyAgentsMissing atomic.Int64
	readyMetrics       sync.Once
	// httpCerts serves HTTPS on the HTTP API port (nil = plain HTTP).
	httpCerts *api.CertReloader
	// onFatal is called when a listener stops while the router runs (SetOnFatal).
	onFatal  func(error)
	agents   *AgentRegistry
	executor *policy.Executor
	// prefixIndex is the prefix memory of prefix-aware routing (memo, board,
	// pending notes), fed by the agents through /prefix-state.
	prefixIndex *prefixindex.Index
	// kvCursors tracks where each agent's cache changes stand.
	kvCursors kvCursors
	// prefixLimits bounds how often each agent may post /prefix-state.
	prefixLimits   prefixRateLimits
	processor      *RequestProcessor
	metrics        *metrics.RouterMetrics
	counters       *metrics.UniversalCounterStore
	hardware       *metrics.HardwareStore
	enginePunctual *metrics.EnginePunctualStore
	// registrationNotifier broadcasts settled agent-registration deltas to
	// every live SSE subscriber on /admin/registration-stream.
	// Fired from handleAgentRegister, the libp2p DisconnectedF notifier, the
	// heartbeat handler (recovery "registered" and backend-unhealthy
	// "unregistered"), the health monitor's missed-heartbeat transition, and
	// the reaper's removal at RemoveAfter.
	registrationNotifier *RegistrationNotifier

	// Request queue
	requestQueue chan *domain.PendingRequest

	// connHealthMu orders the health changes that depend on an agent's libp2p
	// connection: a heartbeat (which checks the connection, then marks the
	// agent healthy) and a disconnect (which marks it unhealthy). libp2p
	// removes a connection before it reports the disconnect, so with this
	// lock a heartbeat either sees the connection gone, or finishes before
	// the disconnect marks the agent unhealthy: a late heartbeat can never
	// mark a disconnected agent healthy again.
	connHealthMu sync.Mutex

	// processorCancel stops the request processor goroutine on shutdown.
	processorCancel context.CancelFunc

	// apiServer is the HTTP server. It is stored atomically because Start
	// writes it and the shutdown goroutine reads it.
	apiServer atomic.Pointer[api.Server]

	// policyDirHashes holds the sha256 of each file last loaded from cfg.PolicyModelDir.
	// Written once at startup and then only inside the single watchPolicyReload goroutine,
	// so no mutex is needed.
	policyDirHashes map[string][32]byte

	// HTTP auth providers, wrapped in AtomicProvider for live hot-swap on SIGHUP.
	// apiAuth guards /v1/* endpoints; adminAuth guards /admin/* endpoints.
	apiAuth   *auth.AtomicProvider
	adminAuth *auth.AtomicProvider

	// rateLimiter enforces per-tenant RPM and daily token limits on /v1/* endpoints.
	rateLimiter auth.RateLimiter

	// minuteLimiter enforces the serverless per-key tokens-per-minute caps
	// (ITPM/OTPM). Reset alongside rateLimiter on auth reload so updated caps
	// take effect immediately.
	minuteLimiter *auth.MinuteRateLimiter

	// shared publishes and applies limit usage across the routers of this
	// site (nil unless --sync-store=valkey).
	shared *shared.Store
	// billing is the billing service client (nil = billing off).
	billing *billing.Gate
	// credits share the occupancy budgets (B2 global, B4 per key) across the
	// routers of the site (nil unless --sync-store=valkey).
	credits []*shared.Credits

	// occupancy is the global KV-occupancy admit controller (B2), keyed per
	// model; keyAdmission is the per-key occupancy-share controller (B4), keyed
	// per key×model. Both live on the Router so the periodic GC can sweep their
	// idle state (keyAdmission's key space is unbounded when keys are minted
	// programmatically).
	occupancy    *admission.Controller
	keyAdmission *admission.Controller

	// keyRegistry is the mutable in-memory API key registry (dynamic mode).
	// Nil when running in static-key or no-auth mode — guards against SIGHUP reload.
	keyRegistry *auth.DynamicKeyProvider

	// redirect is the cross-site redirect state (internal/redirect); nil when
	// cfg.SiteID is empty, which disables redirects entirely.
	redirect *redirect.Redirector

	// wake holds requests for a model scaled to zero here until it wakes
	// (internal/wake); nil when redirect is disabled, since the sibling map
	// says which models may be held.
	wake *wake.Holder
	// demandFeed publishes every change of the pending demand
	// (GET /admin/demand-stream); nil when hold at zero is disabled.
	demandFeed *wake.Feed
	// salter salts forwarded bodies per tenant; nil when --cache-salt is off.
	salter *cachesalt.Salter
}

// applyKeyVersioning turns on per-owner versions in the dynamic key registry
// of a multi-tenant router: it receives every tenant's keys, each from its own
// revision sequence, and one registry-wide version would reject one tenant's
// writes as stale against another's. Must run before the key store is loaded,
// so the persisted per-owner versions come back.
func applyKeyVersioning(cfg *config.Config, keyRegistry *auth.DynamicKeyProvider) {
	if keyRegistry != nil && cfg.MultiTenant {
		keyRegistry.SetPerOwnerVersions(true)
	}
}

// wireKeyStore wires the optional persistent dynamic key registry
// (KeyStoreBackend "badger") and validates the backend configuration.
//
// The persisted registry is a warm-start cache of the upstream key-sync
// service, so a broken cache never takes the router down. Only configuration
// errors — deterministic operator mistakes — are returned (startup fails).
// When the store itself cannot be reset, opened or read, the registry
// degrades to memory-only and starts empty, which denies every key until
// key-sync pushes, exactly like memory mode; the reason is logged and exported
// (hivenet_keystore_degraded, GET /admin/api-keys/version). Unusable,
// over-age or unconfirmed snapshots are discarded and individual bad records
// skipped — see auth.DynamicKeyProvider.LoadKeyStore. admit is the admission
// check the admin handlers run on writes, applied to every restored key.
func wireKeyStore(cfg *config.Config, keyRegistry *auth.DynamicKeyProvider, admit func(auth.DynamicKeyEntry) error) error {
	switch cfg.KeyStoreBackend {
	case "memory", "":
		// default — RAM-only registry, state rebuilt by the upstream key-sync
		// service after restarts.
		if cfg.ResetKeyStore {
			log.Warnf("--reset-key-store ignored: KeyStoreBackend is %q (only 'badger' persists a registry to wipe)", cfg.KeyStoreBackend)
		}
		return nil
	case "badger":
		if err := validateKeyStoreConfig(cfg, keyRegistry); err != nil {
			return err
		}
		if cfg.KeyStoreMaxAge == 0 {
			log.Warnf("Key store: --key-store-max-age=0 — persisted keys are restored regardless of age. Only safe without an upstream key-sync service")
		}
		degrade := func(err error) error {
			log.Errorf("Key store DEGRADED — continuing memory-only and starting empty (keys are denied until the upstream key-sync service pushes): %v", err)
			keyRegistry.DegradeKeyStore(err.Error())
			return nil
		}
		if cfg.ResetKeyStore {
			log.Warnf("--reset-key-store: wiping persisted dynamic API key registry at %s", cfg.KeyStorePath)
			if err := os.RemoveAll(cfg.KeyStorePath); err != nil {
				return degrade(fmt.Errorf("key store: reset: %w", err))
			}
		}
		ks, err := auth.OpenBadgerKeyStoreVia(cfg.KeyStorePath, []byte(cfg.KeyStoreSecret), func(path string) (diskkv.Store, error) {
			// Key-store writes are whole-registry batches with synchronous
			// writes; give them more room than a counter update.
			return openDiskStore(cfg, "keystore", path, true, max(cfg.StorageCallTimeout, 10*time.Second))
		})
		if err != nil {
			return degrade(err)
		}
		keyRegistry.SetKeyStore(ks)
		keyRegistry.SetOnPersistError(func(err error) {
			log.Errorf("%v — registry changes are not durable until the next successful save (retrying in the background)", err)
		})
		rep, err := keyRegistry.LoadKeyStore(auth.KeyStoreLoadOptions{MaxAge: cfg.KeyStoreMaxAge, CompleteMaxAge: cfg.ReadyMaxSnapshotAge, Admit: admit})
		if err != nil {
			return degrade(err)
		}
		for id, reason := range rep.SkippedReasons {
			log.Warnf("Key store: skipped persisted key %q: %s", id, reason)
		}
		if rep.CompleteTooOld {
			log.Warnf("Key store: the persisted registry was last written more than --ready-max-snapshot-age %s ago, so this router was stopped meanwhile: its keys are restored, but it is not complete (and, with --ready-when-synced, not ready) until the upstream key-sync service has replaced every owner", cfg.ReadyMaxSnapshotAge)
		}
		for owner, n := range rep.StaleOwners {
			log.Warnf("Key store: dropped %d persisted key(s) of owner %q: its last replace from the upstream key-sync service is older than --key-store-max-age %s, or it was never replaced", n, owner, cfg.KeyStoreMaxAge)
		}
		switch {
		case rep.Discarded != "":
			log.Warnf("Key store: persisted registry at %s discarded (%s) — starting empty; keys come back with the next pushes from the upstream key-sync service", cfg.KeyStorePath, rep.Discarded)
		case rep.PerOwner && (rep.Owners > 0 || rep.Restored > 0):
			// Per-owner versions: there is no registry version to report.
			log.Infof("Key store: restored %d dynamic API key(s) of %d owner(s) from %s (per-owner versions, snapshot age %s, %d skipped) — each owner unconfirmed until the upstream key-sync service replaces it",
				rep.Restored, rep.Owners, cfg.KeyStorePath, rep.SnapshotAge.Round(time.Second), rep.Skipped)
		case rep.Version != "" || rep.Restored > 0:
			log.Infof("Key store: restored %d dynamic API key(s) from %s (registry version %q, snapshot age %s, %d skipped) — unconfirmed until the upstream key-sync service sends a full replace",
				rep.Restored, cfg.KeyStorePath, rep.Version, rep.SnapshotAge.Round(time.Second), rep.Skipped)
		}
		return nil
	default:
		return fmt.Errorf("key store: invalid KeyStoreBackend %q (valid: memory, badger)", cfg.KeyStoreBackend)
	}
}

// keyStoreSecretMinLen matches the JWT secret minimum (HS256, RFC 7518 §3.2).
const keyStoreSecretMinLen = 32

// validateKeyStoreConfig checks the badger key-store configuration. Every
// error here is an operator mistake that stops startup.
func validateKeyStoreConfig(cfg *config.Config, keyRegistry *auth.DynamicKeyProvider) error {
	if keyRegistry == nil {
		return fmt.Errorf("key store: KeyStoreBackend=badger requires dynamic auth mode (HIVENET_ROUTER_AUTH_MODE=dynamic)")
	}
	if cfg.KeyStorePath == "" {
		return fmt.Errorf("key store: --key-store-path must not be empty")
	}
	if pathsOverlap(cfg.KeyStorePath, cfg.DiskDBPath) {
		return fmt.Errorf("key store: --key-store-path %q overlaps --disk-db-path %q — the key store needs its own directory so each reset flag wipes only its own data", cfg.KeyStorePath, cfg.DiskDBPath)
	}
	if cfg.KeyStoreMaxAge < 0 {
		return fmt.Errorf("key store: --key-store-max-age must be >= 0, got %v", cfg.KeyStoreMaxAge)
	}
	switch {
	case cfg.KeyStoreSecret == "":
		return fmt.Errorf("key store: a router-only secret is required with --key-store=badger — set HIVENET_ROUTER_KEY_STORE_SECRET or --key-store-secret-file")
	case len(cfg.KeyStoreSecret) < keyStoreSecretMinLen:
		return fmt.Errorf("key store: key-store secret too short (%d bytes): minimum %d", len(cfg.KeyStoreSecret), keyStoreSecretMinLen)
	case cfg.KeyStoreSecret == cfg.JWTSecret:
		return fmt.Errorf("key store: the key-store secret must differ from the JWT secret (agents hold the JWT secret)")
	case cfg.KeyStoreSecret == cfg.PrefixHashKey:
		return fmt.Errorf("key store: the key-store secret must differ from the prefix-hash key (agents hold the prefix-hash key)")
	}
	return nil
}

// pathsOverlap reports whether a and b are the same directory or one
// contains the other (after cleaning; relative paths are made absolute).
func pathsOverlap(a, b string) bool {
	abs := func(p string) string {
		if ap, err := filepath.Abs(p); err == nil {
			return ap
		}
		return filepath.Clean(p)
	}
	a, b = abs(a), abs(b)
	within := func(child, parent string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))))
	}
	return within(a, b) || within(b, a)
}

// New creates a new Router instance with initialized components.
func New(cfg *config.Config) (*Router, error) {
	ApplyMultiTenant(cfg)
	// Everything up to --reset-disk-db below needs only the configuration:
	// the isolation rules are all checked before anything that cannot be
	// undone, so a start they refuse changes nothing.
	if err := ValidateIsolationSettings(cfg); err != nil {
		return nil, err
	}
	if err := ValidateAdminListener(cfg); err != nil {
		return nil, err
	}
	if err := ValidateAgentAuth(cfg); err != nil {
		return nil, err
	}
	var agentTokens *auth.AgentTokenVerifier
	if cfg.SignedAgentTokens() {
		var err error
		if agentTokens, err = auth.NewAgentTokenVerifier(cfg.AgentTokenPublicKeysFile, cfg.AgentTokenAudience); err != nil {
			return nil, err
		}
	}
	grpcCert, grpcCerts, err := grpcCertificate(cfg)
	if err != nil {
		return nil, err
	}
	for _, w := range AgentTokenWarnings(cfg, grpcCerts) {
		log.Warn(w)
	}
	adminCerts, err := loadAdminCerts(cfg)
	if err != nil {
		return nil, err
	}
	httpCerts, err := loadHTTPCerts(cfg)
	if err != nil {
		return nil, err
	}
	if w := HTTPKeyFileWarning(cfg); w != "" {
		log.Warn(w)
	}
	for _, w := range IsolationWarnings(cfg) {
		log.Warn(w)
	}
	if w := AdminKeyFileWarning(cfg); w != "" {
		log.Warn(w)
	}
	// Open the audit log now, so a wrong path or a missing volume shows at
	// startup rather than on the first audited request.
	api.SetAuditRouterID(cfg.RouterID)
	if err := api.OpenAuditLog(); err != nil {
		if cfg.MultiTenant {
			return nil, fmt.Errorf("--multi-tenant refuses to write audit lines, which name every tenant and key, to stdout with the application output: %w", err)
		}
		log.Errorf("%v: audit lines, which name every tenant and key, go to stdout with the application output", err)
	}
	// Build HTTP auth providers from config (or defaults if AuthConfigFile is empty).
	apiProv, adminProv, keyRegistry, err := auth.ProvidersFromConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("auth providers: %w", err)
	}
	if err := ValidateIsolationProviders(cfg, apiProv, adminProv); err != nil {
		return nil, err
	}
	if err := validateReadiness(cfg, keyRegistry); err != nil {
		return nil, err
	}
	if cfg.MaxConcurrentForwards <= 0 {
		return nil, fmt.Errorf("--max-concurrent must be > 0, got %d", cfg.MaxConcurrentForwards)
	}
	if cfg.MaxForwards < 0 || (cfg.MaxForwards != 0 && cfg.MaxForwards < cfg.MaxConcurrentForwards) {
		return nil, fmt.Errorf("--max-forwards must be 0 (no ceiling) or at least --max-concurrent (%d), got %d", cfg.MaxConcurrentForwards, cfg.MaxForwards)
	}
	applyKeyVersioning(cfg, keyRegistry) // before the key store is loaded
	salter, err := newCacheSalter(cfg)
	if err != nil {
		return nil, err
	}
	if cacheSaltOptedOut(cfg) {
		log.Warn("--multi-tenant with --cache-salt=false: prefix-cache isolation is OFF. Tenants sharing an engine share its prefix cache, so one tenant can infer another's prompts from response timing. Every LLM agent is counted in hivenet_cache_isolation_gaps.")
	}

	if cfg.ResetDiskDB {
		log.Warnf("--reset-disk-db: wiping disk database at %s", cfg.DiskDBPath)
		if err := os.RemoveAll(cfg.DiskDBPath); err != nil {
			return nil, fmt.Errorf("reset disk DB: %w", err)
		}
		log.Infof("reset disk DB: successfully wiped disk database at %s", cfg.DiskDBPath)
	}

	diskTTL := time.Duration(cfg.DiskDBTTLDays) * 24 * time.Hour
	disk, err := openDiskStore(cfg, "disk", cfg.DiskDBPath, false, cfg.StorageCallTimeout)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize storage: %w", err)
	}
	store, err := storage.NewBadgerStorageWithDisk(disk, diskTTL)
	if err != nil {
		disk.Close() //nolint:errcheck
		return nil, fmt.Errorf("failed to initialize storage: %w", err)
	}

	sessionManager := auth.NewSessionManager(cfg.SessionTTL)
	if agentTokens != nil {
		sessionManager.SetAgentKeys(agentTokens.KeyIDs())
		sessionManager.SetRetireGrace(expiryGrace(cfg))
	}
	jwtValidator := auth.NewJWTValidator([]byte(cfg.JWTSecret))
	agents := NewAgentRegistry()
	registrationNotifier := NewRegistrationNotifier()
	requestQueue := make(chan *domain.PendingRequest, cfg.QueueSize)
	routerMetrics := metrics.NewRouterMetrics()
	// Export the bounded log writers' drop/error/readiness counters
	// (including the audit readiness used as an admission gate).
	routerMetrics.Register(boundedlog.NewCollector())
	if adminCerts != nil {
		routerMetrics.RegisterAdminTLSCertExpiry(adminCerts.NotAfter)
		routerMetrics.RegisterTLSCertReloadFailures("admin", adminCerts.Failures)
	}
	if httpCerts != nil {
		routerMetrics.RegisterHTTPTLSCertExpiry(httpCerts.NotAfter)
		routerMetrics.RegisterTLSCertReloadFailures("http", httpCerts.Failures)
	}
	if grpcCerts != nil {
		routerMetrics.RegisterGRPCTLSCertExpiry(grpcCerts.NotAfter)
	}
	counters := metrics.NewUniversalCounterStore(store, routerMetrics)
	hardwareStore := metrics.NewHardwareStore(store, routerMetrics)
	enginePunctualStore := metrics.NewEnginePunctualStore(store, routerMetrics)

	// Load routing policy from file if configured, otherwise use the built-in default.
	activePolicy := policy.Default()
	if cfg.PolicyFile != "" {
		p, err := policy.Load(cfg.PolicyFile)
		if err != nil {
			return nil, fmt.Errorf("routing policy: %w", err)
		}
		activePolicy = p
		log.Infof("Routing policy loaded from %s", cfg.PolicyFile)
	} else {
		log.Info("No --policy-file configured — using built-in default (least-loaded, no filter, no fallback)")
	}

	evaluator := policy.NewEvaluator(store, counters)
	executor := policy.NewExecutor(agents, evaluator, activePolicy, cfg.MaxTriesPerStep, cfg.QueueDepth)
	executor.SetQueueMetrics(routerMetrics)
	prefixIx := prefixindex.New(prefixindex.Config{})
	executor.SetPrefixIndex(prefixIx)
	executor.SetPrefixMetrics(routerMetrics)
	executor.SetLatencyMetrics(routerMetrics)

	// Load per-model policies from the policy model directory if configured.
	// effectiveGlobal / namedPolicies capture the policies actually in force so
	// the admission invariants can be checked once auth keys are known.
	effectiveGlobal := activePolicy
	var namedPolicies map[string]*policy.Policy
	var dirHashes map[string][32]byte
	if cfg.PolicyModelDir != "" {
		snap, err := policy.LoadDirSnapshot(cfg.PolicyModelDir)
		if err != nil {
			store.Close() //nolint:errcheck
			return nil, fmt.Errorf("policy model dir: %w", err)
		}
		if snap.Global != nil {
			if cfg.PolicyFile != "" {
				log.Warnf("Both --policy-file and _default.yaml in --policy-model-dir are set; _default.yaml takes precedence")
			}
			executor.SetPolicy(snap.Global)
			effectiveGlobal = snap.Global
			log.Infof("Global policy overridden by %s/_default.yaml", cfg.PolicyModelDir)
		}
		if len(snap.Named) > 0 {
			executor.SetNamedPoliciesFromSnapshot(snap.Named)
			namedPolicies = snap.Named
			log.Infof("Loaded %d named policies from %s", len(snap.Named), cfg.PolicyModelDir)
		}
		dirHashes = snap.Hashes
	}

	rd, err := newRedirector(cfg, apiProv, routerMetrics)
	if err != nil {
		store.Close() //nolint:errcheck
		return nil, err
	}
	apiProv = redirect.Wrap(rd, apiProv, keyRegistry)

	// Persistent dynamic key registry (--key-store=badger): a warm-start
	// cache of the upstream key-sync service in its own BadgerDB, so a
	// restarted router serves keys before key-sync re-pushes. Restored keys
	// get the same admission check the admin handlers apply on writes,
	// against the policies in force now. On an unreadable snapshot the
	// router aborts startup (fail closed — see wireKeyStore).
	admitRestored := func(e auth.DynamicKeyEntry) error {
		return ValidateAdmissionInvariants(gatherPolicies(effectiveGlobal, namedPolicies), []auth.APIKeyEntry{dynamicEntryAsAPIKey(e)})
	}
	if err := wireKeyStore(cfg, keyRegistry, admitRestored); err != nil {
		store.Close()   //nolint:errcheck
		return nil, err // wireKeyStore's errors already carry the "key store:" prefix
	}
	// From here on, any failed return must also close the key store (it holds
	// the BadgerDB directory lock and its retry goroutine).
	newOK := false
	defer func() {
		if !newOK && keyRegistry != nil {
			keyRegistry.CloseKeyStore() //nolint:errcheck
		}
	}()
	if keyRegistry != nil {
		routerMetrics.RegisterKeysComplete(keyRegistry.Complete)
		routerMetrics.RegisterKeysWaiting(func() metrics.KeysWaitingSample {
			listed, pending, refused, released := keyRegistry.Waiting()
			return metrics.KeysWaitingSample{ListReceived: listed, Pending: pending, Refused: refused, Released: released}
		})
	}
	if keyRegistry != nil && cfg.KeyStoreBackend == "badger" {
		routerMetrics.RegisterKeyStore(func() metrics.KeyStoreSample {
			st := keyRegistry.KeyStoreStatus()
			return metrics.KeyStoreSample{
				PersistErrors:       st.PersistErrors,
				LastPersistSuccess:  st.LastPersistSuccess,
				Dirty:               st.Dirty,
				RestoredKeys:        st.RestoredKeys,
				RestoredSnapshotAge: st.RestoredSnapshotAge,
				Restored:            st.Restored,
				Confirmed:           st.Confirmed,
				SkippedEntries:      st.SkippedEntries,
				Degraded:            st.Degraded,
			}
		})
	}

	// Admission invariants that span the policy and auth configs (e.g. a
	// serverless key's input bucket must cover one maximum-size prompt). Neither
	// loader can check these alone, so they run here where both configs are in
	// hand. Re-reads auth.yaml (small, already proven parseable above) for the
	// raw key list.
	if err := checkAdmissionConfig(cfg, effectiveGlobal, namedPolicies); err != nil {
		store.Close() //nolint:errcheck
		return nil, fmt.Errorf("admission config: %w", err)
	}

	// Build the rate limiter. When QuotaBackend is "badger", pass the storage
	// instance so token counters are persisted across restarts.
	var quotaStore auth.DailyQuotaStore
	if cfg.QuotaBackend == "badger" {
		quotaStore = store // *BadgerStorage implements DailyQuotaStore
	}
	rateLimiter, err := auth.NewRateLimiter(cfg, quotaStore)
	if err != nil {
		store.Close() //nolint:errcheck
		return nil, fmt.Errorf("rate limiter: %w", err)
	}
	// Wire the flush-error counter so diskDB write failures increment
	// hivenet_quota_backend_errors_total instead of being silently dropped.
	type flushErrorReporter interface{ SetOnFlushError(func()) }
	if r, ok := rateLimiter.(flushErrorReporter); ok {
		r.SetOnFlushError(routerMetrics.QuotaBackendError)
	}

	r := &Router{
		cfg:                  cfg,
		storage:              store,
		sessionManager:       sessionManager,
		jwtValidator:         jwtValidator,
		grpcCert:             grpcCert,
		grpcCerts:            grpcCerts,
		agentTokens:          agentTokens,
		adminCerts:           adminCerts,
		httpCerts:            httpCerts,
		agents:               agents,
		executor:             executor,
		prefixIndex:          prefixIx,
		requestQueue:         requestQueue,
		metrics:              routerMetrics,
		counters:             counters,
		hardware:             hardwareStore,
		enginePunctual:       enginePunctualStore,
		registrationNotifier: registrationNotifier,
		policyDirHashes:      dirHashes,
		apiAuth:              auth.NewAtomicProvider(apiProv),
		adminAuth:            auth.NewAtomicProvider(adminProv),
		rateLimiter:          rateLimiter,
		minuteLimiter:        auth.NewMinuteRateLimiter(),
		occupancy:            admission.NewController(cfg.AdmitFraction, cfg.AdmitParkTimeout),
		// Per-key occupancy share: no admit fraction (it is fairness, not box
		// safety) and no parking (a per-key breach is denied immediately).
		keyAdmission: admission.NewController(1.0, 0),
		keyRegistry:  keyRegistry,
		redirect:     rd,
		salter:       salter,
	}
	r.wake, r.demandFeed = newWakeHolder(cfg, rd, agents, routerMetrics)
	// Over-budget requests wait in a per-model queue (--admission-queue-depth,
	// by default --queue-depth) for room before a 429: half the request timeout
	// at most, so an admitted request keeps at least the other half to run
	// instead of a 504 right after.
	admissionDepth := cfg.AdmissionQueueDepth
	if admissionDepth < 0 {
		admissionDepth = cfg.QueueDepth
	}
	r.occupancy.SetQueue(admissionDepth, cfg.RequestTimeout/2, routerMetrics.AdmissionQueueDepthUpdated)
	// hivenet_cache_isolation_enabled always; the gap count while the router
	// isolates tenants, computed at every scrape from the registry.
	if r.promisesCacheIsolation() {
		routerMetrics.SetCacheIsolation(r.salter != nil, r.cacheIsolationGapCounts)
	} else {
		routerMetrics.SetCacheIsolation(false, nil)
	}
	if err := r.setupShared(); err != nil {
		store.Close() //nolint:errcheck
		return nil, err
	}
	if err := r.setupBilling(); err != nil {
		store.Close() //nolint:errcheck
		return nil, err
	}
	// Refresh tenant quota gauges whenever the dynamic key registry changes,
	// so the Grafana $tenant_id variable picks up newly-pushed keys without
	// waiting for the first request from each tenant.
	if r.keyRegistry != nil {
		r.keyRegistry.SetOnChange(r.keysChanged)
		// Seed the gauges once for keys restored from the key store: wireKeyStore
		// ran before this wiring existed, so the restore's onChange fired nil.
		if _, entries := r.keyRegistry.Snapshot(); len(entries) > 0 {
			r.keysChanged(nil)
		}
	}
	// Open the semantic decision log here, before Start launches any goroutine,
	// so the field is written once and only read afterwards (no data race with
	// Close on the signal goroutine). A failure disables the log, not the router.
	if cfg.SemanticDecisionLog != "" {
		dl, err := semantic.OpenDecisionLog(cfg.SemanticDecisionLog, cfg.SemanticDecisionLogBuffer)
		if err != nil {
			log.Errorf("semantic decision log disabled: %v", err)
		} else {
			r.decisionLog = dl
			routerMetrics.RegisterSemanticDecisionLog(dl.Dropped, dl.WriteErrors)
		}
	}
	newOK = true
	return r, nil
}

// Start starts the router
func (r *Router) Start() (err error) {
	log.Info("Starting Hivenet Router...")

	// Bind the HTTP API port and the admin listener before anything else
	// runs: a port that cannot be bound refuses the start (the process exits
	// non-zero), instead of a router that serves gRPC and libp2p without its
	// HTTP or admin API. They are served at the end of Start.
	server := r.newHTTPServer()
	if err := server.Listen(); err != nil {
		server.Close()
		return err
	}
	r.apiServer.Store(server)
	defer func() {
		if err != nil {
			// A later step failed: release the ports bound above.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = server.Shutdown(ctx)
			cancel()
			server.Close()
		}
	}()

	// Create libp2p host.
	// When P2PAnnounceAddr is set (e.g. behind Docker/NAT), AddrsFactory overrides
	// the addresses advertised to agents so they receive the public address instead
	// of the internal Docker/loopback address returned by the OS.
	listenAddr := fmt.Sprintf("/ip4/%s/tcp/%s", r.cfg.P2PListenAddr, r.cfg.P2PPort)
	p2pOpts := []libp2p.Option{libp2p.ListenAddrStrings(listenAddr)}
	if r.cfg.P2PAnnounceAddr != "" {
		announceMA, err := multiaddr.NewMultiaddr(r.cfg.P2PAnnounceAddr)
		if err != nil {
			return fmt.Errorf("invalid --p2p-announce-addr %q: %w", r.cfg.P2PAnnounceAddr, err)
		}
		p2pOpts = append(p2pOpts, libp2p.AddrsFactory(func(_ []multiaddr.Multiaddr) []multiaddr.Multiaddr {
			return []multiaddr.Multiaddr{announceMA}
		}))
		log.Infof("libp2p announce address override: %s", r.cfg.P2PAnnounceAddr)
	}

	// Configure the libp2p resource manager. We keep the memory- and
	// stream-scaled default scope limits (which still impose a real global
	// ceiling) but raise the per-source-IP connection limit. go-libp2p defaults
	// that limit to 8 connections per /32 IPv4 (and /56 IPv6); that is far too
	// low here because every agent reaches the router through a single shared
	// NAT/egress IP, so they all land in the same prefix bucket and the 9th
	// agent's Noise handshake is reset. P2PMaxConnsPerIP lifts the ceiling for
	// this trusted, authenticated fleet (agents pass JWT auth before they dial).
	rcMgrLimits := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&rcMgrLimits)
	resourceManager, err := rcmgr.NewResourceManager(
		rcmgr.NewFixedLimiter(p2p.UnlimitedStreams(rcMgrLimits.AutoScale(), false)),
		rcmgr.WithLimitPerSubnet(
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 32, ConnCount: r.cfg.P2PMaxConnsPerIP}},
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 56, ConnCount: r.cfg.P2PMaxConnsPerIP}},
		),
	)
	if err != nil {
		return fmt.Errorf("failed to create libp2p resource manager: %w", err)
	}
	// Wrap so a per-source-IP rejection produces an actionable WARN; the limiter
	// is otherwise silent (no log/metric/trace), leaving only the agent-side
	// Noise handshake error as a signal.
	loggingRM := newLoggingResourceManager(resourceManager, r.cfg.P2PMaxConnsPerIP)
	p2pOpts = append(p2pOpts, libp2p.ResourceManager(loggingRM))

	p2pHost, err := libp2p.New(p2pOpts...)
	if err != nil {
		return fmt.Errorf("failed to create libp2p host: %w", err)
	}
	r.p2pHost = p2pHost

	// Release the libp2p peer slot immediately when the last connection to an
	// agent closes, instead of waiting up to RemoveAfter (30s) for the health
	// monitor to call ClosePeer. Without this, a peer that drops and reconnects
	// quickly can hit the resource manager's per-peer connection limit while the
	// stale scope is still open, causing every reconnect attempt to be rejected
	// with an immediate TCP FIN before the Noise handshake.
	r.p2pHost.Network().Notify(&libp2pnet.NotifyBundle{
		// A new connection from an agent: see agentJoined.
		ConnectedF: func(_ libp2pnet.Network, conn libp2pnet.Conn) {
			if r.agents.Get(conn.RemotePeer()) != nil {
				r.agentJoined()
			}
		},
		DisconnectedF: func(n libp2pnet.Network, conn libp2pnet.Conn) {
			peerID := conn.RemotePeer()
			if len(n.ConnsToPeer(peerID)) != 0 {
				return
			}
			// Fire the "unregistered" registration event before the slot is
			// closed — the watcher gets sub-second loss detection (<1s libp2p
			// drop notification vs. the 30s reaper). The agent stays in
			// AgentRegistry, but it leaves the routing pool now: the router
			// never dials agents, so without a connection it cannot serve, and
			// waiting for the missed-heartbeat timeout would route requests to
			// it (and keep a model scaled to zero from being held) for up to
			// UnhealthyAfter. Its next heartbeat after reconnecting marks it
			// healthy again. A disconnect is not counted as an agent failure: a
			// scale-down closes the connection on purpose. The reaper publishes
			// a second "unregistered" later — the watcher's 1s debounce
			// collapses the pair to one annotation write.
			r.agentDisconnected(peerID)
			go func() {
				// Re-check inside the goroutine: the peer may have reconnected
				// between the outer check and this execution. Closing a live
				// connection here would cause the exact flapping we are fixing.
				if len(n.ConnsToPeer(peerID)) == 0 {
					n.ClosePeer(peerID) //nolint:errcheck
				}
			}()
		},
	})

	// Create libp2p HTTP host.
	// All agent management endpoints are registered under a single protocol so
	// that agents can use one NamespacedClient for both /register and /heartbeat.
	r.httpHost = &p2phttp.Host{StreamHost: r.p2pHost}
	// libp2p creates its peer-metadata cache lazily and without a lock on the
	// first NamespacedClient call, so concurrent first requests to a new agent
	// race on it. Create it here, before any request.
	r.httpHost.SetPeerMetadata(r.p2pHost.ID(), p2phttp.PeerMeta{})

	mux := http.NewServeMux()
	mux.HandleFunc("/register", r.handleAgentRegister)
	mux.HandleFunc("/heartbeat", r.handleAgentHeartbeat)
	mux.HandleFunc("/routing-signals", r.handleRoutingSignals)
	mux.HandleFunc("/prefix-state", r.handlePrefixState)
	r.httpHost.SetHTTPHandler(routerProtocolID, mux)

	go r.httpHost.Serve() //nolint:errcheck

	log.Infof("libp2p address: %s", p2p.GetP2PAddress(r.p2pHost))

	// The router-wide provider keys served the removed fallback_provider:
	// a client's external fallback is its own provider account (BYOK).
	for _, env := range r.cfg.IgnoredProviderKeyEnvs {
		log.Warnf("%s is set but ignored: the operator's provider fallback (fallback_provider) was removed; give each client's API key an external_fallback (bring your own key) instead", env)
	}

	// Create request processor now that httpHost is ready
	r.processor = NewRequestProcessor(r.requestQueue, r.executor, r.httpHost, r.metrics, r.counters, r.cfg.MaxConcurrentForwards, r.rateLimiter,
		WithCacheSalter(r.salter),
		WithMaxResponseBytes(r.cfg.MaxAgentResponseBytes),
		WithForwardShare(r.forwardShare),
		WithForwardCeiling(r.cfg.MaxForwards),
		WithForwardSlotWait(r.cfg.ForwardSlotWait),
		WithOnAgentRouted(func(poolKey string) {
			if r.demandFeed != nil {
				r.demandFeed.MarkRouted(poolKey)
			}
		}),
		WithOnAgentSent(func(poolKey string) {
			if r.demandFeed != nil {
				r.demandFeed.MarkSent(poolKey)
			}
		}),
		WithPrefixKeys(prefixKeys(r.cfg, r.salter)),
		WithPrefixScope(prefixScope(r.salter)),
		WithProviderBaseURLs(r.cfg.ProviderBaseURLs),
		WithPrefixCheck(func(agent peer.ID, model string, blocks []uint64, at int64, actual int) {
			// Wait for the engine's cache events that may have evicted the
			// blocks before the request reached it (sent in batches every
			// 100 ms, after the engine's next step).
			time.AfterFunc(prefixCheckDelay, func() {
				if res := r.prefixIndex.CheckClaim(model, agent, blocks, at, actual); res != "" {
					r.metrics.PrefixChecked(model, res)
				}
			})
		}))

	// Watch for SIGHUP to reload the policy file from disk without restarting.
	go r.watchPolicyReload()

	processorCtx, processorCancel := context.WithCancel(context.Background())
	r.processorCancel = processorCancel

	if bs, ok := r.storage.(*storage.BadgerStorage); ok {
		bs.StartGC(processorCtx, r.cfg.FlushPeriod)
		log.Infof("BadgerDB GC started (interval: %v)", r.cfg.FlushPeriod)
	}

	r.counters.StartPeriodicFlush(processorCtx, r.cfg.UniversalFlushInterval)
	log.Infof("Universal counters periodic flush started (interval: %v)", r.cfg.UniversalFlushInterval)

	if bl, ok := r.rateLimiter.(*auth.BadgerLimiter); ok {
		bl.StartPeriodicFlush(processorCtx, r.cfg.UniversalFlushInterval)
		log.Infof("Quota BadgerLimiter periodic flush started (interval: %v)", r.cfg.UniversalFlushInterval)
	}

	if r.shared != nil {
		r.shared.SetPeerID(r.p2pHost.ID().String())
		r.shared.Start(processorCtx)
		for _, c := range r.credits {
			c.Start(processorCtx)
		}
		// With or without the salt: a router without it is reported by
		// the others (and reports them).
		go r.checkSaltFingerprints(processorCtx)
	}
	go r.publishTenantUsage(processorCtx)
	go r.watchAdminTokens(processorCtx)
	go r.watchMetricsToken(processorCtx)
	r.metrics.RegisterCredentialFile("admin_tokens", func() metrics.CredentialFileSample {
		p, ok := r.adminAuth.Load().(*auth.ScopedAdminProvider)
		if !ok {
			return metrics.CredentialFileSample{}
		}
		st := p.Status()
		return metrics.CredentialFileSample{Loaded: true, Entries: st.Names, Digest: st.Digest, LastRead: st.LastRead, Failures: st.Failures}
	})
	r.metrics.RegisterCredentialFile("metrics_token", func() metrics.CredentialFileSample {
		if r.cfg.MetricsBearerTokenFile == "" {
			return metrics.CredentialFileSample{}
		}
		last, _ := r.metricsTokenRead.Load().(time.Time)
		// No digest: this file holds the tokens themselves.
		return metrics.CredentialFileSample{Loaded: true, Entries: r.metrics.MetricsTokens(), LastRead: last, Failures: r.metricsTokenFailed.Load()}
	})
	go r.watchAgentTokens(processorCtx)
	go r.renewReplicaClaims(processorCtx)
	r.registerAgentTokenMetrics()
	if r.grpcCerts != nil {
		go r.grpcCerts.Run(api.CertReloadInterval, processorCtx.Done())
	}
	// A reservation an exit path forgot to release would hold its budget
	// forever, with or without a shared store.
	go r.reapLeakedReservations(processorCtx)
	r.metrics.ServeMetrics(r.cfg.MetricsPort, r.cfg.MetricsBearerToken)
	r.keysChanged(nil)
	go r.startGRPCServer()
	go r.healthMonitor(processorCtx)
	fs := r.processor.Slots()
	r.metrics.RegisterLoad(metrics.LoadSources{
		InFlight: r.AdmittedInFlight,
		Held:     r.wake.Held, // nil holder (hold at zero off): 0
		Draining: r.Draining,
		Ready:    r.Ready,
		Slots: func() (inUse, overflow, limit, waiting int) {
			inUse, overflow, _ = fs.InUse("")
			return inUse, overflow, fs.Limit(), fs.Waiting()
		},
		SlotCeiling: fs.Ceiling,
	})
	go r.processor.Start(processorCtx)
	go r.runPrefixIndex(processorCtx)
	if r.demandFeed != nil {
		go r.demandFeed.Run(processorCtx)
	}
	go r.serveHTTP(server)

	if r.keyRegistry != nil && r.cfg.ReadyMaxSnapshotAge > 0 {
		go r.stampKeyStore(processorCtx)
	}

	go func() {
		t := time.NewTicker(5 * time.Minute)
		defer t.Stop()
		for range t.C {
			if n := r.sessionManager.CleanupExpired(); n > 0 {
				log.Infof("Session GC: removed %d expired sessions", n)
			}
			if n := r.sweepLimiterState(); n > 0 {
				log.Infof("Limiter GC: removed %d idle rate/occupancy entries", n)
			}
		}
	}()

	log.Info("Router ready — waiting for agents to connect...")

	select {}
}

// ErrCloseTimeout is returned by CloseWithTimeout when a disk-bound step
// (counter flushes, billing close, side-store closes, storage close) did not finish within
// its budget and was abandoned. It is expected on a faulted storage volume.
//
// The abandoned step keeps running in its goroutine: the caller must exit the
// process after this error rather than reuse the router or reopen its stores.
var ErrCloseTimeout = errors.New("close: disk-bound steps abandoned, budget exceeded (storage faulted?)")

// Close shuts the router down, waiting as long as storage needs (the legacy
// contract every existing caller and test relies on).
func (r *Router) Close() error {
	return r.CloseWithTimeout(0)
}

// CloseWithTimeout shuts the router down with a budget for each disk-bound
// stage. budget <= 0 means unbounded: every step runs to completion, no matter
// how long a faulted volume takes to answer. With a positive budget a faulted
// volume can never hold the process past the container's termination grace (a
// router whose store was frozen sat "Terminating" until the thaw, then
// SIGKILLed with 137). Each stage has its own budget rather than sharing one,
// so a slow-but-healthy flush can never starve a later stage into a false
// "faulted" skip.
//
//  1. counter flushes + periodic-flush wait (budget)
//  2. billing gate close (Gate.CloseBudget, not budget: it must wait for
//     running requests and one in-flight usage POST, then spool the unshipped
//     usage; cutting it at budget would lose billed usage)
//  3. side-store closes: decision log, access-log drain, key store (budget);
//     these write files and may share the faulted volume
//  4. storage close (budget), skipped when stage 1 timed out: closing under a
//     still-running flush goroutine can panic ("DB closed")
//
// libp2p is closed unbounded; the shared-store credit release has its own 2s
// timeout. The caller's worst case is therefore 3×budget plus the billing
// budget plus about 2s, on top of whatever it spends before and after (see
// storageCloseBudget in cmd/router).
func (r *Router) CloseWithTimeout(budget time.Duration) error {
	log.Info("Shutting down router...")

	// Stage 1: flush all in-process counters to diskDB before stopping
	// anything, stop the processor and periodic-flush goroutines, then wait
	// for the periodic-flush goroutine to exit.
	flushOK := runBounded(budget, "counter flush", func() {
		if r.counters != nil {
			log.Info("Flushing universal counters to diskDB...")
			r.counters.FlushAll()
		}
		if bl, ok := r.rateLimiter.(*auth.BadgerLimiter); ok {
			log.Info("Flushing quota counters to diskDB...")
			bl.Flush()
		}
		if r.processorCancel != nil {
			r.processorCancel()
		}
		if r.counters != nil {
			r.counters.WaitFlush()
		}
	})
	if !flushOK && r.processorCancel != nil {
		// The stuck flush never reached the cancel: stop the processor and
		// periodic-flush goroutines here so they do not keep running against
		// the components torn down below. Cancel is idempotent.
		r.processorCancel()
	}

	// Close libp2p host and all associated streams.
	if r.p2pHost != nil {
		r.p2pHost.Close()
	}

	// No request can reach an agent any more: hand the occupancy credits back
	// to the other routers, publish the usage admitted since the last sync,
	// and disconnect from the shared store.
	if r.shared != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		for _, c := range r.credits {
			c.ReleaseAll(ctx)
		}
		cancel()
		r.shared.Close()
	}

	// Stage 2: billing. No request can reach an agent any more: give running
	// requests a short grace to finish with their exact counts, close the rest
	// as interrupted (not billed), put the unshipped usage in the spool and
	// drain it once. It has its own budget, long enough for that, and not
	// unbounded: the spool shares the volume that may be faulted.
	billingOK := true
	if r.billing != nil {
		var billingBudget time.Duration
		if budget > 0 {
			billingBudget = r.billing.CloseBudget()
		}
		billingOK = runBounded(billingBudget, "billing close", r.billing.Close)
	}

	// Stage 3: file-backed side stores. They may live on the same volume as
	// storage, so they are bounded too.
	sideOK := runBounded(budget, "side-store close", func() {
		// Flush the semantic decision log (nil-safe). The HTTP server is
		// still serving here; DecisionLog.Write is safe after Close and drops
		// the record.
		if err := r.decisionLog.Close(); err != nil {
			log.Warnf("closing semantic decision log: %v", err)
		}
		// Stop the HTTP server's bounded access-log drain goroutine. The HTTP
		// server itself is stopped by the process exiting; closing the writer
		// here stops its goroutine and flushes what it can.
		if s := r.apiServer.Load(); s != nil {
			s.Close()
		}
		// Close the dynamic key store (nil-safe; stops its background retry).
		// Admin mutations still arriving are applied in memory and answered 503.
		if r.keyRegistry != nil {
			if err := r.keyRegistry.CloseKeyStore(); err != nil {
				log.Warnf("closing key store: %v", err)
			}
		}
	})

	// Stage 4: close storage, but only if the flushes finished: closing under
	// a still-running (stuck) flush goroutine can panic ("DB closed"), and a
	// storage close on a frozen volume would block as long as the flush did.
	if !flushOK {
		log.Warn("skipping storage close: the counter flush is still running")
		return ErrCloseTimeout
	}
	var closeErr error
	if !runBounded(budget, "storage close", func() { closeErr = r.storage.Close() }) {
		return ErrCloseTimeout
	}
	// A stage timeout must not hide behind a storage error (or the reverse):
	// report both.
	var timedOut error
	if !billingOK || !sideOK {
		timedOut = ErrCloseTimeout
	}
	return errors.Join(closeErr, timedOut)
}

// runBounded runs fn and waits for it up to budget (budget <= 0: unbounded).
// It reports whether fn finished; on timeout fn keeps running in its
// goroutine and a warning names the stage. Results fn writes must only be
// read when runBounded returned true.
func runBounded(budget time.Duration, stage string, fn func()) bool {
	if budget <= 0 {
		fn()
		return true
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	t := time.NewTimer(budget)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		log.Warnf("%s did not complete within %v — storage likely faulted; abandoning it", stage, budget)
		return false
	}
}

// startGRPCServer initializes and runs the gRPC auth server.
func (r *Router) startGRPCServer() {
	authServer := grpc.NewAuthServer(
		r.cfg,
		r.jwtValidator,
		r.sessionManager,
		r.p2pHost,
	)
	authServer.SetSiteRouters(r.siteRouters)
	if r.agentTokens != nil {
		authServer.SetAgentTokens(r.agentTokens, r.metrics.AgentAuthRefused)
	}
	if err := grpc.StartServer(r.cfg.GRPCPort, authServer, r.grpcCert); err != nil {
		log.Errorf("gRPC server error: %v", err)
	}
}

// drainProgress is how often Drain logs the requests still in progress.
const drainProgress = 10 * time.Second

// drainIdleCheck is how often Drain checks whether any inference request is
// left, and drainIdleClose how long it waits once none is before it closes
// the connections that carry none: a connection a client or proxy opened in
// advance counts as busy for the HTTP server for a few seconds, and would
// hold the shutdown for nothing.
const (
	drainIdleCheck = 100 * time.Millisecond
	drainIdleClose = time.Second
)

// Drain shuts the HTTP API down for a process exit: it reports not ready at
// once and ends the registration feed, goes on serving for delay (so the
// requests a load balancer still sends before it learns the router is
// leaving are served, not refused), then stops accepting requests, and waits
// up to grace for the inference requests in progress (streams, held
// requests) to finish, logging every 10 s how many remain. Once none is left
// it ends the demand feed and closes the idle connections, and returns. At
// grace, or when ctx ends (a second signal), the remaining connections are
// closed; ctx also ends the delay.
func (r *Router) Drain(ctx context.Context, delay, grace time.Duration) {
	s := r.apiServer.Load()
	if s == nil {
		return
	}
	s.StartDrain()
	if delay > 0 {
		log.Infof("draining: not ready from now on; still accepting requests for %v, the time for load balancers to stop sending them here", delay)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
	}
	log.Infof("draining: waiting up to %v for %d inference requests in progress", grace, s.InferenceInFlight())
	start := time.Now()
	graceCtx, cancelGrace := context.WithTimeout(ctx, grace)
	defer cancelGrace()
	shutdownCtx, idle := context.WithCancel(graceCtx)
	defer idle()
	done := make(chan error, 1)
	go func() { done <- s.Shutdown(shutdownCtx) }()

	tick := time.NewTicker(drainProgress)
	defer tick.Stop()
	check := time.NewTicker(drainIdleCheck)
	defer check.Stop()
	var idleSince time.Time
	for {
		select {
		case err := <-done:
			switch {
			case err == nil:
				log.Infof("drained after %v", time.Since(start).Round(time.Millisecond))
			case ctx.Err() != nil:
				log.Warnf("drain stopped after %v by a second signal: the requests still in progress were closed", time.Since(start).Round(time.Second))
			case graceCtx.Err() != nil:
				log.Warnf("drained after %v: requests still in progress at --drain-grace were closed", time.Since(start).Round(time.Second))
			default:
				log.Infof("drained after %v (idle connections closed)", time.Since(start).Round(time.Millisecond))
			}
			return
		case <-check.C:
			if s.InferenceInFlight() > 0 {
				idleSince = time.Time{}
				continue
			}
			if idleSince.IsZero() {
				idleSince = time.Now()
				s.EndDemandFeed()
			} else if time.Since(idleSince) >= drainIdleClose {
				idle()
			}
		case <-tick.C:
			log.Infof("draining: %d inference requests still in progress after %v", s.InferenceInFlight(), time.Since(start).Round(time.Second))
		}
	}
}

// Draining reports whether the router is shutting down (Drain).
func (r *Router) Draining() bool {
	s := r.apiServer.Load()
	return s != nil && s.Draining()
}

// InferenceInFlight returns how many inference requests the HTTP API is
// serving, holding or streaming now (0 before it starts).
func (r *Router) InferenceInFlight() int64 {
	if s := r.apiServer.Load(); s != nil {
		return s.InferenceInFlight()
	}
	return 0
}

// AdmittedInFlight returns how many inference requests that passed the quota
// the router serves, holds or streams now: its load.
func (r *Router) AdmittedInFlight() int64 {
	if s := r.apiServer.Load(); s != nil {
		return s.AdmittedInFlight()
	}
	return 0
}

// Ready reports whether the router's /ready answers 200 now; false before
// the HTTP API is up.
func (r *Router) Ready() bool {
	s := r.apiServer.Load()
	return s != nil && s.Ready()
}

// ShutdownHTTP stops the HTTP server and waits (bounded by ctx) for in-flight
// requests to finish, so every served request writes its audit line before
// SyncAuditLog closes the audit writer. Safe to call before the server exists.
func (r *Router) ShutdownHTTP(ctx context.Context) {
	if s := r.apiServer.Load(); s != nil {
		_ = s.Shutdown(ctx)
	}
}

// serveHTTP serves the HTTP API (and the admin listener) on the listeners
// Start bound.
func (r *Router) serveHTTP(server *api.Server) {
	if err := server.Start(); err != nil {
		log.Errorf("HTTP server error: %v", err)
		// A router without its HTTP or admin API serves nobody and nothing
		// brings the listener back: end the process, its supervisor restarts it.
		if r.onFatal != nil {
			r.onFatal(err)
		}
	}
}

// SetOnFatal sets what runs when the HTTP API or the admin listener stops
// while the router runs. Call it before Start.
func (r *Router) SetOnFatal(fn func(error)) { r.onFatal = fn }

// newHTTPServer builds the Gin HTTP API server, with its admin listener when
// --admin-addr is set.
func (r *Router) newHTTPServer() *api.Server {
	// Guard the reset callback: pass nil when no counter store is configured so the
	// admin endpoint returns its clean "not available" 503 instead of panicking on a
	// nil receiver. (r.counters is non-nil on all normal paths.)
	var resetMetrics func() error
	if r.counters != nil {
		resetMetrics = r.counters.ResetAll
	}
	// The global occupancy controller publishes its Σw/count/budget as gauges.
	r.occupancy.SetObserver(r.metrics.SetAdmissionOccupancy)
	handlers := api.NewHandlers(
		r.storage,
		r,
		r.requestQueue,
		r.cfg.RequestTimeout,
		r.executor,
		r.metrics.PolicyReload,
		r.rateLimiter,
		func(mc api.MetricContext) {
			r.metrics.TenantTokenLimited(mc.TenantID, mc.KeyID, mc.DeploymentID, mc.Phase)
			r.metrics.TenantRequestFailed(mc.TenantID, mc.KeyID, mc.DeploymentID, mc.Model)
		},
		func(mc api.MetricContext) {
			r.metrics.TenantSetLastRequestTimestamp(mc.TenantID, mc.KeyID, mc.DeploymentID)
		},
		func(mc api.MetricContext, seconds float64) {
			r.metrics.TenantObserveRequestDuration(mc.TenantID, mc.KeyID, mc.DeploymentID, mc.Model, seconds)
		},
		r.metrics.ObserveRequestDuration,
		r.keyRegistry,
		resetMetrics,
		r.agents.CountHealthyByModel,
		r, // RegistrationFeed — Router implements SubscribeRegistration
		r.occupancy,
		r.EnginePressureForModel,
		r.keyAdmission,
		r.minuteLimiter,
		r.metrics.AdmissionRejected,
		tokenizer.NewEstimator(),
	)
	handlers.SetHealthyInScope(r.agents.CountHealthyByModelInScope)
	handlers.SetImageEstimator(tokenizer.NewImageEstimator(r.cfg.ImageTokensDefault), r.metrics.ImageTokenEstimate)
	// Admission, wake and quota are sized per pool: a reserved pool's
	// replicas never count for the shared pool, and the reverse.
	r.metrics.RegisterPoolReplicas(r.agents.HealthyByPool)
	handlers.SetPoolSignals(api.PoolSignals{
		Healthy:    r.agents.CountHealthyInPool,
		KVCapacity: r.EngineKVCapacityForPool,
		Pressure:   r.EnginePressureForPool,
	})
	handlers.SetResolver(semantic.NewResolver(semantic.NewPinStore(r.cfg.SemanticPinMax, r.cfg.SemanticPinMaxPerKey)))
	handlers.SetSemanticObserver(r.metrics.SemanticDecision)
	handlers.SetKeyPushRejectedObserver(r.metrics.APIKeyPushRejected)
	handlers.SetPolicyKeyCheck(r.checkAdmissionAgainstKeys)
	if r.decisionLog != nil { // opened in NewRouter; nil = disabled
		handlers.SetDecisionLog(r.decisionLog)
	}
	handlers.SetRedirect(r.redirect) // nil = cross-site redirect disabled
	if r.cfg.AdmitFromEngineKV {
		handlers.SetEngineKVCapacity(r.EngineKVCapacityForModel)
	}
	handlers.SetDefaultMaxInflight(r.cfg.DefaultMaxInflightPerReplica)
	if r.wake != nil { // nil = hold at zero disabled
		gate := r.wakeGate()
		if gate != nil && r.demandFeed != nil {
			// A shared pool that comes up here ends its wake, even when no
			// request held here is released (the one that started it left,
			// or every hold expired): its next wake from zero counts again.
			r.demandFeed.SetOnWoken(func(poolKey string) {
				if _, pool := domain.SplitPoolKey(poolKey); pool == domain.SharedPool {
					go gate.Woken(context.Background(), poolKey)
				}
			})
		}
		handlers.SetWake(r.wake, api.WakeConfig{
			Budget:             r.cfg.WakeHoldBudget,
			KeepAlive:          r.cfg.WakeKeepAlive,
			Gate:               gate,
			OnWakeLimitRefused: r.metrics.WakeLimitRefused,
			OnWakeStarted:      func(model string) { r.metrics.WakeStarted(model, domain.SharedPool) },
		})
		handlers.SetDemandFeed(r)
	}
	handlers.SetIsolation(api.Isolation{
		RequireModelAllowlist: r.cfg.RequireModelAllowlist,
		HideAgentIdentity:     r.cfg.HideAgentIdentity,
	})
	if r.cfg.ReadyWhenSynced {
		handlers.SetReadiness(r.syncReadiness())
		r.readyMetrics.Do(func() {
			r.metrics.RegisterReadiness(
				func() string { return readinessLabel[*r.readyWaiting.Load()] },
				func() int { return int(r.readyAgentsMissing.Load()) })
		})
	}
	if r.billing != nil {
		handlers.SetBilling(r.billing)
	}
	server := api.NewServer(handlers, r.cfg.HTTPPort, r.apiAuth, r.adminAuth, r.rateLimiter, r.metrics, r.agents.CountHealthyByModel, r.cfg.MaxRequestBytes)
	// Checked at startup (config.ValidateTrustedProxies): cannot fail here.
	if err := server.SetTrustedProxies(r.cfg.TrustedProxies); err != nil {
		log.Errorf("trusted proxies: %v", err)
	}
	if r.cfg.AdminAddr != "" {
		server.SetAdminListener(r.cfg.AdminAddr, r.adminCerts)
	}
	if r.httpCerts != nil {
		server.SetHTTPTLS(r.httpCerts)
	}
	server.SetClientTimeouts(r.cfg.ClientBodyTimeout, r.cfg.ClientWriteTimeout)
	server.SetAdminStreamRecheckInterval(r.cfg.AdminStreamRecheck)
	// Probes reach /health and /ready on the metrics port too, in plain
	// HTTP, so the HTTP API port need not be open to them.
	r.metrics.SetHealthHandler(server.HealthHandler())
	return server
}

// wakeGate returns the wake limits (--wake-limit-per-owner,
// --wake-limit-total), counted site-wide through the shared store when one
// is configured; nil when neither limit is set.
func (r *Router) wakeGate() *wake.Gate {
	if r.cfg.WakeLimitPerOwner <= 0 && r.cfg.WakeLimitTotal <= 0 {
		return nil
	}
	var site wake.SiteWakes // a nil *shared.Store must stay a nil interface
	if r.shared != nil {
		site = r.shared
	}
	return wake.NewGate(r.cfg.WakeLimitPerOwner, r.cfg.WakeLimitTotal, site, r.wake.Pending)
}

// limiterIdleTTL is how long an occupancy state must sit empty before the GC
// evicts it. Rate buckets need no TTL (a full bucket is evicted on sight —
// refill makes that lossless); occupancy states are evicted only once idle
// well past any admit/park/release cycle.
const limiterIdleTTL = 15 * time.Minute

// sweepLimiterState evicts idle per-key/per-tenant limiter state — RPM and
// daily buckets, ITPM/OTPM buckets, and occupancy counters — returning the
// total removed. These maps grow with every key×model pair that ever made a
// request and are never cleared by traffic, so without this sweep memory grows
// without bound when keys are minted programmatically (e.g. one key per user
// session via the admin API). Eviction is lossless: buckets are only removed
// when full (identical to the fresh bucket the next request creates) or when
// their UTC day has passed, and occupancy states only when they hold nothing
// in flight. Usage history is unaffected — cumulative token accounting lives
// in the Prometheus tenant counters and the audit log, never in these maps.
func (r *Router) sweepLimiterState() int {
	n := 0
	if s, ok := r.rateLimiter.(interface{ SweepIdle() int }); ok {
		n += s.SweepIdle()
	}
	if r.minuteLimiter != nil {
		n += r.minuteLimiter.SweepIdle()
	}
	if r.occupancy != nil {
		n += r.occupancy.SweepIdle(limiterIdleTTL)
	}
	if r.keyAdmission != nil {
		n += r.keyAdmission.SweepIdle(limiterIdleTTL)
	}
	return n
}

// checkAdmissionAgainstKeys validates proposed policies against the API keys
// in force and about to be — the static keys serving traffic now, the
// static list on disk (which the next auth reload loads), and the dynamic
// registry — so a policy reload or an admin API policy push cannot
// introduce a serverless key whose input bucket no longer covers a model's
// context, regardless of how that key was created. An auth.yaml that cannot
// be read is logged and left out, so an unrelated auth.yaml problem does
// not block a policy change (it surfaces on the auth reload path instead);
// the keys in force are still checked.
func (r *Router) checkAdmissionAgainstKeys(policies []*policy.Policy) error {
	keys, err := admissionKeysFromConfig(r.cfg)
	if err != nil {
		log.Warnf("policy change: could not read auth keys from the auth config file to validate policy admission invariants (%v) — checking the keys in force only", err)
		keys = nil
	}
	if r.apiAuth != nil {
		if static, ok := r.apiAuth.Load().(*auth.StaticKeyProvider); ok {
			keys = append(keys, static.AdmissionEntries()...)
		}
	}
	keys = append(keys, dynamicKeysAsEntries(r.keyRegistry)...)
	return ValidateAdmissionInvariants(policies, keys)
}

// currentAdmissionPolicies returns the policies currently in force (global plus
// named) for cross-config re-validation on reload.
func (r *Router) currentAdmissionPolicies() []*policy.Policy {
	return gatherPolicies(r.executor.GetPolicy(), r.executor.GetNamedPolicies())
}

// watchPolicyReload listens for SIGHUP and reloads the policy file and/or
// the policy model directory from disk without restarting the router.
// Errors are logged and the previous policy stays active.
func (r *Router) watchPolicyReload() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP)
	for range sigCh {
		if r.cfg.PolicyFile == "" && r.cfg.PolicyModelDir == "" && r.cfg.AuthConfigFile == "" && r.cfg.AdminTokensFile == "" && r.cfg.AgentTokenPublicKeysFile == "" {
			log.Info("SIGHUP received but none of --policy-file, --policy-model-dir, --auth-config-file, --admin-tokens-file or --agent-token-public-keys-file is configured — ignoring")
			continue
		}
		// The agent token public keys (a removed key ends its agents'
		// sessions), and the gRPC certificate they verify the router with.
		r.ReloadAgentTokenKeys()
		r.ReloadGRPCCertificate()

		// Reload auth providers on every SIGHUP. When --auth-config-file is set this
		// re-parses the file and re-reads HIVENET_ROUTER_ADMIN_API_KEYS from ENV, enabling
		// live key rotation without a restart. When no auth config file is configured
		// both sections default to mode=none — the reload is a no-op.
		r.reloadAuthProviders()
		// --policy-model-dir owns the global policy when configured (via _default.yaml).
		// --policy-file is only reloaded when the dir is not in use, so the dir always
		// retains full control and the two sources never race on the global policy.
		if r.cfg.PolicyModelDir != "" {
			r.reloadPolicyModelDir()
		} else if r.cfg.PolicyFile != "" {
			p, err := policy.Load(r.cfg.PolicyFile)
			if err != nil {
				log.Errorf("SIGHUP: policy reload failed (%v) — keeping previous policy active", err)
				r.metrics.PolicyReload("sighup", "error")
			} else if err := r.checkAdmissionAgainstKeys([]*policy.Policy{p}); err != nil {
				log.Errorf("SIGHUP: policy reload rejected (%v) — keeping previous policy active", err)
				r.metrics.PolicyReload("sighup", "error")
			} else {
				r.executor.SetPolicy(p)
				r.metrics.PolicyReload("sighup", "success")
				log.Infof("SIGHUP: routing policy reloaded from %s", r.cfg.PolicyFile)
			}
		}
	}
}

// publishTenantUsage refreshes hivenet_tenant_tokens_used_today for every
// tenant on each sync interval. It is the gauge's only writer, so concurrent
// charges can never publish out of order. With shared counters the value is
// the site-wide usage the routers keep per tenant, so every router of a site
// exports the same value (aggregate it with max by (tenant_id), not sum),
// including for tenants it served nothing for. A tenant whose site total
// cannot be read keeps its last value instead of reading 0.
func (r *Router) publishTenantUsage(ctx context.Context) {
	type tenantUsage interface {
		TenantUsageToday(tenantID string) (int, bool)
	}
	type tenantLister interface{ TenantIDs() []string }
	usage, ok := r.rateLimiter.(tenantUsage)
	if !ok {
		return
	}
	t := time.NewTicker(r.cfg.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		lister, ok := r.apiAuth.Load().(tenantLister)
		if !ok {
			continue
		}
		r.publishTenantUsageOnce(lister.TenantIDs(), usage.TenantUsageToday, time.Now().Add(r.cfg.SyncInterval))
	}
}

// tenantUsageReads bounds the site totals read from the shared store at once
// by publishTenantUsageOnce. A total is read once a day per tenant, and again
// after this router may have missed usage; each read waits at most 200 ms.
const tenantUsageReads = 8

// publishTenantUsageOnce sets the usage gauge of each tenant, reading the
// totals it does not hold yet concurrently. Reads not started by deadline wait
// for the next tick, so a hanging store never holds the loop past one
// interval per pending read.
func (r *Router) publishTenantUsageOnce(tenants []string, usageOf func(string) (int, bool), deadline time.Time) {
	sem := make(chan struct{}, tenantUsageReads)
	var wg sync.WaitGroup
	for _, tenant := range tenants {
		if time.Now().After(deadline) {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			if used, known := usageOf(tenant); known {
				r.metrics.TenantSetTokensUsedToday(tenant, used)
			}
		}()
	}
	wg.Wait()
}

// keysChanged runs whenever the API keys may have changed: at startup, after
// SIGHUP and after every key push. It republishes the tenant quota gauges and
// warns about keys a required model allowlist refuses on every model.
// keysChanged refreshes what depends on the keys after a registry write:
// the quota gauges of the owners it touched (owners), or of every tenant when
// owners is nil (the registry was replaced as a whole). A write then costs
// the size of the owners it touched, not of the registry.
func (r *Router) keysChanged(owners []string) {
	if owners == nil {
		r.metrics.TenantResetQuotaLimits()
		r.publishTenantQuotas()
	} else {
		r.publishOwnerQuotas(owners)
	}
	r.warnKeysWithoutAllowlist()
}

// publishOwnerQuotas rewrites the quota gauges of owners from their keys,
// and removes those of an owner left with no key.
func (r *Router) publishOwnerQuotas(owners []string) {
	lister, ok := r.apiAuth.Load().(interface {
		TenantLimits(owner string) (auth.QuotaLimits, bool)
	})
	if !ok {
		return
	}
	for _, owner := range owners {
		r.metrics.TenantForgetQuotaLimits(owner)
		if limits, ok := lister.TenantLimits(owner); ok {
			r.setTenantQuotaGauges(owner, limits)
		}
	}
}

// warnKeysWithoutAllowlist logs how many API keys have no model allowlist
// while one is required (--require-model-allowlist): each of them is refused
// on every model, and the request logs alone would only show the individual
// refusals. Typically key-sync does not push allowlists yet.
func (r *Router) warnKeysWithoutAllowlist() {
	if !r.cfg.RequireModelAllowlist {
		return
	}
	counter, ok := r.apiAuth.Load().(interface{ KeysWithoutModelAllowlist() int })
	if !ok {
		return
	}
	if n := counter.KeysWithoutModelAllowlist(); n > 0 {
		log.Warnf("--require-model-allowlist: %d API key(s) have no model allowlist (models/allowed_models or quota.per_model) and are refused on every model", n)
	}
}

// publishTenantQuotas pre-populates Prometheus quota gauges for every tenant
// defined in the auth config. This ensures the Grafana $tenant_id variable is
// populated within the first scrape (~5 s) instead of waiting for the first
// HTTP request. Called at startup and after every SIGHUP reload.
func (r *Router) publishTenantQuotas() {
	type tenantLister interface {
		Tenants() map[string]auth.QuotaLimits
	}
	lister, ok := r.apiAuth.Load().(tenantLister)
	if !ok {
		return
	}
	for tenantID, limits := range lister.Tenants() {
		r.setTenantQuotaGauges(tenantID, limits)
	}
}

// setTenantQuotaGauges sets one tenant's quota gauges from its limits.
func (r *Router) setTenantQuotaGauges(tenantID string, limits auth.QuotaLimits) {
	// Always emit the flat-shape gauges. For per-model keys both values
	// are 0 (the QuotaConfig loader leaves RequestsPerMinute and
	// TokensPerDay at zero when per_model is set), so the gauge correctly
	// reads as "this tenant has no flat ceiling — look at the per-model
	// series instead."
	r.metrics.TenantSetQuotaLimit(tenantID, limits.RequestsPerMinute)
	// Capped by the tenant's own daily budget, when it has one.
	r.metrics.TenantSetTPDLimit(tenantID, limits.DailyTokenCeiling())
	// Seed per-model gauges so the Grafana (tenant_id, model) variable
	// populates within the first scrape. The RPM seed is per_replica
	// directly — at startup the live replica count is unknown — and the
	// QuotaMiddleware overwrites it with per_replica × live_replicas on
	// the first admission. The TPD seed is the configured absolute value.
	for model, entry := range limits.PerModel {
		r.metrics.TenantSetPerModelQuotaLimit(tenantID, model, entry.RequestsPerMinutePerReplica)
		r.metrics.TenantSetPerModelTPDLimit(tenantID, model, entry.TokensPerDay)
	}
	r.metrics.TenantInitCounters(tenantID)
}

// watchAdminTokens re-reads the admin tokens file every minute, so a token
// can be added or removed (rotated) without a restart. An invalid file is
// refused and the tokens in use stay. Does nothing without the file.
func (r *Router) watchAdminTokens(ctx context.Context) {
	if r.cfg.AdminTokensFile == "" {
		return
	}
	every := r.cfg.AdminTokensReload
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.ReloadAdminTokens()
		}
	}
}

// watchMetricsToken re-reads the /metrics token file every minute (the
// interval of the admin tokens file), so the token can be changed without a
// restart: the file lists the token in use and, during the change, the next
// one. A file that cannot be read or is not valid is refused and the tokens
// in use stay. Does nothing without the file.
func (r *Router) watchMetricsToken(ctx context.Context) {
	if r.cfg.MetricsBearerTokenFile == "" {
		return
	}
	r.metricsTokenRead.Store(time.Now())
	every := r.cfg.AdminTokensReload
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.ReloadMetricsToken()
		}
	}
}

// ReloadMetricsToken re-reads the /metrics token file now (it is also
// re-read every minute). No-op without the file.
func (r *Router) ReloadMetricsToken() {
	if r.cfg.MetricsBearerTokenFile == "" {
		return
	}
	raw, err := os.ReadFile(r.cfg.MetricsBearerTokenFile)
	var tokens []string
	if err == nil {
		tokens, err = metrics.ParseMetricsTokens(string(raw))
	}
	if err == nil {
		err = r.metrics.SetMetricsTokens(tokens)
	}
	if err != nil {
		r.metricsTokenFailed.Add(1)
		// The error names the file and what is wrong with it, never a token.
		log.Errorf("/metrics token file: %v; keeping the %d token(s) in use", err, r.metrics.MetricsTokens())
		return
	}
	r.metricsTokenRead.Store(time.Now())
}

// ReloadAdminTokens re-reads the admin tokens file now (it is also re-read
// every minute). No-op without the file.
func (r *Router) ReloadAdminTokens() {
	p, ok := r.adminAuth.Load().(*auth.ScopedAdminProvider)
	if !ok {
		return
	}
	changed, err := p.Reload()
	switch {
	case err != nil:
		log.Errorf("%v; keeping the %d tokens in use", strings.TrimPrefix(err.Error(), "auth: "), p.Count())
	case changed:
		log.Infof("admin tokens file reloaded: %d tokens", p.Count())
	}
}

// reloadAuthProviders reloads auth providers from the configured auth config file.
// On success the atomic providers are swapped so in-flight requests are unaffected.
// On failure the previous providers remain active.
// If the router is running in dynamic key mode, the API provider (DynamicKeyProvider)
// is preserved while the admin provider is still reloaded.
// Switching auth modes (static ↔ dynamic) at runtime is rejected — it requires
// a process restart so the keyRegistry reference and Handlers wiring stay coherent.
func (r *Router) reloadAuthProviders() {
	apiProv, adminProv, newKeyRegistry, err := auth.ProvidersFromConfig(r.cfg)
	if err != nil {
		log.Errorf("SIGHUP: auth config reload failed (%v) — keeping previous providers active", err)
		return
	}
	if (r.keyRegistry == nil) != (newKeyRegistry == nil) {
		log.Errorf("SIGHUP: auth mode change between static and dynamic is not supported at runtime — restart the router; keeping previous providers active")
		return
	}
	if r.keyRegistry != nil {
		// DynamicKeyProvider managed via admin API — preserve it, only reload admin
		if err := ValidateIsolationProviders(r.cfg, apiProv, adminProv); err != nil {
			log.Errorf("SIGHUP: auth config reload rejected (%v) — keeping previous providers active", err)
			return
		}
		r.adminAuth.Swap(adminProv)
		log.Info("SIGHUP: admin auth provider reloaded (dynamic API key registry preserved)")
		return
	}
	// Re-check the cross-config invariants against the incoming keys before
	// swapping, so a reload cannot introduce a serverless key whose input bucket
	// no longer covers a model's context. Keep the previous providers on failure,
	// mirroring how any other invalid auth reload is rejected.
	if keys, err := admissionKeysFromConfig(r.cfg); err != nil {
		log.Errorf("SIGHUP: auth config re-read for validation failed (%v) — keeping previous providers active", err)
		return
	} else if err := ValidateAdmissionInvariants(r.currentAdmissionPolicies(), keys); err != nil {
		log.Errorf("SIGHUP: auth config reload rejected (%v) — keeping previous providers active", err)
		return
	}
	if err := redirect.CheckAuthMode(r.cfg.SiteID, apiProv); err != nil {
		log.Errorf("SIGHUP: auth config reload rejected (%v) — keeping previous providers active", err)
		return
	}
	if err := ValidateIsolationProviders(r.cfg, apiProv, adminProv); err != nil {
		log.Errorf("SIGHUP: auth config reload rejected (%v) — keeping previous providers active", err)
		return
	}
	// Dynamic mode returned above without touching apiAuth, so the redirect
	// wrapper installed at startup survives; here the provider is rebuilt and
	// must be wrapped again or every redirected request would get 401.
	r.apiAuth.Swap(redirect.Wrap(r.redirect, apiProv, nil))
	r.adminAuth.Swap(adminProv)
	r.rateLimiter.Reset()
	r.minuteLimiter.Reset()
	r.keysChanged(nil)
	if r.cfg.AuthConfigFile != "" {
		log.Infof("SIGHUP: auth providers reloaded from %s", r.cfg.AuthConfigFile)
	} else {
		log.Info("SIGHUP: auth providers reloaded (no auth config file — both sections use mode=none)")
	}
}

// ReloadAuthProviders re-reads the auth configuration exactly as SIGHUP does
// (keeping the previous providers when the new ones are invalid). It exists
// so tests can drive a reload without sending a signal to their process.
func (r *Router) ReloadAuthProviders() { r.reloadAuthProviders() }

// newRedirector builds the cross-site redirect state, or returns nil when
// cfg.SiteID is empty (redirect disabled). cmd/router validates the secrets
// and allowed domains first, so a bad value stops startup there.
func newRedirector(cfg *config.Config, apiProv auth.Provider, m *metrics.RouterMetrics) (*redirect.Redirector, error) {
	if cfg.SiteID == "" {
		return nil, nil
	}
	if err := redirect.CheckAuthMode(cfg.SiteID, apiProv); err != nil {
		return nil, err
	}
	secrets, err := redirect.ParseSecrets(cfg.RedirectSecrets)
	if err != nil {
		return nil, fmt.Errorf("cross-site redirect: %w", err)
	}
	signer, err := redirect.NewSigner(secrets, cfg.RedirectTokenTTL)
	if err != nil {
		return nil, fmt.Errorf("cross-site redirect: %w", err)
	}
	domains, err := redirect.ParseDomains(cfg.RedirectAllowedDomains)
	if err != nil {
		return nil, fmt.Errorf("cross-site redirect: %w", err)
	}
	rd := &redirect.Redirector{
		Self:           cfg.SiteID,
		Map:            redirect.NewMap(domains),
		Signer:         signer,
		Replay:         redirect.NewReplayGuard(),
		Spill:          cfg.RedirectOverloadSpill,
		OnRedirect:     m.Redirect,
		OnReject:       m.RedirectRejected,
		OnSpillSkipped: m.OverloadSpillSkipped,
	}
	m.RegisterSiblingMap(
		func() float64 { return float64(rd.Map.Version()) },
		func() float64 {
			if rd.Map.HintsExpired(time.Now()) {
				return 1
			}
			return 0
		},
	)
	return rd, nil
}

// demandFeedInterval is how often the demand feed rechecks the demand on its
// own, to catch changes nothing notifies (an agent turning unhealthy, a model
// leaving the sibling map).
const demandFeedInterval = time.Second

// newWakeHolder returns the holder for requests to models scaled to zero
// here and the feed of its demand, or nils when cross-site redirect is
// disabled. Holds are per pool (domain.PoolKey): a request for a reserved
// pool waits for that pool's agents, and the shared pool's for the shared
// ones. Both publish the pending demand of every pool with requests held, and
// of the shared pool of every model the sibling map lets this site hold, 0
// when none of its requests is held.
func newWakeHolder(cfg *config.Config, rd *redirect.Redirector, agents *AgentRegistry, m *metrics.RouterMetrics) (*wake.Holder, *wake.Feed) {
	if rd == nil {
		return nil, nil
	}
	limits := wake.Limits{PerModel: cfg.WakeHoldMax, PerCaller: cfg.WakeHoldMaxPerKey, Total: cfg.WakeHoldMaxTotal}
	// Only the pool's own agents release its requests: a reserved agent up
	// for the model must not count as the shared pool waking, nor another
	// owner's reserved agent as this owner's.
	poolHealthy := func(poolKey string) int {
		model, pool := domain.SplitPoolKey(poolKey)
		return agents.CountHealthyInPool(model, pool)
	}
	holder := wake.NewHolder(limits, poolHealthy, func(poolKey string, outcome wake.Outcome, held time.Duration) {
		model, pool := domain.SplitPoolKey(poolKey)
		m.WakeHoldDone(model, pool, string(outcome), held)
		name := model
		if pool != domain.SharedPool {
			name = model + " (reserved for " + pool + ")"
		}
		switch outcome {
		case wake.Woken:
			log.Debugf("hold at zero: released a request for %s after %v", name, held.Round(time.Millisecond))
		case wake.Expired:
			log.Warnf("hold at zero: %s did not wake within the hold budget; answered 503 model_waking", name)
		case wake.Full:
			// Debug only: a flood of refusals must not flood the log; the
			// refusals are counted in hivenet_wake_holds_total{outcome="full"}.
			log.Debugf("hold at zero: a hold limit is reached for %s; answered 503 model_waking", name)
		}
	})
	// The map names models, not pools: every wakeable model gets a shared
	// pool series at 0, and a reserved pool's series appears while requests
	// are held for it (an autoscaler query keyed by reservation uses
	// `or vector(0)` for the rest of the time).
	pending := func() map[string]int {
		demand := holder.Demand()
		for _, model := range rd.Map.WakeableModels(rd.Self) {
			if _, ok := demand[model]; !ok {
				demand[model] = 0
			}
		}
		return demand
	}
	m.RegisterPendingDemand(pending)
	feed := wake.NewFeed(func() map[string]wake.DemandEntry {
		out := make(map[string]wake.DemandEntry)
		for key, n := range pending() {
			out[key] = wake.DemandEntry{Pending: n, Active: poolHealthy(key)}
		}
		return out
	}, demandFeedInterval)
	holder.SetOnChange(func(string) { feed.Notify() })
	return holder, feed
}

// forwardShare is a pool's share of the forward slots (slots.Share), from
// what bounds the pool at the admission gate: the model's max_inflight, else
// its token budget (the policy's admit_budget_tokens or the KV-cache size
// the pool's engines report) for the requests that went through it, else
// the router's default per replica. key is a pool key, or slots.Exempt of
// one for the requests the admission gate did not bound. A pool with no
// healthy replica keeps the share of one replica: its requests (about to
// fail, or going to the client's own provider) do not wait behind the other
// pools.
func (r *Router) forwardShare(key string) int {
	poolKey, exempt := slots.SplitExempt(key)
	model, pool := domain.SplitPoolKey(poolKey)
	replicas := r.agents.CountHealthyInPool(model, pool)
	var maxInflight, budget int
	if r.executor != nil {
		if pol := r.executor.EffectivePolicy(model); pol != nil {
			maxInflight, budget = pol.MaxInflight, pol.AdmitBudgetTokens
		}
	}
	kv := 0
	if replicas > 0 && maxInflight == 0 && budget == 0 {
		kv = r.EngineKVCapacityForPool(model, pool)
	}
	return slots.Share(replicas, maxInflight, budget, kv, r.cfg.DefaultMaxInflightPerReplica, !exempt)
}

// SetWakePollInterval sets how often held requests recheck their pool's
// health between wake-ups (see wake.Holder.SetPollInterval). Call it before
// the first request. For tests: a long interval proves that an agent's
// registration releases the requests of its own pool. No-op when hold at
// zero is disabled.
func (r *Router) SetWakePollInterval(d time.Duration) {
	if r.wake != nil {
		r.wake.SetPollInterval(d)
	}
}

// SubscribeDemand implements api.DemandFeed.
func (r *Router) SubscribeDemand(pools bool) ([]wake.DemandEntry, <-chan wake.DemandEntry, func()) {
	if pools {
		return r.demandFeed.SubscribePools()
	}
	return r.demandFeed.Subscribe()
}

// reloadPolicyModelDir reloads all per-model policy files from cfg.PolicyModelDir.
// It diffs file hashes against the last-loaded snapshot and only applies changes.
// Per-model validation errors are logged and that model is skipped; other models
// are unaffected. Only called from the single watchPolicyReload goroutine.
func (r *Router) reloadPolicyModelDir() {
	snap, err := policy.LoadDirSnapshot(r.cfg.PolicyModelDir)
	if err != nil {
		log.Errorf("SIGHUP: policy model dir reload failed (%v)", err)
		r.metrics.PolicyReload("sighup", "error")
		return
	}

	// Detect any change by comparing file hashes.
	changed := len(snap.Hashes) != len(r.policyDirHashes)
	if !changed {
		for name, newHash := range snap.Hashes {
			if oldHash, ok := r.policyDirHashes[name]; !ok || oldHash != newHash {
				changed = true
				break
			}
		}
	}
	if !changed {
		log.Debug("SIGHUP: policy model dir unchanged — skipping reload")
		return
	}

	// Reject the whole dir reload if the proposed effective policy set would
	// break the cross-config invariants against the current keys — keep the
	// previous policies rather than silently cap context. proposedGlobal falls
	// back to the current global when _default.yaml is absent from the snapshot.
	proposedGlobal := snap.Global
	if proposedGlobal == nil {
		proposedGlobal = r.executor.GetPolicy()
	}
	if err := r.checkAdmissionAgainstKeys(gatherPolicies(proposedGlobal, snap.Named)); err != nil {
		log.Errorf("SIGHUP: policy model dir reload rejected (%v) — keeping previous policies active", err)
		r.metrics.PolicyReload("sighup", "error")
		return
	}

	reloadOK := true

	// Apply _default.yaml as new global policy if present; revert to built-in
	// default if it was present before but has now been deleted.
	_, prevHadDefault := r.policyDirHashes["_default.yaml"]
	if !prevHadDefault {
		_, prevHadDefault = r.policyDirHashes["_default.yml"]
	}
	if snap.Global != nil {
		r.executor.SetPolicy(snap.Global)
		log.Infof("SIGHUP: global policy reloaded from %s/_default.yaml", r.cfg.PolicyModelDir)
	} else if prevHadDefault {
		// _default.yaml was deleted — revert all models to the built-in default.
		r.executor.SetPolicy(policy.Default())
		log.Infof("SIGHUP: _default.yaml deleted — global policy reverted to built-in default (least-loaded)")
	}

	// Build stem→hash maps for both the previous and new snapshots.
	// Used to distinguish unchanged files (established owners) from new/modified ones.
	stemHash := func(hashes map[string][32]byte) map[string][32]byte {
		m := make(map[string][32]byte, len(hashes))
		for filename, h := range hashes {
			if filename == "_default.yaml" || filename == "_default.yml" {
				continue
			}
			stem := strings.TrimSuffix(strings.TrimSuffix(filename, ".yaml"), ".yml")
			m[stem] = h
		}
		return m
	}
	oldStemHashes := stemHash(r.policyDirHashes)
	newStemHashes := stemHash(snap.Hashes)

	// Snapshot the currently-active named policies. Used both to seed the
	// established-owners set (files that exist but failed to re-parse keep their
	// models protected) and to restore those policies into valid after the loop.
	currentNamed := r.executor.GetNamedPolicies()

	// First pass: collect established owners — unchanged files plus files that
	// exist on disk but failed to re-parse (their old policy will be preserved).
	establishedOwners := make(map[string]string) // model → stem
	for stem, np := range snap.Named {
		newHash := newStemHashes[stem]
		oldHash, existed := oldStemHashes[stem]
		if existed && oldHash == newHash {
			for _, model := range np.Models {
				establishedOwners[model] = stem
			}
		}
	}
	// Also protect models owned by files that are readable but failed to parse.
	// Their file is in snap.Hashes (readable) but not in snap.Named (parse error).
	for oldStem, oldPolicy := range currentNamed {
		if _, inNamed := snap.Named[oldStem]; inNamed {
			continue // already handled above
		}
		_, yamlExists := snap.Hashes[oldStem+".yaml"]
		_, ymlExists := snap.Hashes[oldStem+".yml"]
		if yamlExists || ymlExists {
			for _, model := range oldPolicy.Models {
				establishedOwners[model] = oldStem
			}
		}
	}

	// Second pass: validate all files; reject new/modified ones that conflict with
	// established owners or fail provider validation.
	valid := make(map[string]*policy.Policy, len(snap.Named))
	for stem, np := range snap.Named {
		newHash := newStemHashes[stem]
		oldHash, existed := oldStemHashes[stem]
		unchanged := existed && oldHash == newHash

		if !unchanged {
			// New or modified file — check ownership conflict against established files.
			conflict := ""
			for _, model := range np.Models {
				if owner, taken := establishedOwners[model]; taken {
					conflict = fmt.Sprintf("model %q already claimed by %q", model, owner)
					break
				}
			}
			if conflict != "" {
				log.Errorf("SIGHUP: skipping %q — %s", stem, conflict)
				reloadOK = false
				continue
			}
		}

		valid[stem] = np
	}

	// Restore policies for files that still exist on disk but are absent from
	// snap.Named (either a parse error or a conflict with another file).
	// Only files completely absent from snap.Hashes (deleted or unreadable) lose their policy.
	for oldStem, oldPolicy := range currentNamed {
		if _, alreadyValid := valid[oldStem]; alreadyValid {
			continue // successfully re-parsed — already in valid
		}
		_, yamlExists := snap.Hashes[oldStem+".yaml"]
		_, ymlExists := snap.Hashes[oldStem+".yml"]
		if yamlExists || ymlExists {
			if reason, conflicted := snap.Conflicted[oldStem]; conflicted {
				// File is valid YAML but lost a model ownership conflict.
				log.Infof("SIGHUP: keeping previous policy for %q (skipped due to conflict: %s)", oldStem, reason)
			} else {
				// File exists but has a parse or validation error.
				log.Infof("SIGHUP: keeping previous policy for %q (file exists but is currently invalid)", oldStem)
			}
			valid[oldStem] = oldPolicy
			reloadOK = false
		}
		// else: file was deleted (or unreadable) — policy is intentionally removed.
	}

	// Atomically replace the entire named policy map (deleted files are excluded).
	r.executor.SetNamedPoliciesFromSnapshot(valid)
	log.Infof("SIGHUP: named policies reloaded from %s (%d documents)", r.cfg.PolicyModelDir, len(valid))

	r.policyDirHashes = snap.Hashes
	if reloadOK {
		r.metrics.PolicyReload("sighup", "success")
	} else {
		r.metrics.PolicyReload("sighup", "error")
	}
}

// SubscribeRegistration implements api.RegistrationFeed. The returned channel
// receives every settled registration delta until the caller invokes the
// returned cancel function (which must be called — slot is reclaimed on
// Unsubscribe, never on GC).
func (r *Router) SubscribeRegistration() (<-chan domain.RegistrationEvent, func()) {
	sub := r.registrationNotifier.Subscribe()
	return sub.Events, func() { r.registrationNotifier.Unsubscribe(sub) }
}

// EnginePressureForModel returns the aggregate live engine pressure across the
// healthy agents serving model: the mean KV-cache utilization and the mean
// waiting-request count, each averaged over the agents that report it. A metric
// is nil when no healthy agent reports it (e.g. non-vLLM engines), so the
// front-door shed gate skips that dimension rather than treating a missing
// signal as zero pressure. The mean (not max) is used deliberately: a single hot
// replica is handled by routing's per-agent exclude_if, so shedding new
// admissions is warranted only when the pool as a whole is under pressure.
func (r *Router) EnginePressureForModel(model string) (kvUtil, waiting *float64) {
	return MeanEnginePressure(r.healthyEngineMetrics(model, func(*domain.Agent) bool { return true }))
}

// EnginePressureForPool is EnginePressureForModel over the healthy agents of
// one pool of the model (see domain.PoolKey).
func (r *Router) EnginePressureForPool(model, pool string) (kvUtil, waiting *float64) {
	return MeanEnginePressure(r.healthyEngineMetrics(model, inPool(pool)))
}

// EngineKVCapacityForPool is EngineKVCapacityForModel over the healthy agents
// of one pool of the model.
func (r *Router) EngineKVCapacityForPool(model, pool string) int {
	return sumKVCapacity(r.healthyEngineMetrics(model, inPool(pool)))
}

// EngineKVCapacityForModel sums the KV-cache size, in tokens, that the healthy
// agents serving model report (0 when none reports it).
func (r *Router) EngineKVCapacityForModel(model string) int {
	return sumKVCapacity(r.healthyEngineMetrics(model, func(*domain.Agent) bool { return true }))
}

func inPool(pool string) func(*domain.Agent) bool {
	return func(a *domain.Agent) bool { return a.Metadata.ReservedFor == pool }
}

// healthyEngineMetrics returns the latest engine snapshot of every healthy
// agent serving model that keep accepts. The model-wide and per-pool engine
// signals share it, so they cannot drift apart.
func (r *Router) healthyEngineMetrics(model string, keep func(*domain.Agent) bool) []*domain.BackendMetrics {
	var metrics []*domain.BackendMetrics
	for _, agent := range r.agents.ListByModel(model) {
		if !agent.IsHealthy() || !keep(agent) {
			continue
		}
		if ep, err := r.storage.GetEnginePunctual(agent.ID); err == nil && ep != nil {
			metrics = append(metrics, ep)
		}
	}
	return metrics
}

func sumKVCapacity(metrics []*domain.BackendMetrics) int {
	total := 0.0
	for _, ep := range metrics {
		if ep.KVCapacityTokens != nil {
			total += *ep.KVCapacityTokens
		}
	}
	return int(total)
}

// MeanEnginePressure averages the KV-cache utilization and waiting-request count
// over the given per-agent engine snapshots, ignoring nil metrics. A dimension
// that no snapshot reports is returned as nil (not zero), so the shed gate skips
// it rather than reading a missing signal as no pressure.
func MeanEnginePressure(metrics []*domain.BackendMetrics) (kvUtil, waiting *float64) {
	var kvSum, waitSum float64
	var kvN, waitN int
	for _, ep := range metrics {
		if ep == nil {
			continue
		}
		if ep.KVCacheUtilization != nil {
			kvSum += *ep.KVCacheUtilization
			kvN++
		}
		if ep.WaitingRequests != nil {
			waitSum += *ep.WaitingRequests
			waitN++
		}
	}
	if kvN > 0 {
		v := kvSum / float64(kvN)
		kvUtil = &v
	}
	if waitN > 0 {
		v := waitSum / float64(waitN)
		waiting = &v
	}
	return kvUtil, waiting
}

// GetRoutingTable implements api.RoutingTableProvider.
// It merges live in-memory agent state (health, active requests, last seen)
// with all universal counters (SRTT, success rate, token counts, etc.),
// the latest engine punctual snapshot (KV cache, TTFT, ITL, …), and the
// latest hardware snapshot (GPU, CPU, memory) for every registered agent.
func (r *Router) GetRoutingTable() []api.AgentView {
	agents := r.agents.List()
	views := make([]api.AgentView, 0, len(agents))

	for _, agent := range agents {
		// Read all mutable fields under a single lock to get a consistent snapshot.
		agent.RLock()
		peerID := agent.ID.String()
		metadata := api.AgentMetadataView{
			Model:         agent.Metadata.Model,
			Engine:        agent.Metadata.Engine,
			Region:        agent.Metadata.Region,
			Organization:  agent.Metadata.Organization,
			Machine:       agent.Metadata.Machine,
			Capacity:      agent.Metadata.Capacity,
			Tags:          agent.Metadata.Tags,
			HideLLM:       agent.Metadata.HideLLM,
			LLMPrettyName: agent.Metadata.LLMPrettyName,
			LLMInfo:       agent.Metadata.LLMInfo,
			Capability:    agent.Metadata.Capability,
			GPUModel:      agent.Metadata.GPUModel,
			DeploymentID:  agent.Metadata.DeploymentID,
			ReplicaID:     agent.Metadata.ReplicaID,
			EngineVersion: agent.Metadata.EngineVersion,
		}
		status := api.AgentStatusView{
			Healthy:        agent.Healthy,
			BackendHealthy: agent.BackendHealthy,
			ActiveRequests: agent.ActiveRequests,
			LastSeen:       agent.LastSeen,
		}
		agent.RUnlock()

		if metadata.Capacity > 0 {
			status.CapacityUtilization = float64(status.ActiveRequests) / float64(metadata.Capacity)
		}

		// All universal counters + latency from the in-process counter store.
		universal := api.AgentUniversalView{LatencyState: "UNKNOWN"}
		if stats, ok := r.counters.GetAgentStats(agent.ID); ok {
			universal.SuccessfulRequestsTotal = stats.SuccessfulRequests
			universal.FailedRequestsTotal = stats.FailedRequests
			universal.SuccessRate = stats.SuccessRate
			universal.InputTokensTotal = stats.InputTokens
			universal.OutputTokensTotal = stats.OutputTokens
			universal.RejectedRequestsTotal = stats.RejectedRequests
			universal.DisconnectionsTotal = stats.Disconnections
			universal.AgentFailuresTotal = stats.AgentFailures
			universal.BackendFailuresTotal = stats.BackendFailures
			if stats.SRTTInited {
				srttMs := stats.SRTTMs
				rttvarmMs := stats.RTTVARMs
				universal.SRTTMs = &srttMs
				universal.RTTVARMs = &rttvarmMs
				universal.LatencyState = "KNOWN"
			}
		}

		// Engine punctual snapshot from memDB (kv_cache, running/waiting reqs, TTFT, ITL).
		// Only created when at least one field is non-nil — prevents "engine": {} in the response.
		var engineView *api.AgentEngineView
		if ep, err := r.storage.GetEnginePunctual(agent.ID); err != nil {
			log.Warnf("GetRoutingTable: failed to read engine punctual for %s: %v", peerID[:8], err)
		} else if ep != nil {
			if ep.KVCacheUtilization != nil || ep.RunningRequests != nil || ep.WaitingRequests != nil ||
				ep.PreemptionsTotal != nil || ep.AvgTTFTSeconds != nil || ep.P90TTFTSeconds != nil ||
				ep.AvgITLSeconds != nil || ep.P90ITLSeconds != nil {
				engineView = &api.AgentEngineView{
					KVCacheUtilization: ep.KVCacheUtilization,
					RunningRequests:    ep.RunningRequests,
					WaitingRequests:    ep.WaitingRequests,
					PreemptionsTotal:   ep.PreemptionsTotal,
					AvgTTFTSeconds:     ep.AvgTTFTSeconds,
					P90TTFTSeconds:     ep.P90TTFTSeconds,
					AvgITLSeconds:      ep.AvgITLSeconds,
					P90ITLSeconds:      ep.P90ITLSeconds,
				}
			}
		}

		// Hardware snapshot from memDB (GPU, CPU, memory).
		// Timestamp is converted from Unix seconds to time.Time for a readable RFC3339 value.
		var hwView *api.AgentHardwareView
		if hw, err := r.storage.GetHardwareSnapshot(agent.ID); err != nil {
			log.Warnf("GetRoutingTable: failed to read hardware snapshot for %s: %v", peerID[:8], err)
		} else if hw != nil {
			hwView = &api.AgentHardwareView{
				GPUs:      hw.GPUs,
				CPU:       hw.CPU,
				Memory:    hw.Memory,
				Timestamp: time.Unix(hw.Timestamp, 0).UTC(),
			}
		}

		views = append(views, api.AgentView{
			PeerID:    peerID,
			Metadata:  metadata,
			Status:    status,
			Universal: universal,
			Engine:    engineView,
			Hardware:  hwView,
		})
	}

	return views
}

// handleAgentRegister handles agent self-registration via libp2p HTTP.
// The path seen here is already stripped of the protocol prefix by SetHTTPHandler.
func (r *Router) handleAgentRegister(w http.ResponseWriter, req *http.Request) {
	var payload agentRegistrationPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxAgentControlBody)).Decode(&payload); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	session, valid := r.sessionManager.ValidateSession(payload.SessionToken)
	if !valid {
		log.Warnf("handleAgentRegister: invalid or expired session token from %s", req.RemoteAddr)
		http.Error(w, "invalid or expired session token", http.StatusUnauthorized)
		return
	}

	// The agent is identified by the libp2p peer that sent this request, which
	// the Noise handshake authenticated, never by the peer ID written in the
	// body. Otherwise a session holder could register (and take over) another
	// agent's peer ID. A body peer_id, when present, must match.
	peerID := p2phttp.ClientPeerID(req)
	if peerID == "" {
		http.Error(w, "registration must arrive over libp2p", http.StatusUnauthorized)
		return
	}
	if payload.PeerID != "" && payload.PeerID != peerID.String() {
		log.Warnf("handleAgentRegister: body peer_id %.16s does not match the connection peer %s", payload.PeerID, shortID(peerID))
		http.Error(w, "peer ID does not match the connection", http.StatusForbidden)
		return
	}
	if !validAgentID(payload.DeploymentID) || !validAgentID(payload.ReplicaID) {
		// Said on the router too: the agent only sees a failed registration.
		log.Warnf("handleAgentRegister: peer %s refused: deployment_id (%d bytes) or replica_id (%d bytes) is longer than %d bytes, not valid UTF-8, or has a control character",
			shortID(peerID), len(payload.DeploymentID), len(payload.ReplicaID), maxAgentIDLen)
		http.Error(w, fmt.Sprintf("deployment_id and replica_id must be at most %d bytes of UTF-8 without control characters", maxAgentIDLen), http.StatusBadRequest)
		return
	}

	// An agent with a signed agent token registers as the replica its token
	// names, never as another.
	if err := r.checkSignedRegistration(session, payload.ReplicaID); err != nil {
		log.Warnf("handleAgentRegister: agent %s refused: %v", shortID(peerID), err)
		r.sessionManager.DeleteSession(payload.SessionToken)
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}

	// Bind the peer ID to the session so that heartbeat and routing-signal
	// handlers can resolve the agent in O(1) via session.PeerID instead of
	// scanning the full agent registry with ForEach. A session can be bound to
	// one peer only.
	if !r.sessionManager.LinkPeerID(payload.SessionToken, peerID) {
		http.Error(w, "session already bound to another peer", http.StatusForbidden)
		return
	}
	// From here on the session is the one the registration created: its
	// peer, and its own expiry (the token only said until when it could be
	// used to register).
	if session, valid = r.sessionManager.ValidateSession(payload.SessionToken); !valid {
		http.Error(w, "invalid or expired session token", http.StatusUnauthorized)
		return
	}

	// The agent-initiated connection this registration arrived on is the only
	// path the router has to the agent — inference streams are opened back over
	// it, never by dialing (agents advertise no dialable address). Protect it so
	// the connection manager cannot trim it when the fleet grows past the
	// high-watermark. Unprotected again when the health monitor removes the agent.
	r.p2pHost.ConnManager().Protect(peerID, connProtectTag)

	capability := session.Metadata.Capability
	if capability == "" {
		capability = domain.CapabilityLLM
	}
	metadata := domain.AgentMetadata{
		Model: session.Metadata.Model,
		// The agent's declared capacity is ignored: the router admits by the
		// engine's KV capacity (B2) and live load, never by a request count.
		Capacity:      0,
		Version:       session.Metadata.Version,
		Region:        session.Metadata.Region,
		Country:       session.Metadata.Country,
		ReservedFor:   session.Metadata.ReservedFor,
		Tags:          session.Metadata.Tags,
		Engine:        session.Metadata.Engine,
		Organization:  session.Metadata.Organization,
		Machine:       session.Metadata.Machine,
		HideLLM:       session.Metadata.HideLlm,
		LLMPrettyName: session.Metadata.LlmPrettyName,
		LLMInfo:       session.Metadata.LlmInfo,
		Capability:    capability,
		GPUModel:      session.Metadata.GpuModel,
		DeploymentID:  payload.DeploymentID,
		ReplicaID:     payload.ReplicaID,
		EngineVersion: boundedEngineVersion(payload.EngineVersion),
	}

	// Capture old session token before overwriting the registry entry.
	// Delete it after the new agent is fully registered to avoid a window
	// where neither token is valid (re-auth path).
	var oldToken string
	// staleSeries are the metric labels of the agent's previous registration
	// when this one declares others: its series are dropped once the new
	// registration is in, or each change of a declared label (organization,
	// machine, region) would leave a set of series behind for ever.
	var staleSeries *domain.AgentMetadata
	if existing := r.agents.Get(peerID); existing != nil {
		existing.RLock()
		oldToken = existing.SessionToken
		old := existing.Metadata
		existing.RUnlock()
		if old.Region != metadata.Region || old.Engine != metadata.Engine || old.Model != metadata.Model ||
			old.Capacity != metadata.Capacity || old.Organization != metadata.Organization || old.Machine != metadata.Machine {
			staleSeries = &old
		}
	}

	agent := domain.NewAgent(peerID, metadata, payload.SessionToken)
	var connected bool
	if session.Replica != "" {
		// One agent per replica in the whole site, when the site can be
		// asked (a shared store): an agent with another identity holds it.
		if other := r.claimReplica(session.Replica, peerID); other != "" {
			r.metrics.AgentAuthRefused(auth.RefusedDuplicateReplica)
			r.refuseRegistration(peerID, payload.SessionToken)
			log.Warnf("handleAgentRegister: agent %s refused: replica %s is served by another agent of the site (%.16s)", shortID(peerID), session.Replica, other)
			http.Error(w, errDuplicateReplica.Error()+" of the site", http.StatusConflict)
			return
		}
		var err error
		if connected, err = r.installSignedAgent(agent); err != nil {
			r.refuseRegistration(peerID, payload.SessionToken)
			log.Warnf("handleAgentRegister: agent %s refused: %v", shortID(peerID), err)
			code := http.StatusConflict
			if errors.Is(err, errSessionEnded) {
				code = http.StatusUnauthorized
			}
			http.Error(w, err.Error(), code)
			return
		}
		r.retireAtExpiry(peerID, payload.SessionToken, session.ExpiresAt)
	} else {
		connected = r.installAgent(agent)
	}
	r.storage.RegisterAgent(peerID, metadata, payload.SessionToken) //nolint:errcheck // best-effort persistence; in-memory registry is authoritative
	if !connected {
		r.storage.UpdateAgentStatus(peerID, false, time.Now()) //nolint:errcheck // best-effort, as above
		log.Warnf("Agent %s registered after its connection closed — out of the routing pool until it reconnects", shortID(peerID))
	}
	if staleSeries != nil {
		r.metrics.AgentUnregistered(peerID.String(), staleSeries.Region, staleSeries.Engine, staleSeries.Model,
			strconv.Itoa(staleSeries.Capacity), staleSeries.Organization, staleSeries.Machine)
		r.hardware.Unregister(peerID, staleSeries.Region, staleSeries.Model, staleSeries.Engine, staleSeries.Organization, staleSeries.Machine)
		r.enginePunctual.Unregister(peerID, staleSeries.Model, staleSeries.Engine, staleSeries.Organization, staleSeries.Machine)
	}
	r.counters.Bootstrap(peerID, metadata.Model, metadata.Engine, metadata.Organization, metadata.Machine)
	r.metrics.AgentRegistered(peerID.String(), metadata.Region, metadata.Engine, metadata.Model, strconv.Itoa(metadata.Capacity), metadata.Organization, metadata.Machine)
	// Fan out the settled "registered" event to every SSE subscriber on
	// /admin/registration-stream. Watchers consume this for sub-second
	// state propagation; the routing-table snapshot is the safety net.
	r.registrationNotifier.Publish(domain.RegistrationEvent{
		EventType:    domain.RegistrationRegistered,
		DeploymentID: metadata.DeploymentID,
		ReplicaID:    metadata.ReplicaID,
		AgentID:      peerID.String(),
		Timestamp:    time.Now().UTC(),
	})
	// A new agent brings several slots at once: wake every request waiting
	// for capacity on this model, not just one, and release every request
	// held while the model was scaled to zero. An agent without a connection
	// cannot serve them, so it wakes nothing.
	if connected {
		r.executor.BroadcastCapacity(domain.PoolKey(metadata.Model, metadata.ReservedFor))
		if r.wake != nil {
			r.wake.Wake(domain.PoolKey(metadata.Model, metadata.ReservedFor)) // only the agent's own pool
			r.demandFeed.Notify()
		}
	}

	// Delete the old session only after the new agent is fully registered.
	// A short grace period lets any in-flight routing-signal or heartbeat
	// requests that are already carrying the old token finish cleanly,
	// avoiding spurious "invalid or expired session token" warnings.
	if oldToken != "" {
		token := oldToken
		time.AfterFunc(2*time.Second, func() { r.sessionManager.DeleteSession(token) })
	}

	if oldToken == "" {
		log.Infof("libp2p HTTP: Agent registered: %s", peerID.String()[:8])
		log.Info("Agent metadata:")
		log.Infof("   - Model: %s", metadata.Model)
		log.Infof("   - Engine: %s", metadata.Engine)
		log.Infof("   - Capability: %s", metadata.Capability)
		log.Infof("   - Capacity: %d", metadata.Capacity)
		log.Infof("   - Version: %s", metadata.Version)
		log.Infof("   - Organization: %s", metadata.Organization)
		log.Infof("   - Machine: %s", metadata.Machine)
		log.Infof("Active agents: %d", r.agents.Count())
	} else {
		log.Debugf("libp2p HTTP: Agent re-registered (re-auth): %s", peerID.String()[:8])
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "registered"}) //nolint:errcheck
}

// handleAgentHeartbeat updates LastSeen for the agent identified by session token.
func (r *Router) handleAgentHeartbeat(w http.ResponseWriter, req *http.Request) {
	payload := agentHeartbeatPayload{BackendHealthy: true} // absent field defaults healthy; see agent.go heartbeatPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxAgentControlBody)).Decode(&payload); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	session, retiring, valid := r.controlSession(payload.SessionToken)
	if !valid {
		log.Warnf("handleAgentHeartbeat: invalid or expired session token from %s", req.RemoteAddr)
		http.Error(w, "invalid or expired session token", http.StatusUnauthorized)
		return
	}
	if !sessionOfCaller(session, req) {
		http.Error(w, "session belongs to another peer", http.StatusForbidden)
		return
	}

	// O(1) lookup: session.PeerID was set by LinkPeerID during /register.
	a := r.agents.Get(session.PeerID)
	if a == nil {
		http.Error(w, "agent not found", http.StatusNotFound)
		return
	}
	if retiring {
		// The session ended and the agent is finishing its requests
		// (retireAtExpiry). Answer, or the agent takes this router for lost
		// and drops them; keep it registered until then (LastSeen), and
		// change nothing else: above all not its health, which would send
		// it new requests.
		r.connHealthMu.Lock()
		if _, still, ok := r.controlSession(payload.SessionToken); ok && still && r.peerConnected(session.PeerID) {
			a.UpdateLastSeen()
		}
		r.connHealthMu.Unlock()
		r.writeHeartbeatReply(w)
		return
	}

	// Region, model, engine, and capacity are immutable for the session lifetime —
	// read from the session rather than the agent to keep a single source of truth.
	peerIDStr := session.PeerID.String()
	region := session.Metadata.Region
	engine := session.Metadata.Engine
	model := session.Metadata.Model
	// The registered agent's capacity (0: routers ignore the declared one), so
	// the series matches the one registration created.
	capacity := strconv.Itoa(a.Metadata.Capacity)
	organization := session.Metadata.Organization
	machine := session.Metadata.Machine

	// A heartbeat handled while the agent's connection closes must change
	// nothing: not the health (requests would go to a peer with no
	// connection), nor LastSeen (it would delay the health monitor). See
	// connHealthMu.
	r.connHealthMu.Lock()
	if !r.peerConnected(session.PeerID) {
		r.connHealthMu.Unlock()
		log.Debugf("handleAgentHeartbeat: %s has no connection — heartbeat ignored", peerIDStr[:8])
		http.Error(w, "agent not connected", http.StatusConflict)
		return
	}
	// The session again, under connHealthMu: one revoked, ended or taken
	// from a displaced agent since the check above must not mark the agent
	// healthy (see takeOutOfPool, installSignedAgent).
	if _, ok := r.sessionManager.ValidateSession(payload.SessionToken); !ok {
		r.connHealthMu.Unlock()
		http.Error(w, "invalid or expired session token", http.StatusUnauthorized)
		return
	}

	// Update LastSeen — the agent is alive and reachable regardless of backend state.
	a.UpdateLastSeen()

	wasHealthy := a.IsHealthy()
	prevBackendHealthy := a.SetBackendHealthy(payload.BackendHealthy)
	a.SetHealthy(payload.BackendHealthy)
	// Publish the registration event for the transition while still holding
	// connHealthMu so it cannot overtake an "unregistered" from the
	// healthMonitor or the disconnect handler (both publish under the same
	// lock). Without this ordering, a heartbeat landing between the
	// healthMonitor's flip and its publish would mark the agent healthy and
	// publish "registered" first, then the late "unregistered" would leave a
	// serving replica marked lost.
	if r.registrationNotifier != nil {
		switch {
		case payload.BackendHealthy && !wasHealthy:
			// A stalled agent resuming on the same connection (or a reconnect
			// that heartbeats on the old session) produces no "registered"
			// otherwise, so a watcher that stamped the replica lost stays
			// wrong until the next snapshot. Payload matches /register's.
			r.registrationNotifier.Publish(domain.RegistrationEvent{
				EventType:    domain.RegistrationRegistered,
				DeploymentID: a.Metadata.DeploymentID,
				ReplicaID:    a.Metadata.ReplicaID,
				AgentID:      peerIDStr,
				Timestamp:    time.Now().UTC(),
			})
		case !payload.BackendHealthy && prevBackendHealthy:
			// Symmetric to the recovery "registered": a backend going
			// unhealthy takes the agent out of the routing pool, so tell the
			// watcher now instead of leaving it to the snapshot. The
			// watcher's debounce collapses this with the healthMonitor's
			// later missed-heartbeat event.
			r.registrationNotifier.Publish(domain.RegistrationEvent{
				EventType:    domain.RegistrationUnregistered,
				DeploymentID: a.Metadata.DeploymentID,
				ReplicaID:    a.Metadata.ReplicaID,
				AgentID:      peerIDStr,
				Timestamp:    time.Now().UTC(),
			})
		}
	}
	if err := r.storage.UpdateAgentStatus(session.PeerID, payload.BackendHealthy, time.Now()); err != nil {
		log.Warnf("handleAgentHeartbeat: storage update failed for %s: %v", peerIDStr, err)
	}
	r.metrics.AgentHealthUpdated(peerIDStr, region, engine, model, capacity, organization, machine, payload.BackendHealthy)
	// Only the health change and its registration event are ordered with a
	// disconnect; the rest runs outside the lock, so heartbeats of different
	// agents and disconnects do not wait for each other.
	r.connHealthMu.Unlock()

	if payload.BackendHealthy {
		if !wasHealthy || !prevBackendHealthy {
			// The agent is usable again without registering again: its slots
			// are new capacity, and a model held at zero may now be awake.
			r.agentJoined()
			r.executor.BroadcastCapacity(domain.PoolKey(model, session.Metadata.ReservedFor))
			if r.wake != nil {
				r.wake.Wake(domain.PoolKey(model, session.Metadata.ReservedFor)) // only the agent's own pool
				r.demandFeed.Notify()
			}
		}
	} else if prevBackendHealthy {
		// Only increment counter and log on the healthy→unhealthy transition.
		r.counters.RecordBackendFailure(session.PeerID)
		log.Warnf("Agent %s reported backend unhealthy — removed from routing pool", peerIDStr[:8])
	}

	if payload.Hardware != nil {
		r.hardware.Update(session.PeerID, region, model, engine, organization, machine, payload.Hardware)
	}
	if payload.BackendMetrics != nil {
		// deployment_id is registration metadata (the /register body), so it
		// lives on the registry agent, not on the gRPC session metadata.
		r.enginePunctual.Update(session.PeerID, model, engine, organization, machine, a.Metadata.DeploymentID, payload.BackendMetrics)
	}

	r.writeHeartbeatReply(w)
}

// writeHeartbeatReply answers a heartbeat with the site's live routers.
func (r *Router) writeHeartbeatReply(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	reply := domain.HeartbeatReply{}
	for _, sr := range r.siteRouters() {
		reply.Routers = append(reply.Routers, domain.SiteRouter{GRPCAddr: sr.GetGrpcAddr(), PeerID: sr.GetPeerId()})
	}
	_ = json.NewEncoder(w).Encode(reply)
}

// controlSession returns the session that a control message of a registered
// agent carries (heartbeat, routing signals, prefix state). retiring is true
// for a session that has ended while its agent may still be finishing
// requests (retireAtExpiry): the message is answered, so that the agent does
// not take the router for lost and drop them, and it changes nothing.
func (r *Router) controlSession(token string) (s *domain.Session, retiring, ok bool) {
	if s, ok = r.sessionManager.ValidateSession(token); ok {
		return s, false, true
	}
	if s, ok = r.sessionManager.RetiringSession(token); ok {
		return s, true, true
	}
	return nil, false, false
}

// maxSiteRouters bounds the list handed to agents.
const maxSiteRouters = 32

// siteRouters returns the live routers of this router's site that advertise
// the address agents reach them at (--advertise-grpc-addr), for the agents to
// connect to every one. Nil without a shared store.
func (r *Router) siteRouters() []*pb.SiteRouter {
	if r.shared == nil {
		return nil
	}
	var out []*pb.SiteRouter
	for _, sr := range r.shared.SiteRouters() {
		if len(out) == maxSiteRouters {
			break
		}
		out = append(out, &pb.SiteRouter{GrpcAddr: sr.Addr, PeerId: sr.PeerID})
	}
	return out
}

// agentDisconnected takes an agent whose last connection closed out of the
// routing pool and publishes it as unregistered. It does nothing when the
// agent connected again before connHealthMu was taken: a heartbeat on the new
// connection may already have marked it healthy, and the stale disconnect
// must not undo that until the next heartbeat.
func (r *Router) agentDisconnected(peerID peer.ID) {
	agent := r.agents.Get(peerID)
	if agent == nil {
		return
	}
	agent.RLock()
	meta := agent.Metadata
	agent.RUnlock()
	r.connHealthMu.Lock()
	if r.peerConnected(peerID) {
		r.connHealthMu.Unlock()
		return
	}
	if agent.IsHealthy() {
		agent.SetHealthy(false)
		if r.storage != nil {
			if err := r.storage.UpdateAgentStatus(peerID, false, time.Now()); err != nil {
				log.Warnf("disconnect: storage update failed for %s: %v", peerID, err)
			}
		}
		if r.metrics != nil {
			r.metrics.AgentHealthUpdated(peerID.String(), meta.Region, meta.Engine, meta.Model,
				strconv.Itoa(meta.Capacity), meta.Organization, meta.Machine, false)
		}
		log.Infof("Agent %s disconnected — out of the routing pool until it reconnects", peerID.String()[:8])
	}
	// Publish under connHealthMu, like the heartbeat's "registered": otherwise
	// a heartbeat on a new connection could publish "registered" between the
	// flip above and this publish, and this late "unregistered" would leave a
	// connected agent marked lost.
	if r.registrationNotifier != nil {
		r.registrationNotifier.Publish(domain.RegistrationEvent{
			EventType:    domain.RegistrationUnregistered,
			DeploymentID: meta.DeploymentID,
			ReplicaID:    meta.ReplicaID,
			AgentID:      peerID.String(),
			Timestamp:    time.Now().UTC(),
		})
	}
	r.connHealthMu.Unlock()
}

// installAgent puts a newly registered agent in the registry and reports
// whether its connection is still up. It holds connHealthMu, so it is ordered
// with the disconnect handler: if the connection closed before, the agent is
// installed unhealthy; if it closes after, the handler finds this agent and
// marks it unhealthy. Either way an agent with no connection never stays in
// the routing pool until UnhealthyAfter. Its next heartbeat on a new
// connection marks it healthy.
func (r *Router) installAgent(a *domain.Agent) bool {
	r.connHealthMu.Lock()
	defer r.connHealthMu.Unlock()
	return r.installAgentLocked(a)
}

// installAgentLocked is installAgent with connHealthMu held.
func (r *Router) installAgentLocked(a *domain.Agent) bool {
	connected := r.peerConnected(a.ID)
	if !connected {
		a.SetHealthy(false)
	}
	r.agents.Register(a)
	if connected {
		r.agentJoined()
	}
	r.checkCacheIsolation(a)
	return connected
}

// agentJoined tells the shared store that an agent became usable here (it
// registered, connected again, or came back healthy). A router cut off from
// the store then stops admitting from the credits it holds: the agent may
// have told the other routers it had no connection to this one, and they may
// have taken those credits back.
func (r *Router) agentJoined() {
	if r.shared != nil {
		r.shared.AgentJoined()
	}
}

// servedAgents lists the agents connected to this router, published with its
// heartbeat so the other routers know which agents to ask about it. An agent
// whose backend is unhealthy is listed too: it may still be running this
// router's requests.
// sessionOfCaller reports whether the request comes from the libp2p peer the
// session was registered by. A session token is a bearer secret: without this
// check whoever got hold of one could, from another machine, report its agent
// as unhealthy or send routing signals in its name. A session not registered
// yet has no peer and is refused: only /register takes one.
func sessionOfCaller(session *domain.Session, req *http.Request) bool {
	return session.PeerID != "" && callerPeer(req) == session.PeerID
}

// callerKey carries the caller of a request that did not arrive over libp2p:
// only the tests of the handlers, which call them without a stream, set it
// (a client cannot put a value in a request's context).
type callerKey struct{}

// callerPeer returns the libp2p peer a request arrived from: the one the
// Noise handshake authenticated.
func callerPeer(req *http.Request) peer.ID {
	if id := p2phttp.ClientPeerID(req); id != "" {
		return id
	}
	id, _ := req.Context().Value(callerKey{}).(peer.ID)
	return id
}

func (r *Router) servedAgents() []string {
	var ids []string
	for _, a := range r.agents.List() {
		if r.peerConnected(a.ID) {
			ids = append(ids, a.ID.String())
		}
	}
	return ids
}

// peerConnected reports whether the router has a live libp2p connection to
// the peer. Heartbeats only arrive over libp2p, so a router without a libp2p
// host has no connected peer.
func (r *Router) peerConnected(id peer.ID) bool {
	return r.p2pHost != nil && r.p2pHost.Network().Connectedness(id) == libp2pnet.Connected
}

// handleRoutingSignals receives high-frequency metric pushes from agents (default 500ms).
// It updates engine and hardware snapshots in BadgerDB memDB and Prometheus gauges.
//
// Intentionally does NOT update LastSeen or health state — those are heartbeat concerns.
// This keeps health monitoring decoupled from metric freshness: a degraded agent that
// can still push metrics will not inadvertently reset its unhealthy timer.
func (r *Router) handleRoutingSignals(w http.ResponseWriter, req *http.Request) {
	var payload agentRoutingSignalPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxAgentControlBody)).Decode(&payload); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	session, retiring, valid := r.controlSession(payload.SessionToken)
	if !valid {
		log.Warnf("handleRoutingSignals: invalid or expired session token from %s", req.RemoteAddr)
		http.Error(w, "invalid or expired session token", http.StatusUnauthorized)
		return
	}
	if !sessionOfCaller(session, req) {
		http.Error(w, "session belongs to another peer", http.StatusForbidden)
		return
	}
	if retiring {
		// Answered and ignored: the agent gets no new request (see
		// handleAgentHeartbeat).
		w.WriteHeader(http.StatusOK)
		return
	}

	// O(1) lookup: session.PeerID was set by LinkPeerID during /register.
	// Verify the agent is still in the registry (may have been removed by the health monitor).
	a := r.agents.Get(session.PeerID)
	if a == nil {
		http.Error(w, "agent not found", http.StatusNotFound)
		return
	}
	if payload.ReportEveryMs > 0 {
		a.SetReportEvery(time.Duration(payload.ReportEveryMs) * time.Millisecond)
	}
	if payload.InFlight != nil {
		a.SetReportedLoad(*payload.InFlight)
	}
	if payload.PendingPrefill != nil {
		a.SetReportedPrefill(*payload.PendingPrefill)
	}
	if payload.Routers != nil {
		routers, dropped := sanitizeRouterReport(payload.Routers)
		if dropped > 0 && a.MarkRouterReportTrimmed() {
			log.Warnf("agent %s (replica %q): routing signal listed %d routers that are not libp2p peer IDs, or more than the %d a site may have (the report is then ignored whole); logged once per registration",
				session.PeerID, a.Metadata.ReplicaID, dropped, maxSiteRouters)
		}
		if routers != nil {
			a.SetRouterReport(routers)
		}
	}

	region := session.Metadata.Region
	engine := session.Metadata.Engine
	model := session.Metadata.Model
	organization := session.Metadata.Organization
	machine := session.Metadata.Machine

	if payload.BackendMetrics != nil {
		r.enginePunctual.Update(session.PeerID, model, engine, organization, machine, a.Metadata.DeploymentID, payload.BackendMetrics)
	}
	if payload.Hardware != nil {
		r.hardware.Update(session.PeerID, region, model, engine, organization, machine, payload.Hardware)
	}

	w.WriteHeader(http.StatusOK)
}

// healthMonitor periodically checks agent heartbeat timestamps and removes dead agents.
func (r *Router) healthMonitor(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.HealthCheckInterval)
	defer ticker.Stop()

	log.Infof("Health monitor started (check every %v, unhealthy after %v, remove after %v)",
		r.cfg.HealthCheckInterval, r.cfg.UnhealthyAfter, r.cfg.RemoveAfter)

	var lastTick time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		now := time.Now()
		var toRemove []peer.ID

		// Read-only pass: mark unhealthy and collect dead agents. Unregister must
		// NOT be called here — the removal runs after this pass.
		//
		// The registry is snapshotted first: the flip, its event and the status
		// write happen under connHealthMu (so they cannot race a heartbeat's
		// recovery "registered"), and holding the registry's RLock while waiting
		// for connHealthMu would invert the lock order with installAgent, which
		// takes connHealthMu and then the registry write lock.
		//
		// A router-side stall (GC, CPU starvation) leaves a long gap between
		// ticks, so the first tick after it resumes can run before the queued
		// heartbeats are handled: every agent then looks stale and the whole
		// fleet would flap to lost. Skip the whole pass on a late tick — do
		// not even flip: flipping would consume the healthy→unhealthy
		// transition without publishing, and later ticks would never publish
		// either. The next on-time tick flips and publishes.
		late := !lastTick.IsZero() && now.Sub(lastTick) > 2*r.cfg.HealthCheckInterval
		lastTick = now
		for _, agent := range r.agents.List() {
			if late {
				continue
			}
			id := agent.ID

			r.connHealthMu.Lock()
			// The snapshot above was taken without the registry lock. A
			// re-registration of the same peer replaces its *Agent (and holds
			// connHealthMu while doing so), so acting on the stale pointer would
			// flip and publish for an agent that already registered again. Skip
			// when the registry no longer holds this pointer; the fresh agent has
			// a fresh LastSeen and is handled on a later tick.
			if r.agents.Get(id) != agent {
				r.connHealthMu.Unlock()
				continue
			}
			// Flip to unhealthy atomically and re-check LastSeen under the
			// agent's own lock: a heartbeat may have refreshed LastSeen (and
			// re-marked the agent healthy) after the snapshot was taken. Acting
			// on the stale snapshot would clobber that heartbeat and publish an
			// "unregistered" for a live agent. MarkUnhealthyIfStale reports
			// stale=false in that case, so we leave the agent alone.
			stale, wasHealthy, lastSeen := agent.MarkUnhealthyIfStale(r.cfg.UnhealthyAfter)
			if !stale {
				r.connHealthMu.Unlock()
				continue
			}
			// Only count and log on the healthy→unhealthy transition.
			if wasHealthy {
				log.Warnf("Agent %s missed heartbeat, marking unhealthy", id.String()[:8])
				r.counters.RecordAgentFailure(id)
				// Fan out the "unregistered" event on the healthy→unhealthy
				// transition: this is the silent-disconnect case (node crash,
				// half-open TCP) where the libp2p disconnect notifier never
				// fires. Without this, the watcher would only learn from the
				// next 30s snapshot tick or the reaper's later removal, and
				// the replica would keep billing while nothing can serve it.
				// Same event shape as the disconnect handler's and the
				// reaper's; the watcher's debounce collapses the duplicates
				// a clean disconnect produces when several emitters fire.
				if r.registrationNotifier != nil {
					r.registrationNotifier.Publish(domain.RegistrationEvent{
						EventType:    domain.RegistrationUnregistered,
						DeploymentID: agent.Metadata.DeploymentID,
						ReplicaID:    agent.Metadata.ReplicaID,
						AgentID:      id.String(),
						Timestamp:    time.Now().UTC(),
					})
				}
			}
			if err := r.storage.UpdateAgentStatus(id, false, lastSeen); err != nil {
				log.Warnf("healthMonitor: storage update failed for %s: %v", id, err)
			}
			r.metrics.AgentHealthUpdated(
				id.String(), agent.Metadata.Region, agent.Metadata.Engine, agent.Metadata.Model,
				strconv.Itoa(agent.Metadata.Capacity), agent.Metadata.Organization, agent.Metadata.Machine, false,
			)
			r.connHealthMu.Unlock()

			if time.Since(lastSeen) > r.cfg.RemoveAfter {
				toRemove = append(toRemove, id)
			}
		}

		// Write pass: remove dead agents after the read-only pass released the
		// per-agent lock and connHealthMu.
		// RecordDisconnect (called per agent below) already flushes that agent's
		// counters to diskDB individually — no need to FlushAll here.
		for _, id := range toRemove {
			agent := r.agents.Get(id)
			if agent == nil {
				continue // already removed by a concurrent unregister
			}

			// Re-check lastSeen under the agent's own lock: the agent may have
			// reconnected and refreshed its heartbeat between the ForEach pass
			// (which built toRemove) and now. Acting on a stale toRemove entry
			// would silently delete a live, freshly-registered agent.
			agent.RLock()
			lastSeen := agent.LastSeen
			agent.RUnlock()
			if time.Since(lastSeen) <= r.cfg.RemoveAfter {
				continue // agent reconnected in the gap — leave it alone
			}

			log.Warnf("Agent disconnected: %s", id.String()[:8])
			log.Warn("Agent metadata:")
			log.Warnf("   - Model: %s", agent.Metadata.Model)
			log.Warnf("   - Engine: %s", agent.Metadata.Engine)
			log.Warnf("   - Capacity: %d", agent.Metadata.Capacity)
			log.Warnf("   - Version: %s", agent.Metadata.Version)
			r.counters.RecordDisconnect(id)
			// Set agentInfo=0 before removing hardware gauges: ensures Grafana never
			// sees a window where hardware series are absent but the agent still appears online.
			r.metrics.AgentUnregistered(
				id.String(), agent.Metadata.Region, agent.Metadata.Engine, agent.Metadata.Model,
				strconv.Itoa(agent.Metadata.Capacity), agent.Metadata.Organization, agent.Metadata.Machine,
			)
			r.hardware.Unregister(id, agent.Metadata.Region, agent.Metadata.Model, agent.Metadata.Engine, agent.Metadata.Organization, agent.Metadata.Machine)
			r.enginePunctual.Unregister(id, agent.Metadata.Model, agent.Metadata.Engine, agent.Metadata.Organization, agent.Metadata.Machine)
			r.p2pHost.ConnManager().Unprotect(id, connProtectTag)
			r.p2pHost.Network().ClosePeer(id) //nolint:errcheck
			r.sessionManager.DeleteSession(agent.SessionToken)
			// Fan out the "unregistered" event before Unregister wipes the
			// metadata. Likely duplicates the libp2p Notifier (which fires on
			// connection drop ~15-30s earlier); the watcher's debounce
			// collapses near-duplicates.
			if r.registrationNotifier != nil {
				r.registrationNotifier.Publish(domain.RegistrationEvent{
					EventType:    domain.RegistrationUnregistered,
					DeploymentID: agent.Metadata.DeploymentID,
					ReplicaID:    agent.Metadata.ReplicaID,
					AgentID:      id.String(),
					Timestamp:    time.Now().UTC(),
				})
			}
			r.prefixIndex.RemoveAgent(id)
			r.kvCursors.forget(id)
			r.prefixLimits.forget(id)
			r.agents.Unregister(id)
			r.storage.UnregisterAgent(id) //nolint:errcheck // best-effort cleanup; in-memory registry is authoritative
			r.counters.DeleteState(id)
			log.Infof("Active agents: %d", r.agents.Count())
		}
	}
}

// setupBilling connects the router to the billing service when
// BillingMode is central-gate (internal/billing). Off otherwise.
func (r *Router) setupBilling() error {
	cfg := r.cfg
	if cfg.BillingMode != config.BillingModeCentralGate {
		return nil
	}
	id := cfg.RouterID
	if id == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			return errors.New("billing needs --router-id (the hostname is not available)")
		}
		id = h
	}
	site := cfg.BillingSite
	if site == "" {
		site = cfg.SyncSite
	}
	if cfg.BillingInsecure {
		log.Warn("Billing: HIVENET_ROUTER_BILLING_INSECURE is set: http:// service URLs accepted (tests only)")
	}
	if cfg.BillingTokenFile == "" {
		if !cfg.BillingInsecure {
			return errors.New("billing needs HIVENET_ROUTER_BILLING_TOKEN_FILE (the router's credential for the billing service); set HIVENET_ROUTER_BILLING_INSECURE only for tests")
		}
		log.Warn("Billing: no HIVENET_ROUTER_BILLING_TOKEN_FILE: calls to the billing service carry no credential")
	}
	g, err := billing.New(billing.Config{
		URLs:          cfg.BillingURLs,
		RouterID:      id,
		Site:          site,
		TokenFile:     cfg.BillingTokenFile,
		CAFile:        cfg.BillingCAFile,
		AllowInsecure: cfg.BillingInsecure,
		SpoolDir:      cfg.BillingSpoolDir,
		TTLAllowed:    cfg.BillingTTL,
		StaleCeiling:  cfg.BillingStaleCeiling,
	})
	if err != nil {
		return err
	}
	r.metrics.Register(g.Collectors()...)
	g.Start()
	r.billing = g
	log.Infof("Billing on: %d service URL(s), router %s, spool %q", len(cfg.BillingURLs), id, cfg.BillingSpoolDir)
	return nil
}

// setupShared connects the rate and daily limiters to the other routers of
// the site through Valkey when --sync-store=valkey.
// syncSite is the site's name in the shared store: --sync-site, else
// --site-id, else "default" (the store's own default).
func syncSite(cfg *config.Config) string {
	if cfg.SyncSite != "" {
		return cfg.SyncSite
	}
	return cfg.SiteID
}

func (r *Router) setupShared() error {
	cfg := r.cfg
	if cfg.SyncStore != "valkey" {
		return nil
	}
	limiter, ok := r.rateLimiter.(*auth.InMemoryLimiter)
	if !ok {
		return fmt.Errorf("shared counters need the in-memory quota backend, got %q", cfg.QuotaBackend)
	}
	var addrs []string
	for _, a := range strings.Split(cfg.SyncValkeyAddrs, ",") {
		if a = strings.TrimSpace(a); a != "" {
			addrs = append(addrs, a)
		}
	}
	st, err := shared.New(shared.Config{
		Addrs:          addrs,
		SentinelMaster: cfg.SyncSentinelMaster,
		Password:       cfg.SyncValkeyPassword,
		TLS:            cfg.SyncValkeyTLS,
		TLSCAFile:      cfg.SyncValkeyTLSCA,
		Prefix:         syncSite(cfg),
		RouterID:       cfg.RouterID,
		AdvertiseAddr:  cfg.AdvertiseGRPCAddr,
		Interval:       cfg.SyncInterval,
		MinRouters:     cfg.SyncMinRouters,
		// A router cut off when the store lost its data reconnects within
		// ten rounds, and its requests end within the request timeout.
		SettleAfter: cfg.RequestTimeout + 10*cfg.SyncInterval + 5*time.Second,
	})
	if err != nil {
		return fmt.Errorf("shared counters: %w", err)
	}
	limiter.SetFleet(st)
	st.AddApplier(limiter)
	r.minuteLimiter.SetFleet(st)
	st.AddApplier(r.minuteLimiter)

	// Occupancy budgets: credits from a site-wide pool. A silent router keeps
	// its credits until a newer run replaces it, or until every agent it
	// served reports no connection to it.
	st.SetAgents(r.servedAgents)
	st.SetRouterReports(r.reportedRouters)
	occ := st.NewCredits("occ", r.agentsLeftRouter)
	kocc := st.NewCredits("kocc", r.agentsLeftRouter)
	r.occupancy.SetPool(occ)
	r.keyAdmission.SetPool(kocc)
	r.credits = []*shared.Credits{occ, kocc}

	// Redirect tokens are single-use across the site, not per router.
	if r.redirect != nil {
		r.redirect.Replay = &siteReplay{store: st, local: redirect.NewReplayGuard()}
	}
	r.metrics.Register(st.Collectors()...)
	r.shared = st
	log.Infof("Shared counters on: %s", shared.Config{Addrs: addrs, SentinelMaster: cfg.SyncSentinelMaster,
		RouterID: cfg.RouterID, Prefix: syncSite(cfg), Interval: cfg.SyncInterval, MinRouters: cfg.SyncMinRouters})
	return nil
}

// sanitizeRouterReport keeps the entries of an agent's router report whose
// key is a libp2p peer ID, and returns how many it dropped. A report with
// more than maxSiteRouters such entries is not trimmed but ignored whole
// (nil): which entries a trim keeps would be arbitrary, and a live router
// missing from a stored report reads as "the agent left it", which lets the
// other routers take its credits back. Ignored, the agent simply has no
// fresh report.
func sanitizeRouterReport(in map[string]int64) (map[string]int64, int) {
	out := make(map[string]int64, min(len(in), maxSiteRouters))
	dropped := 0
	for id, n := range in {
		if _, err := peer.Decode(id); err != nil {
			dropped++
			continue
		}
		if len(out) == maxSiteRouters {
			return nil, len(in)
		}
		out[id] = n
	}
	return out, dropped
}

// reportedRouters lists the routers the agents reported a connection to in
// a report that is still fresh (see domain.Agent.ReportMaxAge).
//
// Agents cannot prove that a router they report exists, and on a router
// whose agents share one secret nothing an agent declares about itself (its
// pool included) can separate an honest report from a false one. So the
// bound on false reports is not here: the store counts at most
// maxUnknownRouters of them (shared.Store), and a report is limited to
// peer IDs, maxSiteRouters at most (sanitizeRouterReport).
func (r *Router) reportedRouters() []string {
	seen := map[string]bool{}
	var out []string
	for _, a := range r.agents.List() {
		for _, p := range a.ReportedRouters() {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

// agentsLeftRouter reports whether every agent in agents reported to this
// router, in a report that is still fresh, that it has no connection to the
// router with libp2p peer ID routerPeer. An agent this router does not know,
// or that has not reported recently, may still serve that router: the answer
// is then false. With no agents the router served nothing.
func (r *Router) agentsLeftRouter(routerPeer string, agents []string) bool {
	for _, id := range agents {
		pid, err := peer.Decode(id)
		if err != nil {
			return false
		}
		a := r.agents.Get(pid)
		if a == nil {
			return false
		}
		if fresh, connected := a.ConnectedTo(routerPeer); !fresh || connected {
			return false
		}
	}
	return true
}

// reapLeakedReservations releases occupancy reservations older than any
// request can live. It should find nothing: each one it finds is an exit path
// that skipped its release, and is logged and counted.
func (r *Router) reapLeakedReservations(ctx context.Context) {
	maxAge := r.cfg.RequestTimeout + time.Minute
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n := r.occupancy.ReapStale(maxAge) + r.keyAdmission.ReapStale(maxAge)
			if n > 0 {
				log.Warnf("Released %d occupancy reservation(s) older than %v: a request exit path skipped its release", n, maxAge)
				r.metrics.AdmissionReaped(n)
			}
		}
	}
}

// siteReplay makes redirect tokens single-use across every router of the
// site through the shared store, and falls back to this router's memory when
// the store cannot answer.
type siteReplay struct {
	store *shared.Store
	local *redirect.ReplayGuard
}

func (g *siteReplay) First(ctx context.Context, id string, until, now time.Time) bool {
	// Always recorded here too, so a token used while the store answered
	// is still refused by this router if the store is down at its replay.
	local := g.local.First(ctx, id, until, now)
	first, err := g.store.FirstUse(ctx, id, until)
	if err != nil {
		return local
	}
	return first && local
}
