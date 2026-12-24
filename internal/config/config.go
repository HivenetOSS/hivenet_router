// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package config

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"hivenet_router/internal/billing"
)

// Config holds all configuration for the Hivenet Router
type Config struct {
	// Server ports
	HTTPPort      string
	GRPCPort      string
	MetricsPort   string
	P2PPort       string
	P2PListenAddr string
	// AdminAddr, when set, serves the admin API (/admin/*) on its own
	// listener at this address, and only there: the HTTP API port
	// (HTTPPort) no longer answers /admin/*. Empty = /admin/* on HTTPPort,
	// as before.
	// Flag: --admin-addr   Env: HIVENET_ROUTER_ADMIN_ADDR
	AdminAddr string
	// AdminTLSCertFile and AdminTLSKeyFile, both set, serve the admin
	// listener over HTTPS (TLS 1.2 minimum) with this PEM certificate and
	// key. The files are re-read every minute, so a renewed certificate is
	// picked up without a restart; a pair that does not load, has expired
	// or is not valid yet is refused and the one in use is kept. They
	// require AdminAddr.
	// Flags: --admin-tls-cert-file, --admin-tls-key-file
	// Env: HIVENET_ROUTER_ADMIN_TLS_CERT_FILE, HIVENET_ROUTER_ADMIN_TLS_KEY_FILE
	AdminTLSCertFile string
	AdminTLSKeyFile  string
	// HTTPTLSCertFile and HTTPTLSKeyFile, both set, serve the HTTP API port
	// (HTTPPort) over HTTPS (TLS 1.2 minimum) with this PEM certificate and
	// key, re-read every minute like the admin listener's: API keys and
	// prompts then do not cross the network in clear between a proxy and
	// the router. /health and /ready are also on the metrics port, in plain
	// HTTP, for probes.
	// Flags: --http-tls-cert-file, --http-tls-key-file
	// Env: HIVENET_ROUTER_HTTP_TLS_CERT_FILE, HIVENET_ROUTER_HTTP_TLS_KEY_FILE
	HTTPTLSCertFile string
	HTTPTLSKeyFile  string
	// P2PAnnounceAddr overrides the address advertised to agents via the gRPC
	// auth response. Required when the router runs behind NAT or inside Docker,
	// where the local listen address is not reachable from outside.
	// Example: /dns4/my-host.example.com/tcp/8903
	P2PAnnounceAddr string

	// P2PMaxConnsPerIP caps the number of concurrent libp2p connections the
	// router accepts from a single source IP (a /32 IPv4 or /56 IPv6 prefix).
	// go-libp2p's resource manager defaults this to 8, which is too low when
	// many agents reach the router through one shared NAT/egress IP (e.g. a
	// Kubernetes SNAT gateway): once 8 agents are connected, the next agent's
	// connection is accepted at TCP but reset during the Noise handshake.
	// Keep this comfortably above the number of agents behind a single egress
	// IP — rule of thumb >= 2x the fleet size — to absorb reconnect overlap
	// during rollouts, where a restarting agent briefly holds both its old
	// (not yet timed out) and its new connection.
	P2PMaxConnsPerIP int

	// Timeouts
	RequestTimeout      time.Duration
	HealthCheckInterval time.Duration // how often the health monitor goroutine runs (check frequency)
	UnhealthyAfter      time.Duration // mark agent unhealthy after this long without a heartbeat
	RemoveAfter         time.Duration // remove agent after this long without a heartbeat
	HeartbeatInterval   time.Duration

	// Queue settings
	QueueSize int
	// MaxConcurrentForwards limits the forwards in flight above the pools'
	// own shares (internal/slots): each pool (a model and its reservation)
	// may always forward what its replicas take at once (max_inflight ×
	// healthy replicas; no limit when only a token budget bounds it;
	// DefaultMaxInflightPerReplica × replicas otherwise; one replica's
	// share for a pool with none healthy). Requests above their pool's
	// share wait for this limit in arrival order, for at most
	// ForwardSlotWait. Must be > 0.
	// Flag: --max-concurrent.
	MaxConcurrentForwards int
	// MaxForwards is the ceiling on all forwards in flight, the pools'
	// shares included: the shares add up, and every request in flight costs
	// the router memory (about 135 KiB plus its body). At the ceiling a new
	// request gets 503 no_capacity with Retry-After at once, whatever its
	// pool, and one pool holds at most half of the ceiling within its
	// share. 0 removes the ceiling; otherwise at least MaxConcurrentForwards.
	// Flag: --max-forwards   Env: HIVENET_ROUTER_MAX_FORWARDS
	MaxForwards int
	// ForwardSlotWait bounds how long a request above its pool's share
	// waits for one of the MaxConcurrentForwards slots before it gets 429
	// concurrency_limit_exceeded with Retry-After: a short wait and a
	// retry, instead of a queue that lasts until the request timeout. A
	// request released by a wake is not bound by it (the hold limits bound
	// those). 0 waits until the request's deadline.
	// Env: HIVENET_ROUTER_FORWARD_SLOT_WAIT (a Go duration, e.g. "5s").
	ForwardSlotWait time.Duration

	// Storage
	DiskDBPath             string        // path for the persistent BadgerDB instance (engineHistory)
	ResetDiskDB            bool          // if true, wipe DiskDBPath on startup (testing / schema migrations)
	FlushPeriod            time.Duration // interval for BadgerDB value-log GC on diskDB
	DiskDBTTLDays          int           // TTL for diskDB entries in days; 0 means no expiry
	UniversalFlushInterval time.Duration // how often universalHistory counters are flushed to diskDB

	// Session
	SessionTTL time.Duration

	// Security
	// JWTSecret is the shared HMAC-SHA256 key used to sign and verify agent JWTs.
	// Must match between router and all agents. Required — startup fails if
	// empty — unless agents authenticate with signed agent tokens
	// (AgentTokenPublicKeysFile), which leave it unused.
	JWTSecret string

	// AgentTokenPublicKeysFile turns on signed agent tokens: agents present a
	// token signed for them with an Ed25519 key they never hold, the router
	// verifies it with the public keys of this file (one, or two during a
	// rotation; re-read every minute and on SIGHUP), and the model,
	// reservation and country an agent declares must be the token's. Tokens
	// signed with the JWT secret are refused. Requires AgentTokenAudience,
	// GRPCTLSCertFile and GRPCTLSKeyFile.
	// Env: HIVENET_ROUTER_AGENT_TOKEN_PUBLIC_KEYS_FILE.
	// Flag: --agent-token-public-keys-file.
	AgentTokenPublicKeysFile string
	// AgentTokenAudience is the name a signed agent token must be issued for
	// (the router pool): a token for another pool is refused.
	// Env: HIVENET_ROUTER_AGENT_TOKEN_AUDIENCE. Flag: --agent-token-audience.
	AgentTokenAudience string
	// AgentTokenReload is how often the public keys file is re-read.
	// Default 1m; no flag (tests shorten it).
	AgentTokenReload time.Duration
	// ReplicaClaimTTL is how long the claim of an agent on its replica ID
	// lives in the shared store without being renewed, and ReplicaClaimRenew
	// how often a router renews the claims of the agents that send it
	// heartbeats. With a shared store one agent serves a replica ID in the
	// whole site: an agent with another identity is refused on every router
	// while the claim lives. Defaults 30s and 10s; no flags (tests shorten
	// them).
	ReplicaClaimTTL   time.Duration
	ReplicaClaimRenew time.Duration

	// GRPCTLSCertFile and GRPCTLSKeyFile are the certificate and key the
	// agents' gRPC endpoint serves, re-read every minute so a renewed
	// certificate is picked up. Empty: a certificate derived from the JWT
	// secret, which agents pin. Required with signed agent tokens.
	// Env: HIVENET_ROUTER_GRPC_TLS_CERT_FILE, HIVENET_ROUTER_GRPC_TLS_KEY_FILE.
	// Flags: --grpc-tls-cert-file, --grpc-tls-key-file.
	GRPCTLSCertFile string
	GRPCTLSKeyFile  string

	// PrefixHashKey keys the prefix block hashes agents report for
	// prefix-aware routing; agents hold the same key. Not a credential.
	// Empty: derived from the JWT secret, or, with signed agent tokens,
	// prefix-aware routing is off. Env: HIVENET_ROUTER_PREFIX_HASH_KEY.
	// Flag: --prefix-hash-key-file.
	PrefixHashKey string

	// Cross-site redirect (internal/redirect, contract 3 v3). SiteID is this
	// router's site ID in the sibling map; empty (the default) disables
	// redirects entirely. RedirectSecrets holds the token signing secrets as
	// "id:secret" lines (parsed by redirect.ParseSecrets: the first signs,
	// every line verifies; required when SiteID is set). RedirectTokenTTL is
	// how long a token stays valid (60s: an overloaded client took up to ~46s
	// between the 307 and its follow-up). RedirectAllowedDomains lists the
	// host suffixes a sibling-map URL must end with (parsed by
	// redirect.ParseDomains; required when SiteID is set). Invalid values stop
	// startup.
	// Env: HIVENET_ROUTER_SITE_ID, HIVENET_ROUTER_REDIRECT_SECRETS
	// (comma-separated id:secret), HIVENET_ROUTER_REDIRECT_TOKEN_TTL,
	// HIVENET_ROUTER_REDIRECT_ALLOWED_DOMAINS (comma-separated).
	// Flag: --site-id, --redirect-secret-file (one id:secret per line),
	// --redirect-token-ttl, --redirect-allowed-domains.
	SiteID                 string
	RedirectSecrets        string
	RedirectTokenTTL       time.Duration
	RedirectAllowedDomains string

	// RedirectOverloadSpill turns on the overload spill: a request for a
	// model served here but full is redirected to a sibling site the map's
	// fresh hints show warm and not full. Only acts with SiteID set and a
	// sibling map that places the model on another site in scope.
	// Env: HIVENET_ROUTER_REDIRECT_OVERLOAD_SPILL (default true)
	// Flag: --redirect-overload-spill
	RedirectOverloadSpill bool

	// Hold-at-zero (internal/wake): a request for a model the sibling map
	// places on this site with scale_from_zero, while no healthy agent
	// serves it, is held until the model wakes. Needs SiteID. WakeHoldBudget
	// is the longest a request is held when its placement has no
	// hold_budget (5m: a large model can take several minutes to wake).
	// WakeHoldMax caps the requests held per model and pool, shared fairly
	// among the key owners holding requests for it (n owners → at most
	// WakeHoldMax/n each, at least 1), WakeHoldMaxPerKey per
	// API key and model (so one key cannot take a model's whole share), and
	// WakeHoldMaxTotal across all models (which bounds the memory held
	// requests use); past any of them a request gets 503 model_waking at
	// once. WakeKeepAlive is the delay before, and interval between, the
	// keepalive bytes a held request receives (0 disables them). Invalid
	// values stop startup.
	// Env: HIVENET_ROUTER_WAKE_HOLD_BUDGET, HIVENET_ROUTER_WAKE_HOLD_MAX,
	// HIVENET_ROUTER_WAKE_HOLD_MAX_PER_KEY, HIVENET_ROUTER_WAKE_HOLD_MAX_TOTAL,
	// HIVENET_ROUTER_WAKE_KEEPALIVE.
	// Flag: --wake-hold-budget, --wake-hold-max, --wake-hold-max-per-key,
	// --wake-hold-max-total, --wake-keepalive.
	WakeHoldBudget    time.Duration
	WakeHoldMax       int
	WakeHoldMaxPerKey int
	WakeHoldMaxTotal  int
	WakeKeepAlive     time.Duration

	// Wake limits (hold at zero, shared pool only): how many models an owner
	// (the tenant of an API key) may wake from zero at this location per
	// sliding hour (WakeLimitPerOwner), and how many all owners together
	// may (WakeLimitTotal). Only the request that starts a wake counts;
	// requests that join a wake in progress are free. Over a limit, a
	// request for a model at zero gets 429 wake_limit_exceeded; models
	// already up are served as usual. Counted site-wide through the shared
	// store when one is configured. 0 (the default) disables each limit.
	// Env: HIVENET_ROUTER_WAKE_LIMIT_PER_OWNER, HIVENET_ROUTER_WAKE_LIMIT_TOTAL
	// Flag: --wake-limit-per-owner, --wake-limit-total
	WakeLimitPerOwner int
	WakeLimitTotal    int

	// DrainGrace is how long the router, on SIGTERM, waits for the inference
	// requests in progress (streams, held requests) to finish before it
	// closes them. It exits as soon as they are all done. A pool sets it to
	// the longest a request can live: the hold budget plus --request-timeout.
	// Default 5s. Env: HIVENET_ROUTER_DRAIN_GRACE. Flag: --drain-grace.
	DrainGrace time.Duration
	// DrainDelay is how long the router, on SIGTERM, goes on accepting and
	// serving requests while it already reports not ready. A load balancer
	// learns that a router is leaving a moment after the router does (its
	// next readiness probe, or the endpoint update of its orchestrator), and
	// the requests it sends meanwhile would find the listener closed. 0
	// closes the listener at once.
	// Default 3s. Env: HIVENET_ROUTER_DRAIN_DELAY. Flag: --drain-delay.
	DrainDelay time.Duration
	// ClientBodyTimeout is how long a client has to send its whole request
	// body on an inference endpoint; after it the request gets 408 and its
	// connection is closed. ClientWriteTimeout is how long one write of an
	// answer to a client may take: a client that stops reading its answer
	// has it ended. Without them a slow client keeps its request in flight
	// for as long as it likes, which inflates the load an autoscaler reads
	// and holds every drain to its full grace. 0 removes a bound.
	// Default 60s each. Env: HIVENET_ROUTER_CLIENT_BODY_TIMEOUT,
	// HIVENET_ROUTER_CLIENT_WRITE_TIMEOUT.
	ClientBodyTimeout  time.Duration
	ClientWriteTimeout time.Duration

	// MaxRequestBytes caps request body size on the /v1/* inference endpoints,
	// protecting the router from memory exhaustion by an oversized payload
	// (bodies are buffered before parsing). Default 10 MB.
	// Env: HIVENET_ROUTER_MAX_REQUEST_BYTES (value in bytes).
	MaxRequestBytes int64

	// MaxAgentResponseBytes caps the body of a non-streaming agent answer
	// (chat, embeddings, rerank), which the router reads whole before it
	// answers. An embeddings or rerank answer above it gets a final 502
	// backend_error; a chat answer above it is an agent failure, and the
	// request is retried on another agent. A non-200 answer is read up to
	// 64 KiB only, whatever this value. It bounds each answer, not the
	// total the router holds: an answer already read and still being sent
	// to its client no longer holds a forward slot (--max-forwards).
	// Default 256 MiB, above a full embeddings batch.
	// Env: HIVENET_ROUTER_MAX_AGENT_RESPONSE_BYTES (value in bytes, > 0).
	MaxAgentResponseBytes int64

	// Protocol
	ProtocolID string

	// Routing policy
	PolicyFile      string // path to routing policy YAML; empty = built-in default (least-loaded)
	PolicyModelDir  string // path to directory of per-model policy YAML files; empty = disabled
	MaxTriesPerStep int    // global default for steps that don't set max_tries
	// SemanticPinMax caps the semantic task pins held in memory;
	// SemanticPinMaxPerKey caps one API key's share so a single caller cannot
	// evict everyone else's pins. At either cap the least recently used pin is
	// evicted.
	// Env: HIVENET_ROUTER_SEMANTIC_PIN_MAX / HIVENET_ROUTER_SEMANTIC_PIN_MAX_PER_KEY
	// Flag: --semantic-pin-max / --semantic-pin-max-per-key
	SemanticPinMax       int
	SemanticPinMaxPerKey int
	// ImageTokensDefault is the token estimate for one image of a model the
	// router has not yet seen answer a request with images; from then on it
	// learns the model's cost per image from the backend's usage.
	// Env: HIVENET_ROUTER_IMAGE_TOKENS_DEFAULT · Flag: --image-tokens-default
	ImageTokensDefault int
	// SemanticDecisionLog is the path of the JSONL log that records every semantic
	// alias decision. Empty = disabled.
	// Env: HIVENET_ROUTER_SEMANTIC_DECISION_LOG  Flag: --semantic-decision-log
	SemanticDecisionLog string
	// SemanticDecisionLogBuffer is how many decision records may queue before
	// new ones are dropped (counted in hivenet_semantic_decision_log_dropped_total).
	// Env: HIVENET_ROUTER_SEMANTIC_DECISION_LOG_BUFFER  Flag: --semantic-decision-log-buffer
	SemanticDecisionLogBuffer int

	// Per-model wait queue: max requests that park waiting for a slot before being rejected.
	// 0 disables the wait queue (any ErrNoCapacity immediately escalates to the fallback chain).
	QueueDepth int

	// AdmissionQueueDepth is the per-model queue of requests waiting for room
	// in the occupancy budget (B2). Negative (the default) uses QueueDepth.
	// Env: HIVENET_ROUTER_ADMISSION_QUEUE_DEPTH  Flag: --admission-queue-depth
	AdmissionQueueDepth int

	// AdmitFraction scales a model's KV token capacity into the occupancy admit
	// budget: a request is admitted only while the weighted in-flight token sum
	// stays within AdmitFraction × admit_budget_tokens. Below 1.0 it leaves head-
	// room for token-estimate error. The default is 0.90, safe now that the
	// learned per-model estimator (with true-up on backend usage) replaced the
	// len/4 heuristic that under-counted coding inputs — before that the fraction
	// was held at 0.85 to absorb the error. Range (0,1]; values outside clamp to 1.
	// Env: HIVENET_ROUTER_ADMIT_FRACTION
	AdmitFraction float64

	// AdmitFromEngineKV takes a model's occupancy budget (B2) from the KV-cache
	// size its engines report when the policy sets no admit_budget_tokens.
	// false leaves B2 off unless the policy sets it.
	// Env: HIVENET_ROUTER_ADMIT_FROM_ENGINE_KV (default true)
	AdmitFromEngineKV bool

	// DefaultMaxInflightPerReplica bounds the requests in flight per healthy
	// replica of a model that has no occupancy budget: its policy sets neither
	// admit_budget_tokens nor max_inflight and its engines report no KV-cache
	// size (Ollama, llama.cpp, custom). 0 leaves such models unbounded.
	// Env: HIVENET_ROUTER_DEFAULT_MAX_INFLIGHT_PER_REPLICA (default 8)
	DefaultMaxInflightPerReplica int

	// AdmitParkTimeout bounds how long an over-budget request waits for occupancy
	// to free before it is rejected with 429. 0 rejects immediately.
	// Env: HIVENET_ROUTER_ADMIT_PARK_TIMEOUT (a Go duration, e.g. "250ms").
	AdmitParkTimeout time.Duration

	// RPMBurstSeconds sizes the per-tenant RPM token bucket's burst as that many
	// seconds of the rate, instead of a full minute. 0 (default) keeps the legacy
	// full-minute burst; a short certified window (e.g. 10) stops a tenant from
	// spending its whole minute's quota in one instant — the anti-flood burst
	// control. Range [0,60); values outside keep the legacy full-minute burst.
	// Env: HIVENET_ROUTER_RPM_BURST_SECONDS
	RPMBurstSeconds int

	// Auth configuration file path.
	// Path to auth.yaml; if empty both /v1/* and /admin/* default to mode: none.
	// Env: HIVENET_ROUTER_AUTH_CONFIG
	AuthConfigFile string

	// AdminTokensFile is the admin tokens file: each admin token's name,
	// SHA-256 and scopes (keys, read, policy, map, relay, ops, all), so each
	// job gets a token that reaches only its own admin routes. Re-read every
	// minute. Cannot be used with HIVENET_ROUTER_ADMIN_API_KEYS, whose keys
	// reach every route. Env: HIVENET_ROUTER_ADMIN_TOKENS_FILE.
	// Flag: --admin-tokens-file.
	AdminTokensFile string
	// AdminTokensReload is how often the admin tokens file is re-read.
	// Default 1m; no flag (tests shorten it).
	AdminTokensReload time.Duration
	// AdminStreamRecheck is how often a long-lived admin stream (the
	// registration and demand feeds) re-checks its caller's token, so a
	// token removed from the admin tokens file does not keep a stream it
	// opened before. Default 25s; no flag (tests shorten it).
	AdminStreamRecheck time.Duration
	// MetricsBearerTokenFile is the file MetricsBearerToken was read from
	// (--metrics-bearer-token-file). It holds the /metrics token, or two
	// tokens on separate lines while the token is being changed, and is
	// re-read every AdminTokensReload, so the token changes without a
	// restart and with no scrape refused. Empty: the token is fixed.
	MetricsBearerTokenFile string

	// TrustedProxies lists the proxies (addresses or CIDRs) whose
	// X-Forwarded-For and X-Real-IP give the client's address. Empty: no proxy
	// is trusted, and the client's address is the connection's. Env:
	// HIVENET_ROUTER_TRUSTED_PROXIES (comma-separated). Flag: --trusted-proxies.
	TrustedProxies []string

	// AuthMode overrides the auth mode when no auth.yaml is provided.
	// Values: "none" (default), "api-key", "dynamic".
	// Env: HIVENET_ROUTER_AUTH_MODE
	AuthMode string

	// QuotaBackend selects the storage backend for per-tenant quota enforcement.
	//   "memory" (default) — in-process counters only; state is lost on restart.
	//   "badger"           — in-process counters flushed to BadgerDB diskDB;
	//                        token usage survives router restarts.
	// Env: HIVENET_ROUTER_QUOTA_BACKEND
	QuotaBackend string

	// Shared counters (router high availability). With SyncStore "valkey" the
	// routers of one site enforce each key's rate and daily limits
	// together through one Valkey; "" or "none" keeps every counter local to
	// this router. Excludes QuotaBackend "badger".
	//   SyncValkeyAddrs     comma-separated host:port list — Sentinel
	//                       addresses when SyncSentinelMaster is set, else
	//                       Valkey addresses
	//   SyncSentinelMaster  Sentinel master set name (empty: direct connection)
	//   SyncValkeyPassword  password for Valkey and Sentinel (flag: file)
	//   SyncValkeyTLS       connect with TLS
	//   SyncInterval        how often usage is published and read (default 1s)
	//   SyncMinRouters      routers assumed while the store is unreachable or
	//                       before it first answers (default 1; set it to the
	//                       number of routers of the site)
	//   RouterID            stable identity of this router (default: hostname)
	// Env: HIVENET_ROUTER_SYNC_STORE, HIVENET_ROUTER_SYNC_VALKEY_ADDRS,
	// HIVENET_ROUTER_SYNC_VALKEY_SENTINEL_MASTER, HIVENET_ROUTER_SYNC_VALKEY_PASSWORD,
	// HIVENET_ROUTER_SYNC_VALKEY_TLS, HIVENET_ROUTER_SYNC_INTERVAL, HIVENET_ROUTER_SYNC_MIN_ROUTERS,
	// HIVENET_ROUTER_ROUTER_ID
	SyncStore          string
	SyncValkeyAddrs    string
	SyncSentinelMaster string
	SyncValkeyPassword string
	SyncValkeyTLS      bool
	SyncValkeyTLSCA    string // PEM CA bundle for Valkey/Sentinel TLS; empty = system roots
	SyncInterval       time.Duration
	SyncMinRouters     int
	SyncSite           string // key prefix in the shared store; empty = SiteID, else "default"
	RouterID           string

	// AdvertiseGRPCAddr is the gRPC address (host:port) agents reach this
	// router at. With a shared store each router publishes it, and every
	// router hands the agents the list of the site's live routers, so an
	// agent given one router connects to all of them. Empty: not advertised.
	// Env: HIVENET_ROUTER_ADVERTISE_GRPC_ADDR  Flag: --advertise-grpc-addr
	AdvertiseGRPCAddr string

	// StorageIsolation selects where the on-disk BadgerDB instances (history,
	// quota counters, dynamic key store) run:
	//   - "process" (default): in a helper child process of the router, so a
	//     hung or frozen volume makes the stores unavailable but cannot stall
	//     the router itself (BadgerDB writes through memory-mapped files, and a
	//     blocked page fault would otherwise stop the whole Go runtime,
	//     including the liveness endpoint).
	//   - "inline": inside the router process, as before this option existed.
	// Flag: --storage-isolation   Env: HIVENET_ROUTER_STORAGE_ISOLATION
	StorageIsolation string

	// StorageCallTimeout bounds each call to a storage helper before the store
	// is reported unavailable (process isolation only). Default 3s.
	// Env: HIVENET_ROUTER_STORAGE_CALL_TIMEOUT
	StorageCallTimeout time.Duration

	// KeyStoreBackend selects the persistence backend for the dynamic API key
	// registry (dynamic auth mode only; static keys live in auth.yaml).
	//   "memory" (default) — the registry is RAM-only; state is lost on
	//                        restart and rebuilt by the upstream key-sync
	//                        service (the router is a cache, never the source
	//                        of truth for keys).
	//   "badger"           — the registry is persisted to a dedicated BadgerDB
	//                        at KeyStorePath on every mutation and used as a
	//                        warm-start cache on startup (bounded by
	//                        KeyStoreMaxAge), so a restarted router serves keys
	//                        before the upstream key-sync service re-pushes.
	// Flag: --key-store   Env: HIVENET_ROUTER_KEY_STORE
	KeyStoreBackend string

	// KeyStorePath is the directory of the key-store BadgerDB. It is separate
	// from DiskDBPath so --reset-disk-db and --reset-key-store each wipe only
	// their own data. Created with mode 0700.
	// Flag: --key-store-path   Env: HIVENET_ROUTER_KEY_STORE_PATH
	KeyStorePath string

	// KeyStoreMaxAge bounds the staleness of a restored snapshot: one whose
	// last write or last key-sync confirmation (whichever is older) is older
	// than this, or that was never confirmed, is discarded at startup (the router starts
	// empty, as in memory mode). 0 disables the bound — only for deployments
	// with no upstream key-sync service, where the snapshot is the only copy.
	// Flag: --key-store-max-age   Env: HIVENET_ROUTER_KEY_STORE_MAX_AGE
	KeyStoreMaxAge time.Duration

	// KeyStoreSecret is the router-only secret the key-store record MAC key is
	// derived from (HKDF). Required when KeyStoreBackend is "badger", at least
	// 32 bytes, and must differ from JWTSecret (which every agent also holds).
	// Changing it discards the persisted registry (one cold start).
	// Flag: --key-store-secret-file   Env: HIVENET_ROUTER_KEY_STORE_SECRET
	KeyStoreSecret string

	// ResetKeyStore wipes the key-store directory on startup (use to recover
	// from an unreadable snapshot; only meaningful when KeyStoreBackend is
	// "badger"). One-shot: remove it after use.
	// Flag: --reset-key-store   Env: HIVENET_ROUTER_RESET_KEY_STORE
	ResetKeyStore bool

	// MultiTenant hardens the router for serving several customers: it turns
	// on RequireModelAllowlist, CacheSalt (unless explicitly off) and
	// HideAgentIdentity, and startup refuses API or admin auth mode none, a
	// /metrics without a bearer token on anything but a loopback or private
	// address, no Valkey store (SyncStore) or no Valkey password, and an
	// audit log it cannot open (see router.ApplyMultiTenant,
	// ValidateIsolationSettings, ValidateIsolationProviders).
	// Flag: --multi-tenant   Env: HIVENET_ROUTER_MULTI_TENANT
	MultiTenant bool

	// ReadyWhenSynced keeps /ready at 503 until the router holds what its
	// control plane pushes: every API key (auth.DynamicKeyProvider.Complete)
	// and, with SiteID, the sibling map; and, with SyncStore, until the
	// agents the site's other routers serve are connected here too, for at
	// most ReadyAgentWait. A load balancer then sends no request to a router
	// that would refuse valid keys or has no agent for the model. Needs API
	// auth mode dynamic. The pushes must reach a router that is not ready.
	// Flag: --ready-when-synced   Env: HIVENET_ROUTER_READY_WHEN_SYNCED
	ReadyWhenSynced bool

	// ReadyAgentWait is how long after its start a router with
	// ReadyWhenSynced waits for the agents, so one that cannot reach it does
	// not keep it out of service. It is longer than an agent's longest retry
	// delay (30 s), so an agent that was waiting to retry has come back.
	// Flag: --ready-agent-wait   Env: HIVENET_ROUTER_READY_AGENT_WAIT
	ReadyAgentWait time.Duration

	// ReadyKeysMaxWait is how long a router with ReadyWhenSynced goes on
	// waiting for one owner's API keys after their replace was first
	// refused for a reason the key-sync service has to fix (a stale version,
	// a key registered to another owner). After it the router serves without
	// that owner's keys, so one owner cannot keep it out of service for
	// every owner. 0 waits without limit.
	// Flag: --ready-keys-max-wait   Env: HIVENET_ROUTER_READY_KEYS_MAX_WAIT
	ReadyKeysMaxWait time.Duration

	// ReadyMaxSnapshotAge is how recently a restored key store must have
	// been written for its keys to be taken as complete at once. The router
	// stamps its store once a minute while it runs, so an older store means
	// the router was stopped meanwhile (a pod scaled down and back up on its
	// old volume): its keys are restored, but it is not ready until the
	// key-sync service has replaced every owner, so it does not serve keys
	// revoked while it was stopped. 0 means no limit; otherwise at least 2m.
	// Flag: --ready-max-snapshot-age   Env: HIVENET_ROUTER_READY_MAX_SNAPSHOT_AGE
	ReadyMaxSnapshotAge time.Duration

	// RequireModelAllowlist makes a key with no model allowlist (no `models`
	// / `allowed_models` and no `quota.per_model`) unable to call or list any
	// model, instead of every model. For shared multi-tenant routers, where an
	// unrestricted key would reach models served for other customers.
	// Flag: --require-model-allowlist   Env: HIVENET_ROUTER_REQUIRE_MODEL_ALLOWLIST
	RequireModelAllowlist bool

	// MetricsBearerToken, when set, makes /metrics require
	// "Authorization: Bearer <token>". The series name every tenant and key.
	// Flag: --metrics-bearer-token-file   Env: HIVENET_ROUTER_METRICS_BEARER_TOKEN
	MetricsBearerToken string

	// HideAgentIdentity leaves the agent's peer ID, organization, machine,
	// version and last-seen time out of the client-facing GET /v1/models/:model
	// (the admin view keeps them).
	// Flag: --hide-agent-identity   Env: HIVENET_ROUTER_HIDE_AGENT_IDENTITY
	HideAgentIdentity bool

	// CacheSalt sets a per-tenant cache_salt on every request forwarded to an
	// engine that supports it (vLLM) and strips any client-sent cache_salt, so
	// tenants never share prefix-cache blocks (prefix-cache timing side
	// channel). Requires CacheSaltSecret.
	// Flag: --cache-salt   Env: HIVENET_ROUTER_CACHE_SALT
	CacheSalt bool
	// CacheSaltSet records that CacheSalt was set explicitly (flag or env), so
	// --multi-tenant turns salting on by default but honours an explicit off.
	CacheSaltSet bool

	// CacheSaltSecret keys the per-tenant salt HMAC. At least 32 bytes, the same
	// on every router in front of the same agents, and never given to agents.
	// Flag: --cache-salt-secret-file   Env: HIVENET_ROUTER_CACHE_SALT_SECRET
	CacheSaltSecret string

	// Billing service (internal/billing). BillingMode "central-gate" admits
	// every inference request through the billing service and drains its
	// usage to it; the billed user is the API key's tenant. "off" (default)
	// changes nothing. Keys with a reservation (dedicated replicas) are never
	// billed through it.
	//   BillingMode          off | central-gate (needs BillingURLs)
	//   BillingURLs          comma-separated base URLs of the service replicas
	//                        (active/standby, not shards); https unless BillingInsecure
	//   BillingTokenFile     bearer token sent on every call, re-read when it changes
	//   BillingCAFile        CA bundle the service's certificate must chain to
	//   BillingInsecure      accept http:// URLs (tests and local rigs only)
	//   BillingSite          stamped on usage records (default: SyncSite)
	//   BillingSpoolDir      outage buffer on local disk ("" = memory only)
	//   BillingTTL           re-ask about an allowed user after this (45s)
	//   BillingStaleCeiling  service unreachable: serve a cached user at most this long (2h)
	// Env: HIVENET_ROUTER_BILLING_MODE, HIVENET_ROUTER_BILLING_URL,
	// HIVENET_ROUTER_BILLING_TOKEN_FILE, HIVENET_ROUTER_BILLING_CA_FILE,
	// HIVENET_ROUTER_BILLING_INSECURE, HIVENET_ROUTER_BILLING_SITE,
	// HIVENET_ROUTER_BILLING_SPOOL_DIR, HIVENET_ROUTER_BILLING_TTL,
	// HIVENET_ROUTER_BILLING_STALE_CEILING. The router id is RouterID.
	BillingMode         string
	BillingURLs         []string
	BillingTokenFile    string
	BillingCAFile       string
	BillingInsecure     bool
	BillingSite         string
	BillingSpoolDir     string
	BillingTTL          time.Duration
	BillingStaleCeiling time.Duration

	// EnvErrors collects invalid environment values that LoadFromEnv could
	// not apply and that must stop startup (see the key-store settings).
	EnvErrors []error

	// IgnoredProviderKeyEnvs names the removed router-wide provider key
	// variables (HIVENET_ROUTER_OPENAI_API_KEY, HIVENET_ROUTER_ANTHROPIC_API_KEY)
	// found set: the router warns that it ignores them. They served the
	// policies' fallback_provider, which bring your own key (an API key's
	// external_fallback) replaced: the router never sends a client's request
	// to the operator's provider account.
	IgnoredProviderKeyEnvs []string

	// ProviderBaseURLs overrides the endpoints of the clients' own provider
	// accounts (BYOK) by provider name:
	// HIVENET_ROUTER_OPENAI_BASE_URL, HIVENET_ROUTER_ANTHROPIC_BASE_URL.
	ProviderBaseURLs map[string]string
}

// DefaultConfig returns sensible defaults
func DefaultConfig() *Config {
	return &Config{
		HTTPPort:         ":8080",
		BillingMode:      BillingModeOff,
		GRPCPort:         ":50051",
		MetricsPort:      ":2112",
		P2PPort:          "9000",
		P2PListenAddr:    "127.0.0.1",
		P2PMaxConnsPerIP: 32, // > libp2p's default of 8; see field doc for the >= 2x fleet-size rule

		RequestTimeout:               10 * time.Minute,
		HealthCheckInterval:          5 * time.Second,
		UnhealthyAfter:               15 * time.Second, // 3× HeartbeatInterval — tolerates one missed heartbeat
		RemoveAfter:                  30 * time.Second, // 6× HeartbeatInterval — removes after ~5 missed heartbeats
		HeartbeatInterval:            5 * time.Second,
		ReadyAgentWait:               45 * time.Second,
		ReadyKeysMaxWait:             5 * time.Minute,
		ReadyMaxSnapshotAge:          10 * time.Minute,
		QueueSize:                    100,
		MaxConcurrentForwards:        50,
		MaxForwards:                  4000,
		ForwardSlotWait:              5 * time.Second,
		DiskDBPath:                   "./badger_disk",
		StorageIsolation:             "inline", // LoadFromEnv (the router binary) switches this to "process"
		StorageCallTimeout:           3 * time.Second,
		KeyStoreBackend:              "memory",
		KeyStorePath:                 "./badger_keystore",
		KeyStoreMaxAge:               15 * time.Minute,
		FlushPeriod:                  5 * time.Second,
		DiskDBTTLDays:                30,
		UniversalFlushInterval:       30 * time.Second,
		SessionTTL:                   1 * time.Hour,
		ProtocolID:                   "/hivenet_router/1.0.0",
		MaxTriesPerStep:              3,
		SemanticPinMax:               100_000,
		SemanticPinMaxPerKey:         10_000,
		ImageTokensDefault:           1024,
		QueueDepth:                   30,
		AdmissionQueueDepth:          -1,
		MaxRequestBytes:              10 << 20,  // 10 MB
		MaxAgentResponseBytes:        256 << 20, // 256 MiB
		AdmitFraction:                0.90,      // learned estimator + true-up now cover the token-estimate error
		AdmitParkTimeout:             250 * time.Millisecond,
		AdmitFromEngineKV:            true,
		DefaultMaxInflightPerReplica: 8,
		SyncInterval:                 time.Second,
		RedirectTokenTTL:             60 * time.Second,
		RedirectOverloadSpill:        true,
		WakeHoldBudget:               5 * time.Minute,
		WakeHoldMax:                  100,
		WakeHoldMaxPerKey:            20,
		WakeHoldMaxTotal:             1000,
		WakeKeepAlive:                15 * time.Second,
		DrainGrace:                   5 * time.Second,
		DrainDelay:                   3 * time.Second,
		ClientBodyTimeout:            60 * time.Second,
		ClientWriteTimeout:           60 * time.Second,
		AdminTokensReload:            time.Minute,
		AdminStreamRecheck:           25 * time.Second,
		AgentTokenReload:             time.Minute,
		ReplicaClaimTTL:              30 * time.Second,
		ReplicaClaimRenew:            10 * time.Second,

		// Semantic decision log queue (the log itself is off unless a path is set).
		SemanticDecisionLogBuffer: 4096,
	}
}

// LoadFromEnv overrides the default configuration with values from environment variables.
// This allows runtime customization without code changes.
func LoadFromEnv() *Config {
	cfg := DefaultConfig()
	// The router binary isolates its on-disk databases in a helper process by
	// default. DefaultConfig stays "inline" so tests and library users, whose
	// executable is not the router, never try to re-execute themselves.
	if runtime.GOOS != "windows" { // process isolation passes descriptors 3 and 4 to the helper
		cfg.StorageIsolation = "process"
	}

	if v := os.Getenv("HIVENET_ROUTER_HTTP_PORT"); v != "" {
		cfg.HTTPPort = v
	}
	if v := os.Getenv("HIVENET_ROUTER_GRPC_PORT"); v != "" {
		cfg.GRPCPort = v
	}
	if v := os.Getenv("HIVENET_ROUTER_METRICS_PORT"); v != "" {
		cfg.MetricsPort = v
	}
	cfg.AdminAddr = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_ADMIN_ADDR"))
	cfg.AdminTLSCertFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_ADMIN_TLS_CERT_FILE"))
	cfg.AdminTLSKeyFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_ADMIN_TLS_KEY_FILE"))
	cfg.HTTPTLSCertFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_HTTP_TLS_CERT_FILE"))
	cfg.HTTPTLSKeyFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_HTTP_TLS_KEY_FILE"))
	if v := os.Getenv("HIVENET_ROUTER_P2P_PORT"); v != "" {
		cfg.P2PPort = v
	}
	if v := os.Getenv("HIVENET_ROUTER_P2P_MAX_CONNS_PER_IP"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.P2PMaxConnsPerIP = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_QUEUE_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.QueueSize = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_FORWARD_SLOT_WAIT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			cfg.ForwardSlotWait = d
		} else {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_FORWARD_SLOT_WAIT=%q: must be a duration of 0 or more, such as 5s", v))
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_MAX_FORWARDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.MaxForwards = n
		} else {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_MAX_FORWARDS=%q: must be 0 or more", v))
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_DISK_DB_PATH"); v != "" {
		cfg.DiskDBPath = v
	}
	if v := os.Getenv("HIVENET_ROUTER_REQUEST_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.RequestTimeout = d
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_POLICY_FILE"); v != "" {
		cfg.PolicyFile = v
	}
	if v := os.Getenv("HIVENET_ROUTER_POLICY_MODEL_DIR"); v != "" {
		cfg.PolicyModelDir = v
	}
	if v := os.Getenv("HIVENET_ROUTER_SEMANTIC_DECISION_LOG"); v != "" {
		cfg.SemanticDecisionLog = v
	}
	for env, dst := range map[string]*int{
		"HIVENET_ROUTER_SEMANTIC_PIN_MAX":             &cfg.SemanticPinMax,
		"HIVENET_ROUTER_SEMANTIC_PIN_MAX_PER_KEY":     &cfg.SemanticPinMaxPerKey,
		"HIVENET_ROUTER_IMAGE_TOKENS_DEFAULT":         &cfg.ImageTokensDefault,
		"HIVENET_ROUTER_SEMANTIC_DECISION_LOG_BUFFER": &cfg.SemanticDecisionLogBuffer,
	} {
		if v := os.Getenv(env); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				*dst = n
			}
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_MAX_TRIES_PER_STEP"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxTriesPerStep = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_QUEUE_DEPTH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.QueueDepth = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_ADMISSION_QUEUE_DEPTH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.AdmissionQueueDepth = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_ADMIT_FRACTION"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 && f <= 1 {
			cfg.AdmitFraction = f
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_ADMIT_FROM_ENGINE_KV"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_ADMIT_FROM_ENGINE_KV=%q: %w", v, err))
		} else {
			cfg.AdmitFromEngineKV = b
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_DEFAULT_MAX_INFLIGHT_PER_REPLICA"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_DEFAULT_MAX_INFLIGHT_PER_REPLICA=%q: must be 0 or more", v))
		} else {
			cfg.DefaultMaxInflightPerReplica = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_ADMIT_PARK_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			cfg.AdmitParkTimeout = d
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_RPM_BURST_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n < 60 {
			cfg.RPMBurstSeconds = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_SESSION_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.SessionTTL = d
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_JWT_SECRET"); v != "" {
		cfg.JWTSecret = v
	}
	// Cross-site redirect values are validated strictly (like the key store):
	// a typo must stop startup, not silently disable or weaken redirects.
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_SITE_ID")); v != "" {
		cfg.SiteID = v
	}
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_REDIRECT_SECRETS")); v != "" {
		// One id:secret per comma here; redirect.ParseSecrets reads lines.
		cfg.RedirectSecrets = strings.ReplaceAll(v, ",", "\n")
	}
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_REDIRECT_TOKEN_TTL")); v != "" {
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_REDIRECT_TOKEN_TTL=%q: %w", v, err))
		case d <= 0:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_REDIRECT_TOKEN_TTL=%q: must be > 0", v))
		default:
			cfg.RedirectTokenTTL = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_REDIRECT_ALLOWED_DOMAINS")); v != "" {
		cfg.RedirectAllowedDomains = v
	}
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_REDIRECT_OVERLOAD_SPILL")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_REDIRECT_OVERLOAD_SPILL=%q: %w", v, err))
		} else {
			cfg.RedirectOverloadSpill = b
		}
	}
	// Hold-at-zero values and the drain grace are validated strictly too.
	for env, dst := range map[string]struct {
		d         *time.Duration
		allowZero bool
	}{
		"HIVENET_ROUTER_WAKE_HOLD_BUDGET":     {&cfg.WakeHoldBudget, false},
		"HIVENET_ROUTER_WAKE_KEEPALIVE":       {&cfg.WakeKeepAlive, true},
		"HIVENET_ROUTER_DRAIN_GRACE":          {&cfg.DrainGrace, false},
		"HIVENET_ROUTER_DRAIN_DELAY":          {&cfg.DrainDelay, true},
		"HIVENET_ROUTER_CLIENT_BODY_TIMEOUT":  {&cfg.ClientBodyTimeout, true},
		"HIVENET_ROUTER_CLIENT_WRITE_TIMEOUT": {&cfg.ClientWriteTimeout, true},
	} {
		v := strings.TrimSpace(os.Getenv(env))
		if v == "" {
			continue
		}
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: %w", env, v, err))
		case d < 0 || (d == 0 && !dst.allowZero):
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: must be > 0", env, v))
		default:
			*dst.d = d
		}
	}
	for env, dst := range map[string]*int{
		"HIVENET_ROUTER_WAKE_HOLD_MAX":         &cfg.WakeHoldMax,
		"HIVENET_ROUTER_WAKE_HOLD_MAX_PER_KEY": &cfg.WakeHoldMaxPerKey,
		"HIVENET_ROUTER_WAKE_HOLD_MAX_TOTAL":   &cfg.WakeHoldMaxTotal,
	} {
		v := strings.TrimSpace(os.Getenv(env))
		if v == "" {
			continue
		}
		if n, err := strconv.Atoi(v); err != nil || n <= 0 {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: must be an integer > 0", env, v))
		} else {
			*dst = n
		}
	}
	// The wake limits accept 0 (off).
	for env, dst := range map[string]*int{
		"HIVENET_ROUTER_WAKE_LIMIT_PER_OWNER": &cfg.WakeLimitPerOwner,
		"HIVENET_ROUTER_WAKE_LIMIT_TOTAL":     &cfg.WakeLimitTotal,
	} {
		v := strings.TrimSpace(os.Getenv(env))
		if v == "" {
			continue
		}
		if n, err := strconv.Atoi(v); err != nil || n < 0 {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: must be an integer >= 0", env, v))
		} else {
			*dst = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_MAX_REQUEST_BYTES"); v != "" {
		// n == 0 is a valid value meaning "disabled"; only reject negatives.
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			cfg.MaxRequestBytes = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_MAX_AGENT_RESPONSE_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			cfg.MaxAgentResponseBytes = n
		} else {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_MAX_AGENT_RESPONSE_BYTES=%q: must be an integer > 0", v))
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_AUTH_CONFIG"); v != "" {
		cfg.AuthConfigFile = v
	}
	if v := os.Getenv("HIVENET_ROUTER_ADMIN_TOKENS_FILE"); v != "" {
		cfg.AdminTokensFile = v
	}
	if v := os.Getenv("HIVENET_ROUTER_AGENT_TOKEN_PUBLIC_KEYS_FILE"); v != "" {
		cfg.AgentTokenPublicKeysFile = strings.TrimSpace(v)
	}
	if v := os.Getenv("HIVENET_ROUTER_AGENT_TOKEN_AUDIENCE"); v != "" {
		cfg.AgentTokenAudience = strings.TrimSpace(v)
	}
	if v := os.Getenv("HIVENET_ROUTER_GRPC_TLS_CERT_FILE"); v != "" {
		cfg.GRPCTLSCertFile = strings.TrimSpace(v)
	}
	if v := os.Getenv("HIVENET_ROUTER_GRPC_TLS_KEY_FILE"); v != "" {
		cfg.GRPCTLSKeyFile = strings.TrimSpace(v)
	}
	if v := os.Getenv("HIVENET_ROUTER_PREFIX_HASH_KEY"); v != "" {
		cfg.PrefixHashKey = strings.TrimSpace(v)
	}
	if v := os.Getenv("HIVENET_ROUTER_TRUSTED_PROXIES"); v != "" {
		if err := ValidateTrustedProxies(SplitList(v)); err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_TRUSTED_PROXIES=%q: %w", v, err))
		} else {
			cfg.TrustedProxies = SplitList(v)
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_AUTH_MODE"); v != "" {
		cfg.AuthMode = v
	}
	if v := os.Getenv("HIVENET_ROUTER_QUOTA_BACKEND"); v != "" {
		cfg.QuotaBackend = v
	}
	cfg.SyncStore = os.Getenv("HIVENET_ROUTER_SYNC_STORE")
	cfg.SyncValkeyAddrs = os.Getenv("HIVENET_ROUTER_SYNC_VALKEY_ADDRS")
	cfg.SyncSentinelMaster = os.Getenv("HIVENET_ROUTER_SYNC_VALKEY_SENTINEL_MASTER")
	cfg.SyncValkeyPassword = os.Getenv("HIVENET_ROUTER_SYNC_VALKEY_PASSWORD")
	cfg.RouterID = os.Getenv("HIVENET_ROUTER_ROUTER_ID")
	cfg.SyncValkeyTLSCA = os.Getenv("HIVENET_ROUTER_SYNC_VALKEY_TLS_CA_FILE")
	if v := os.Getenv("HIVENET_ROUTER_SYNC_VALKEY_TLS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_SYNC_VALKEY_TLS=%q: %w", v, err))
		}
		cfg.SyncValkeyTLS = b
	}
	if v := os.Getenv("HIVENET_ROUTER_SYNC_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_SYNC_INTERVAL=%q: %w", v, err))
		} else {
			cfg.SyncInterval = d
		}
	}
	cfg.SyncSite = os.Getenv("HIVENET_ROUTER_SYNC_SITE")
	loadBillingEnv(cfg)
	cfg.AdvertiseGRPCAddr = os.Getenv("HIVENET_ROUTER_ADVERTISE_GRPC_ADDR")
	if v := os.Getenv("HIVENET_ROUTER_SYNC_MIN_ROUTERS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_SYNC_MIN_ROUTERS=%q: must be a positive integer", v))
		} else {
			cfg.SyncMinRouters = n
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_KEY_STORE"); v != "" {
		cfg.KeyStoreBackend = v
	}
	// Strict, like the key-store values: a typo must stop startup, not
	// silently fall back to a different isolation mode.
	if v := os.Getenv("HIVENET_ROUTER_STORAGE_ISOLATION"); v != "" {
		if v != "process" && v != "inline" {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_STORAGE_ISOLATION=%q: must be \"process\" or \"inline\"", v))
		} else {
			cfg.StorageIsolation = v
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_STORAGE_CALL_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_STORAGE_CALL_TIMEOUT=%q: %w", v, err))
		case d <= 0:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_STORAGE_CALL_TIMEOUT=%q: must be > 0", v))
		default:
			cfg.StorageCallTimeout = d
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_KEY_STORE_PATH"); v != "" {
		cfg.KeyStorePath = v
	}
	// Key-store values are validated strictly: the max age is a security
	// bound, so a typo ("15min") must stop startup rather than silently fall
	// back to the default. Errors are collected in EnvErrors.
	if v := os.Getenv("HIVENET_ROUTER_KEY_STORE_MAX_AGE"); v != "" {
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_KEY_STORE_MAX_AGE=%q: %w", v, err))
		case d < 0:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_KEY_STORE_MAX_AGE=%q: must be >= 0", v))
		default:
			cfg.KeyStoreMaxAge = d
		}
	}
	if v := os.Getenv("HIVENET_ROUTER_RESET_KEY_STORE"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_RESET_KEY_STORE=%q: %w", v, err))
		} else {
			cfg.ResetKeyStore = b
		}
	}
	// Trimmed like --key-store-secret-file, so the same secret yields the same
	// MAC key whichever source provides it.
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_KEY_STORE_SECRET")); v != "" {
		cfg.KeyStoreSecret = v
	}
	envBool(cfg, "HIVENET_ROUTER_MULTI_TENANT", &cfg.MultiTenant)
	envBool(cfg, "HIVENET_ROUTER_READY_WHEN_SYNCED", &cfg.ReadyWhenSynced)
	for env, dst := range map[string]*time.Duration{
		"HIVENET_ROUTER_READY_AGENT_WAIT":       &cfg.ReadyAgentWait,
		"HIVENET_ROUTER_READY_KEYS_MAX_WAIT":    &cfg.ReadyKeysMaxWait,
		"HIVENET_ROUTER_READY_MAX_SNAPSHOT_AGE": &cfg.ReadyMaxSnapshotAge,
	} {
		v := os.Getenv(env)
		if v == "" {
			continue
		}
		switch d, err := time.ParseDuration(v); {
		case err != nil:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: %w", env, v, err))
		case d < 0:
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: must be >= 0", env, v))
		default:
			*dst = d
		}
	}
	envBool(cfg, "HIVENET_ROUTER_REQUIRE_MODEL_ALLOWLIST", &cfg.RequireModelAllowlist)
	// Only a value that parses counts as set: an empty variable must not opt
	// a multi-tenant router out of prefix-cache isolation.
	cfg.CacheSaltSet = envBool(cfg, "HIVENET_ROUTER_CACHE_SALT", &cfg.CacheSalt)
	envBool(cfg, "HIVENET_ROUTER_HIDE_AGENT_IDENTITY", &cfg.HideAgentIdentity)
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_METRICS_BEARER_TOKEN")); v != "" {
		cfg.MetricsBearerToken = v
	}
	// Trimmed like --cache-salt-secret-file, so either source gives the same salts.
	if v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_CACHE_SALT_SECRET")); v != "" {
		cfg.CacheSaltSecret = v
	}
	for _, env := range []string{"HIVENET_ROUTER_OPENAI_API_KEY", "HIVENET_ROUTER_ANTHROPIC_API_KEY"} {
		if os.Getenv(env) != "" {
			cfg.IgnoredProviderKeyEnvs = append(cfg.IgnoredProviderKeyEnvs, env)
		}
	}
	for name, env := range map[string]string{"openai": "HIVENET_ROUTER_OPENAI_BASE_URL", "anthropic": "HIVENET_ROUTER_ANTHROPIC_BASE_URL"} {
		if v := strings.TrimRight(strings.TrimSpace(os.Getenv(env)), "/"); v != "" {
			if cfg.ProviderBaseURLs == nil {
				cfg.ProviderBaseURLs = map[string]string{}
			}
			cfg.ProviderBaseURLs[name] = v
		}
	}

	return cfg
}

// RouterList returns the routers the agent connects to: Routers, or the
// single RouterGRPCAddr when Routers is empty. Duplicates are dropped.
func (c *AgentConfig) RouterList() []string {
	list := c.Routers
	if len(list) == 0 && c.RouterGRPCAddr != "" {
		list = []string{c.RouterGRPCAddr}
	}
	seen := map[string]bool{}
	var out []string
	for _, r := range list {
		if r = strings.TrimSpace(r); r != "" && !seen[r] {
			seen[r] = true
			out = append(out, r)
		}
	}
	return out
}

// envBool sets *dst from the boolean environment variable name when it is
// set and not empty, collecting an unparsable value in cfg.EnvErrors (which
// stops startup). It reports whether it assigned a value.
func envBool(cfg *Config, name string, dst *bool) bool {
	v := os.Getenv(name)
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: %w", name, v, err))
		return false
	}
	*dst = b
	return true
}

// AgentConfig holds configuration specific to agents
type AgentConfig struct {
	Model          string // Model name override; auto-detected if empty
	HealthURL      string // Custom health endpoint (required for engine=custom)
	Capacity       int
	Version        string
	Region         string
	Country        string // ISO 3166-1 alpha-2 country the agent runs in; empty = undeclared
	ReservedFor    string // reservation this agent serves exclusively (dedicated); empty = shared
	Tags           []string
	Organization   string // Cloud provider / compute provider (e.g. AWS, OVH, Hivenet Compute)
	Machine        string // Machine name within the organization
	RouterGRPCAddr string
	RouterP2PAddr  string
	// Routers lists the gRPC addresses of every router of the site; the agent
	// keeps one independent session with each. Empty means [RouterGRPCAddr].
	Routers    []string
	BackendURL string
	// BackendAPIKey, when non-empty, is sent on every request the agent makes
	// to its backend (health checks, model discovery, metrics, inference) as
	// Authorization: Bearer <key>, replacing the client's credentials; any
	// x-api-key header is dropped. Use it when the backend requires its own key,
	// e.g. vLLM, SGLang or llama.cpp started with --api-key. The key is sent
	// only to the BackendURL and HealthURL hosts; a request to any other host
	// (such as a redirect) goes out with no Authorization header.
	// Empty (default) forwards the client's headers unchanged. Surrounding
	// whitespace is trimmed from both the env value and the file contents.
	// Env: HIVENET_ROUTER_BACKEND_API_KEY  Flag: --backend-api-key-file
	BackendAPIKey string
	Engine        string
	HTTPTimeout   time.Duration
	// StreamWriteIdleTimeout bounds how long a single streaming-response chunk may
	// block while being written back to the router. Applied as a rolling per-chunk
	// deadline so a reader that stops reading cannot leave the agent's write blocked
	// forever (which leaks libp2p streams and eventually exhausts the resource manager).
	// 0 disables it.
	StreamWriteIdleTimeout time.Duration
	// RouterConnectTimeout bounds one connection attempt to a router, TLS
	// handshake included. Short by default, so an agent that still resolves
	// a restarted router's old address gives up and resolves again; raise it
	// when the routers are reached over a slow link.
	// Flag: --router-connect-timeout   Env: HIVENET_AGENT_ROUTER_CONNECT_TIMEOUT
	RouterConnectTimeout time.Duration
	IdentityPath         string // Path to the persistent libp2p private key file (Ed25519)

	// P2PListenPort is the local port of the agent's libp2p node, bound to
	// 127.0.0.1 only (0 = random). The agent needs no inbound port: it dials the
	// router, and the router sends inference back over that connection.
	P2PListenPort int

	// HardwareSampleInterval controls how often the background sampler collects
	// GPU/CPU/memory readings. The latest snapshot is included in every heartbeat.
	HardwareSampleInterval time.Duration

	// EngineSampleInterval controls how often the fast poller scrapes the engine's
	// metrics endpoint (e.g. vLLM /metrics).
	EngineSampleInterval time.Duration

	// JWTSecret is the shared HMAC-SHA256 key used to sign agent JWTs presented
	// to the router at authentication time. Must match the router's JWTSecret.
	// Not used with a signed agent token (AgentToken).
	JWTSecret string

	// AgentToken is a signed agent token: issued for this replica, with its
	// model, reservation and country, by whoever holds the signing key. It
	// replaces JWTSecret, which must then be unset. Read from AgentTokenFile
	// at every authentication when that is set, so a renewed token is used
	// without a restart. Env: HIVENET_AGENT_TOKEN.
	AgentToken string
	// AgentTokenFile is the file AgentToken is read from.
	// Env: HIVENET_AGENT_TOKEN_FILE. Flag: --agent-token-file.
	AgentTokenFile string

	// RouterCAFile holds the CA certificates (PEM) that the routers' gRPC
	// certificates must chain to; only they are trusted, never the system's.
	// Required with a signed agent token, whose routers serve a certificate
	// from files. Re-read at every connection. Env: HIVENET_AGENT_ROUTER_CA_FILE.
	// Flag: --router-ca-file.
	RouterCAFile string
	// RouterTLSServerName is the name the routers' certificates must carry,
	// instead of the host of each router address (for addresses that are
	// IPs). Env: HIVENET_AGENT_ROUTER_TLS_SERVER_NAME.
	// Flag: --router-tls-server-name.
	RouterTLSServerName string

	// PrefixHashKey keys the prefix block hashes; it must be the router's.
	// Empty: derived from JWTSecret, or, with a signed agent token, prefix
	// reporting is off. Env: HIVENET_AGENT_PREFIX_HASH_KEY.
	// Flag: --prefix-hash-key-file.
	PrefixHashKey string

	// RoutingSignalInterval controls how often the agent pushes fresh engine and
	// hardware metrics to the router's /routing-signals endpoint, independently
	// of the heartbeat. This is the primary freshness knob for routing decisions.
	//
	// The push always carries the latest cached snapshot. If RoutingSignalInterval
	// is shorter than a sample interval, the same snapshot is pushed multiple times
	// until a new one is collected — this is harmless. Set this to EngineSampleInterval
	// (500ms) so engine metrics reach the router without additional delay.
	RoutingSignalInterval time.Duration

	// KVEventsEndpoint is the ZMQ address the engine publishes its KV-cache
	// events on (vLLM and SGLang --kv-events-config), for prefix-aware
	// routing. Empty: not subscribed. Must be a local address: the events
	// carry prompt token IDs.
	KVEventsEndpoint string

	// KVEventsAllowRemote accepts a KVEventsEndpoint that is not a loopback
	// address. Off: such an endpoint is refused (no subscription).
	KVEventsAllowRemote bool

	// GPUDevicesFile is an optional path to a file containing the GPU UUIDs the
	// engine was assigned (one UUID per line or comma-separated). When set, the
	// hardware collector restricts NVML metrics to only those GPUs, ignoring any
	// other GPUs visible on the node. Leave empty to report all visible GPUs
	// (default bare-metal behaviour).
	GPUDevicesFile string

	// GPUModel is an operator-supplied hardware identifier used as routing metadata
	// (e.g. "RTX4090", "RTX5090"). Sent to the router at authentication time and
	// available as a match filter in routing policy YAML.
	// Env: HIVENET_ROUTER_GPU_MODEL  Flag: --gpu-model
	GPUModel string

	// DeploymentID identifies the logical deployment this agent serves. Supplied
	// by whatever schedules the agent and included in the /register payload so
	// the router can stamp deployment_id on routed metrics.
	// Empty when the agent is run directly (local dev, bare-metal).
	// Env: HIVENET_ROUTER_DEPLOYMENT_ID  Flag: --deployment-id
	DeploymentID string

	// ReplicaID identifies this specific replica of DeploymentID. Sent in the
	// /register payload so the router surfaces it on /admin/routing-table and
	// emits it on the registration change feed. Together the two form a stable
	// join key an external scheduler can use to map a router row back to the
	// workload it started. Empty when the agent is run directly.
	// Env: HIVENET_ROUTER_REPLICA_ID  Flag: --replica-id
	ReplicaID string

	// HideLLM controls whether this agent is excluded from the /v1/models listing.
	// When true, the agent still accepts requests but does not appear to clients
	// browsing the model catalogue.
	HideLLM bool

	// LLMPrettyName is a human-readable display name for the model served by this
	// agent (e.g. "xLAM 8B"). Shown as-is in /v1/models responses.
	LLMPrettyName string

	// LLMInfo is a short free-text description of the model's capabilities or
	// intended use (e.g. "A small model useful for FC"). Shown in /v1/models.
	LLMInfo string

	// Capability declares what type of inference this agent serves.
	// Valid values: "llm" (default), "embedding", "reranker".
	// Controls which libp2p endpoint the agent registers (/v1/chat/completions,
	// /v1/embeddings, or /v1/rerank) and how the router routes requests to it.
	Capability string
}

// SignedAgentTokens reports whether the agent authenticates with a signed
// agent token rather than the shared JWT secret.
func (c *AgentConfig) SignedAgentTokens() bool {
	return c.AgentToken != "" || c.AgentTokenFile != ""
}

// SignedAgentTokens reports whether agents authenticate with signed agent
// tokens rather than the shared JWT secret.
func (c *Config) SignedAgentTokens() bool { return c.AgentTokenPublicKeysFile != "" }

// BuildVersion is the agent version, injected at build time via
//
//	-ldflags="-X hivenet_router/internal/config.BuildVersion=<sha>"
//
// Falls back to "dev" for local builds.
var BuildVersion = "dev"

// DefaultAgentConfig returns sensible agent defaults
func DefaultAgentConfig() *AgentConfig {
	return &AgentConfig{
		JWTSecret:              os.Getenv("HIVENET_ROUTER_JWT_SECRET"),
		AgentToken:             strings.TrimSpace(os.Getenv("HIVENET_AGENT_TOKEN")),
		AgentTokenFile:         strings.TrimSpace(os.Getenv("HIVENET_AGENT_TOKEN_FILE")),
		RouterCAFile:           strings.TrimSpace(os.Getenv("HIVENET_AGENT_ROUTER_CA_FILE")),
		RouterTLSServerName:    strings.TrimSpace(os.Getenv("HIVENET_AGENT_ROUTER_TLS_SERVER_NAME")),
		PrefixHashKey:          strings.TrimSpace(os.Getenv("HIVENET_AGENT_PREFIX_HASH_KEY")),
		BackendAPIKey:          strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BACKEND_API_KEY")),
		Model:                  "", // Auto-detected from backend if empty
		Capacity:               10,
		Version:                BuildVersion,
		Region:                 "UE-France",
		Tags:                   []string{"production"},
		Organization:           "Unknown",
		Machine:                "Unknown",
		RouterGRPCAddr:         "localhost:50051",
		RouterP2PAddr:          "/ip4/127.0.0.1/tcp/9000",
		BackendURL:             "http://localhost:8888",
		Engine:                 "vllm",
		Capability:             "llm",
		HTTPTimeout:            120 * time.Second,
		StreamWriteIdleTimeout: 60 * time.Second,
		RouterConnectTimeout:   3 * time.Second,
		IdentityPath:           "./agent_identity.key",
		HardwareSampleInterval: 2 * time.Second,
		EngineSampleInterval:   500 * time.Millisecond,
		RoutingSignalInterval:  500 * time.Millisecond,
	}
}

// loadBillingEnv reads the billing service settings (see Config.BillingURLs).
func loadBillingEnv(cfg *Config) {
	cfg.BillingMode = BillingModeOff
	switch v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_MODE")); v {
	case "", BillingModeOff:
	case BillingModeCentralGate:
		cfg.BillingMode = v
	default:
		cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_BILLING_MODE=%q: must be off or central-gate", v))
	}
	for _, u := range strings.Split(os.Getenv("HIVENET_ROUTER_BILLING_URL"), ",") {
		if u = strings.TrimSpace(u); u != "" {
			cfg.BillingURLs = append(cfg.BillingURLs, u)
		}
	}
	switch v := strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_INSECURE")); v {
	case "", "false", "0":
	case "true", "1":
		cfg.BillingInsecure = true
	default:
		cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_BILLING_INSECURE=%q: must be true or false", v))
	}
	if cfg.BillingMode == BillingModeCentralGate {
		if len(cfg.BillingURLs) == 0 {
			cfg.EnvErrors = append(cfg.EnvErrors, errors.New("HIVENET_ROUTER_BILLING_MODE=central-gate needs HIVENET_ROUTER_BILLING_URL"))
		} else if urls, err := billing.ValidateURLs(cfg.BillingURLs, cfg.BillingInsecure); err != nil {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("HIVENET_ROUTER_BILLING_URL: %w", err))
		} else {
			cfg.BillingURLs = urls
		}
	}
	cfg.BillingTokenFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_TOKEN_FILE"))
	cfg.BillingCAFile = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_CA_FILE"))
	cfg.BillingSite = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_SITE"))
	cfg.BillingSpoolDir = strings.TrimSpace(os.Getenv("HIVENET_ROUTER_BILLING_SPOOL_DIR"))
	for env, dst := range map[string]*time.Duration{
		"HIVENET_ROUTER_BILLING_TTL":           &cfg.BillingTTL,
		"HIVENET_ROUTER_BILLING_STALE_CEILING": &cfg.BillingStaleCeiling,
	} {
		v := strings.TrimSpace(os.Getenv(env))
		if v == "" {
			continue
		}
		if d, err := time.ParseDuration(v); err != nil || d <= 0 {
			cfg.EnvErrors = append(cfg.EnvErrors, fmt.Errorf("%s=%q: must be a duration > 0", env, v))
		} else {
			*dst = d
		}
	}
}

// Billing modes (Config.BillingMode).
const (
	BillingModeOff         = "off"
	BillingModeCentralGate = "central-gate"
)

// SplitList splits a comma-separated value, trims each item and drops the
// empty ones.
func SplitList(v string) []string {
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// ValidateTrustedProxies checks that every trusted proxy is an IP address or
// a CIDR, written as IPv4 or as IPv6. An IPv4 address written inside IPv6
// (::ffff:10.0.0.1) is refused: it would not match the proxy's connection,
// which arrives as IPv4, and could match another sender.
func ValidateTrustedProxies(proxies []string) error {
	for _, p := range proxies {
		addr, err := netip.ParseAddr(p)
		if err != nil {
			prefix, perr := netip.ParsePrefix(p)
			if perr != nil {
				return fmt.Errorf("trusted proxy %q is neither an IP address nor a CIDR", p)
			}
			addr = prefix.Addr()
		}
		if addr.Is4In6() {
			return fmt.Errorf("trusted proxy %q is an IPv4 address written as IPv6: write it as IPv4 (%s)", p, addr.Unmap())
		}
	}
	return nil
}

// WideTrustedProxies returns the trusted proxies that cover so many
// addresses that they are no list of proxies: a prefix shorter than /8 for
// IPv4, than /16 for IPv6 (0.0.0.0/0 and ::/0, however they are written, and
// the halves that add up to them). Whoever can reach the router from such a
// range can set the client address of the audit and access logs.
func WideTrustedProxies(proxies []string) []string {
	var wide []string
	for _, p := range proxies {
		prefix, err := netip.ParsePrefix(p)
		if err != nil {
			continue // a single address
		}
		if limit := map[bool]int{true: 8, false: 16}[prefix.Addr().Is4()]; prefix.Bits() < limit {
			wide = append(wide, p)
		}
	}
	return wide
}
