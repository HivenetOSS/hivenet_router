// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package main is the entry point for the Hivenet Router.
//
// The router is the central orchestration hub of the Hivenet Router.
// It exposes three network interfaces:
//   - HTTP API (default :8080) — OpenAI-compatible client endpoint
//   - gRPC (default :50051) — Agent authentication and session bootstrapping
//   - libp2p (default :9000) — Persistent P2P data plane for agent communication
//
// Usage:
//
//	./hivenet-router [flags]
//	./hivenet-router --http-port :8080 --grpc-port :50051 --p2p-port 9000
package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	logging "github.com/ipfs/go-log/v2"

	"hivenet_router/internal/api"
	"hivenet_router/internal/config"
	"hivenet_router/internal/diskkv"
	"hivenet_router/internal/logger"
	"hivenet_router/internal/metrics"
	"hivenet_router/internal/redirect"
	"hivenet_router/internal/router"
	"hivenet_router/internal/tokencmd"
	"hivenet_router/internal/tracing"
)

var log = logging.Logger("router")

func main() {
	// The router re-executes itself as the storage helper that hosts the
	// on-disk BadgerDB instances (see internal/diskkv). It must start before
	// anything else: no logging, no flag parsing, no listeners.
	if len(os.Args) > 1 && os.Args[1] == diskkv.HelperCommand {
		os.Exit(diskkv.RunHelper(os.Args[2:]))
	}

	// "token create" signs a signed agent token, before any other setup.
	if len(os.Args) > 1 && os.Args[1] == "token" {
		os.Exit(tokencmd.Run(os.Args[2:], os.Stdout, os.Stderr))
	}

	// Handle "keygen" subcommand before any other setup.
	if len(os.Args) > 1 && os.Args[1] == "keygen" {
		runKeygen(os.Args[2:])
		return
	}

	// Setup routes go-log and the stdlib log through bounded, non-blocking
	// writers: a stalled container log drain drops (and counts) lines instead
	// of blocking a request goroutine.
	logger.Setup(nil)

	// Load configuration: env vars first (via LoadFromEnv), then CLI flags override below.
	// This establishes the precedence chain: CLI flag > env var > built-in default.
	cfg := config.LoadFromEnv()

	// Define CLI flags. Each flag falls back to the default from config if not provided.
	// This allows zero-config startup for local development while remaining configurable for production.
	httpPort := flag.String("http-port", cfg.HTTPPort, "HTTP API port")
	grpcPort := flag.String("grpc-port", cfg.GRPCPort, "gRPC auth port")
	p2pPort := flag.String("p2p-port", cfg.P2PPort, "libp2p port")
	p2pListenAddr := flag.String("p2p-listen-addr", cfg.P2PListenAddr, "libp2p listen address (e.g., 127.0.0.1 or 0.0.0.0)")
	p2pAnnounceAddr := flag.String("p2p-announce-addr", cfg.P2PAnnounceAddr, "libp2p address advertised to agents (required behind NAT/Docker, e.g. /dns4/my-host.example.com/tcp/8903)")
	p2pMaxConnsPerIP := flag.Int("p2p-max-conns-per-ip", cfg.P2PMaxConnsPerIP, "Max concurrent libp2p connections accepted from a single source IP. Raise above libp2p's default of 8 when many agents share one NAT/egress IP; keep >= 2x the fleet size")
	queueSize := flag.Int("queue-size", cfg.QueueSize, "Request queue size")
	requestTimeout := flag.Duration("request-timeout", cfg.RequestTimeout, "Request timeout")
	healthCheckInterval := flag.Duration("health-check-interval", cfg.HealthCheckInterval, "How often the health monitor runs (check frequency)")
	unhealthyAfter := flag.Duration("unhealthy-after", cfg.UnhealthyAfter, "Mark agent unhealthy after this long without a heartbeat (must be > heartbeat-interval)")
	removeAfter := flag.Duration("remove-after", cfg.RemoveAfter, "Remove agent after this long without a heartbeat (must be > unhealthy-after)")
	heartbeatInterval := flag.Duration("heartbeat-interval", cfg.HeartbeatInterval, "Heartbeat interval")
	diskDBPath := flag.String("disk-db-path", cfg.DiskDBPath, "Path for persistent BadgerDB (engine history, quota counters)")
	resetDiskDB := flag.Bool("reset-disk-db", false, "Wipe the persistent disk BadgerDB on startup — engine history and quota counters; the key store (--key-store-path) is not touched (use for testing or schema migrations)")
	storageIsolation := flag.String("storage-isolation", cfg.StorageIsolation, "Where the on-disk BadgerDB instances run: process (default; in a helper child process, so a frozen volume cannot stall the router) or inline (inside the router process)")
	keyStoreBackend := flag.String("key-store", cfg.KeyStoreBackend, "Dynamic API key registry persistence: memory (default) or badger (warm-start cache at --key-store-path)")
	keyStorePath := flag.String("key-store-path", cfg.KeyStorePath, "Directory of the dynamic key-store BadgerDB (separate from --disk-db-path; created with mode 0700)")
	keyStoreMaxAge := flag.Duration("key-store-max-age", cfg.KeyStoreMaxAge, "Discard a persisted key registry older than this at startup (0 = no limit; only for deployments without an upstream key-sync service)")
	keyStoreSecretFile := flag.String("key-store-secret-file", "", "Path to file containing the router-only key-store secret (env: HIVENET_ROUTER_KEY_STORE_SECRET; required with --key-store=badger, >= 32 bytes, must differ from the JWT secret)")
	cacheSalt := flag.Bool("cache-salt", cfg.CacheSalt, "Isolate tenants in the prefix cache of agents whose engine supports it (a per-tenant cache_salt, or cache_prompt=false on llama.cpp; see the engine table in the docs) and strip any client-sent cache_salt; requires a salt secret (env: HIVENET_ROUTER_CACHE_SALT)")
	cacheSaltSecretFile := flag.String("cache-salt-secret-file", "", "Path to file containing the router-only cache-salt secret (env: HIVENET_ROUTER_CACHE_SALT_SECRET; required with --cache-salt, >= 32 bytes, must differ from every other router secret; the same on every router in front of the same agents)")
	multiTenant := flag.Bool("multi-tenant", cfg.MultiTenant, "Harden for serving several customers: require model allowlists, isolate the prefix cache per tenant (opt out only with an explicit --cache-salt=false), hide agent identity; refuse auth mode none, insecure admin, a /metrics without a token on anything but a loopback or private address, no --sync-store=valkey with a password (however many routers), and an audit log it cannot open (env: HIVENET_ROUTER_MULTI_TENANT)")
	hideAgentIdentity := flag.Bool("hide-agent-identity", cfg.HideAgentIdentity, "Leave agent peer IDs, organization, machine, version and last-seen time out of GET /v1/models/:model (the admin view keeps them), and pass on only the backend response headers that describe the body (env: HIVENET_ROUTER_HIDE_AGENT_IDENTITY)")
	readyWhenSynced := flag.Bool("ready-when-synced", cfg.ReadyWhenSynced, "Report ready on /ready only once the router holds every API key the upstream key-sync service manages and, with --site-id, the sibling map, and, with --sync-store=valkey, the agents of the other routers are connected to it too (for at most 30 s); needs API auth mode dynamic, and a key-sync that reaches routers that are not ready (env: HIVENET_ROUTER_READY_WHEN_SYNCED)")
	readyAgentWait := flag.Duration("ready-agent-wait", cfg.ReadyAgentWait, "With --ready-when-synced and --sync-store=valkey: how long after its start the router waits for the agents the other routers serve (env: HIVENET_ROUTER_READY_AGENT_WAIT)")
	readyKeysMaxWait := flag.Duration("ready-keys-max-wait", cfg.ReadyKeysMaxWait, "With --ready-when-synced: how long the router goes on waiting for one owner's API keys after their replace was first refused as stale or for a key registered to another owner; after it the router serves without that owner's keys. 0 = no limit (env: HIVENET_ROUTER_READY_KEYS_MAX_WAIT)")
	readyMaxSnapshotAge := flag.Duration("ready-max-snapshot-age", cfg.ReadyMaxSnapshotAge, "With --ready-when-synced: a restored key store written longer ago than this (its router was stopped meanwhile) is not taken as complete: the router waits for the key-sync service to replace every owner. 0 = no limit, otherwise at least 2m (env: HIVENET_ROUTER_READY_MAX_SNAPSHOT_AGE)")
	requireModelAllowlist := flag.Bool("require-model-allowlist", cfg.RequireModelAllowlist, "Refuse every model to a key that has no model allowlist (models / allowed_models / quota.per_model), instead of allowing all; for shared multi-tenant routers (env: HIVENET_ROUTER_REQUIRE_MODEL_ALLOWLIST)")
	resetKeyStore := flag.Bool("reset-key-store", cfg.ResetKeyStore, "Wipe the persisted dynamic API key registry (--key-store-path) on startup (use to recover from an unreadable snapshot; requires --key-store=badger). One-shot: remove it afterwards — a restart with it still set wipes the registry again")
	diskDBTTLDays := flag.Int("disk-db-ttl", cfg.DiskDBTTLDays, "TTL for diskDB entries in days (0 = no expiry)")
	universalFlushInterval := flag.Duration("universal-flush-interval", cfg.UniversalFlushInterval, "How often universal history counters are flushed to diskDB")
	metricsPort := flag.String("metrics-port", cfg.MetricsPort, "Prometheus metrics listen address: \":2112\" (every interface) or host:port such as \"127.0.0.1:2112\" (env: HIVENET_ROUTER_METRICS_PORT)")
	adminAddr := flag.String("admin-addr", cfg.AdminAddr, "Serve the admin API (/admin/*) on its own listener at this address (e.g. \":8443\"), and no longer on --http-port; empty = /admin/* on --http-port (env: HIVENET_ROUTER_ADMIN_ADDR)")
	adminTLSCertFile := flag.String("admin-tls-cert-file", cfg.AdminTLSCertFile, "PEM certificate for HTTPS on --admin-addr, with --admin-tls-key-file; re-read every minute, so a renewed certificate needs no restart (env: HIVENET_ROUTER_ADMIN_TLS_CERT_FILE)")
	adminTLSKeyFile := flag.String("admin-tls-key-file", cfg.AdminTLSKeyFile, "PEM private key for HTTPS on --admin-addr, with --admin-tls-cert-file (env: HIVENET_ROUTER_ADMIN_TLS_KEY_FILE)")
	httpTLSCertFile := flag.String("http-tls-cert-file", cfg.HTTPTLSCertFile, "PEM certificate for HTTPS on --http-port, with --http-tls-key-file; re-read every minute, so a renewed certificate needs no restart. /health and /ready are also served on --metrics-port, in plain HTTP, for probes (env: HIVENET_ROUTER_HTTP_TLS_CERT_FILE)")
	httpTLSKeyFile := flag.String("http-tls-key-file", cfg.HTTPTLSKeyFile, "PEM private key for HTTPS on --http-port, with --http-tls-cert-file (env: HIVENET_ROUTER_HTTP_TLS_KEY_FILE)")
	metricsBearerTokenFile := flag.String("metrics-bearer-token-file", "", "Path to file containing a bearer token that /metrics requires (env: HIVENET_ROUTER_METRICS_BEARER_TOKEN); the series name every tenant and key")
	maxConcurrentForwards := flag.Int("max-concurrent", cfg.MaxConcurrentForwards, "Max forwards to agents in flight above the pools' own shares (a pool may always forward what its replicas take at once: max_inflight × its healthy replicas); requests above their pool's share wait for this limit in arrival order, for at most HIVENET_ROUTER_FORWARD_SLOT_WAIT (5s), then get 429")
	maxForwards := flag.Int("max-forwards", cfg.MaxForwards, "Ceiling on all forwards to agents in flight, the pools' shares included: at the ceiling a new request gets 503 no_capacity with Retry-After at once, and one pool holds at most half of it within its share. Size it to the router's memory: about 135 KiB per request in flight plus its body. 0 = no ceiling; otherwise at least --max-concurrent (env: HIVENET_ROUTER_MAX_FORWARDS)")
	policyFile := flag.String("policy-file", cfg.PolicyFile, "Path to routing policy YAML file (optional; omit to use built-in default)")
	policyModelDir := flag.String("policy-model-dir", cfg.PolicyModelDir, "Path to directory of per-model policy YAML files (optional; env: HIVENET_ROUTER_POLICY_MODEL_DIR)")
	semanticPinMax := flag.Int("semantic-pin-max", cfg.SemanticPinMax, "Max semantic task pins held in memory; LRU-evicted beyond (env: HIVENET_ROUTER_SEMANTIC_PIN_MAX)")
	semanticDecisionLog := flag.String("semantic-decision-log", cfg.SemanticDecisionLog, "Path of a JSONL file recording every semantic alias decision (optional; env: HIVENET_ROUTER_SEMANTIC_DECISION_LOG)")
	semanticDecisionLogBuffer := flag.Int("semantic-decision-log-buffer", cfg.SemanticDecisionLogBuffer, "Decision records queued before new ones are dropped (env: HIVENET_ROUTER_SEMANTIC_DECISION_LOG_BUFFER)")
	semanticPinMaxPerKey := flag.Int("semantic-pin-max-per-key", cfg.SemanticPinMaxPerKey, "Max semantic task pins per API key; LRU-evicted beyond (env: HIVENET_ROUTER_SEMANTIC_PIN_MAX_PER_KEY)")
	imageTokensDefault := flag.Int("image-tokens-default", cfg.ImageTokensDefault, "Token estimate for one image of a model not yet seen answer a request with images; then learned from usage (env: HIVENET_ROUTER_IMAGE_TOKENS_DEFAULT)")
	maxTriesPerStep := flag.Int("max-tries-per-step", cfg.MaxTriesPerStep, "Default maximum forward attempts per policy step (used when a step does not set max_tries)")
	defaultQueueDepth := flag.Int("queue-depth", cfg.QueueDepth, "Max concurrent waiters per model in the capacity wait queue; 0 disables the queue")
	admissionQueueDepth := flag.Int("admission-queue-depth", cfg.AdmissionQueueDepth, "Max requests per model waiting for room in the occupancy budget; 0 disables the queue, -1 uses --queue-depth (env: HIVENET_ROUTER_ADMISSION_QUEUE_DEPTH)")
	sessionTTL := flag.Duration("session-ttl", cfg.SessionTTL, "Session token TTL (must be > 5m; env: HIVENET_ROUTER_SESSION_TTL)")
	jwtSecretFile := flag.String("jwt-secret-file", "", "Path to file containing the HMAC-SHA256 secret (env: HIVENET_ROUTER_JWT_SECRET); not needed with --agent-token-public-keys-file")
	agentTokenPublicKeysFile := flag.String("agent-token-public-keys-file", cfg.AgentTokenPublicKeysFile, "Signed agent tokens: Ed25519 public keys (PEM, or base64 lines; one, or two during a rotation) that verify the agents' tokens; the model, reservation and country an agent declares must be its token's; tokens signed with the JWT secret are refused. Re-read every minute and on SIGHUP; a removed key ends its agents' sessions. Needs --agent-token-audience and --grpc-tls-cert-file (env: HIVENET_ROUTER_AGENT_TOKEN_PUBLIC_KEYS_FILE)")
	agentTokenAudience := flag.String("agent-token-audience", cfg.AgentTokenAudience, "Name the signed agent tokens must be issued for (the router pool); a token for another pool is refused (env: HIVENET_ROUTER_AGENT_TOKEN_AUDIENCE)")
	grpcTLSCertFile := flag.String("grpc-tls-cert-file", cfg.GRPCTLSCertFile, "Certificate (PEM) the agents' gRPC endpoint serves, re-read every minute; agents check it against --router-ca-file. Unset: a certificate derived from the JWT secret (env: HIVENET_ROUTER_GRPC_TLS_CERT_FILE)")
	grpcTLSKeyFile := flag.String("grpc-tls-key-file", cfg.GRPCTLSKeyFile, "Private key of --grpc-tls-cert-file (env: HIVENET_ROUTER_GRPC_TLS_KEY_FILE)")
	prefixHashKeyFile := flag.String("prefix-hash-key-file", "", "File holding the key of the prompt prefix hashes agents report, the same on routers and agents; not a credential, >= 32 bytes. Unset: derived from the JWT secret; with signed agent tokens, prefix-aware routing is off (env: HIVENET_ROUTER_PREFIX_HASH_KEY)")
	authConfigFile := flag.String("auth-config-file", cfg.AuthConfigFile, "Path to auth.yaml (env: HIVENET_ROUTER_AUTH_CONFIG)")
	adminTokensFile := flag.String("admin-tokens-file", cfg.AdminTokensFile, "Admin tokens file: each token's name, SHA-256 and scopes (keys, read, policy, map, relay, ops, all); re-read every minute; not with HIVENET_ROUTER_ADMIN_API_KEYS (env: HIVENET_ROUTER_ADMIN_TOKENS_FILE)")
	trustedProxies := flag.String("trusted-proxies", strings.Join(cfg.TrustedProxies, ","), "Comma-separated proxies (IP addresses or CIDRs) whose X-Forwarded-For and X-Real-IP give the client's address in the audit and access logs; empty: no proxy is trusted (env: HIVENET_ROUTER_TRUSTED_PROXIES)")
	siteID := flag.String("site-id", cfg.SiteID, "This router's site ID in the sibling map; enables cross-site redirect (env: HIVENET_ROUTER_SITE_ID)")
	redirectSecretFile := flag.String("redirect-secret-file", "", "Path to file of redirect-token signing secrets, one id:secret per line; the first signs, every line verifies (env: HIVENET_ROUTER_REDIRECT_SECRETS, comma-separated)")
	redirectTokenTTL := flag.Duration("redirect-token-ttl", cfg.RedirectTokenTTL, "How long a redirect token stays valid (env: HIVENET_ROUTER_REDIRECT_TOKEN_TTL)")
	redirectAllowedDomains := flag.String("redirect-allowed-domains", cfg.RedirectAllowedDomains, "Comma-separated host suffixes, such as .inference.hivecompute.ai, that every sibling-map URL must end with; required with --site-id (env: HIVENET_ROUTER_REDIRECT_ALLOWED_DOMAINS)")
	redirectOverloadSpill := flag.Bool("redirect-overload-spill", cfg.RedirectOverloadSpill, "Redirect a request for a model that is full here to a sibling site the sibling map shows warm and not full (env: HIVENET_ROUTER_REDIRECT_OVERLOAD_SPILL)")
	wakeHoldBudget := flag.Duration("wake-hold-budget", cfg.WakeHoldBudget, "Longest a request is held while a model scaled to zero wakes, when its sibling-map placement has no hold_budget (env: HIVENET_ROUTER_WAKE_HOLD_BUDGET)")
	wakeHoldMax := flag.Int("wake-hold-max", cfg.WakeHoldMax, "Most requests held per model and pool while it wakes, shared fairly among the key owners holding requests for it; more get 503 model_waking (env: HIVENET_ROUTER_WAKE_HOLD_MAX)")
	wakeHoldMaxPerKey := flag.Int("wake-hold-max-per-key", cfg.WakeHoldMaxPerKey, "Most requests held per API key and model while it wakes (env: HIVENET_ROUTER_WAKE_HOLD_MAX_PER_KEY)")
	wakeHoldMaxTotal := flag.Int("wake-hold-max-total", cfg.WakeHoldMaxTotal, "Most requests held across all models; bounds the memory held requests use (env: HIVENET_ROUTER_WAKE_HOLD_MAX_TOTAL)")
	wakeLimitPerOwner := flag.Int("wake-limit-per-owner", cfg.WakeLimitPerOwner, "Most models one owner may wake from zero in the shared pool per sliding hour at this location; more get 429 wake_limit_exceeded; 0 = no limit (env: HIVENET_ROUTER_WAKE_LIMIT_PER_OWNER)")
	wakeLimitTotal := flag.Int("wake-limit-total", cfg.WakeLimitTotal, "Most models all owners together may wake from zero in the shared pool per sliding hour at this location; 0 = no limit (env: HIVENET_ROUTER_WAKE_LIMIT_TOTAL)")
	drainGrace := flag.Duration("drain-grace", cfg.DrainGrace, "On SIGTERM, how long to wait for inference requests in progress (streams, held requests) before closing them; the router exits as soon as they are done. Set it to the longest a request can live: the hold budget plus --request-timeout (env: HIVENET_ROUTER_DRAIN_GRACE)")
	drainDelay := flag.Duration("drain-delay", cfg.DrainDelay, "On SIGTERM, how long the router goes on accepting and serving requests while it already reports not ready, so that a load balancer stops sending requests here before the listener closes; 0 closes it at once. Add it to the container's termination grace (env: HIVENET_ROUTER_DRAIN_DELAY)")
	wakeKeepAlive := flag.Duration("wake-keepalive", cfg.WakeKeepAlive, "Delay before, and interval between, keepalive bytes sent to a held request; 0 disables them (env: HIVENET_ROUTER_WAKE_KEEPALIVE)")

	syncStore := flag.String("sync-store", cfg.SyncStore, "Share each key's rate and daily limits with the other routers of this site: none (default) or valkey (env: HIVENET_ROUTER_SYNC_STORE)")
	syncValkeyAddrs := flag.String("sync-valkey-addrs", cfg.SyncValkeyAddrs, "Comma-separated host:port of Valkey, or of the Sentinels when --sync-valkey-sentinel-master is set (env: HIVENET_ROUTER_SYNC_VALKEY_ADDRS)")
	syncSentinelMaster := flag.String("sync-valkey-sentinel-master", cfg.SyncSentinelMaster, "Sentinel master set name; empty connects to Valkey directly (env: HIVENET_ROUTER_SYNC_VALKEY_SENTINEL_MASTER)")
	syncPasswordFile := flag.String("sync-valkey-password-file", "", "Path to a file holding the Valkey (and Sentinel) password (env: HIVENET_ROUTER_SYNC_VALKEY_PASSWORD)")
	syncTLS := flag.Bool("sync-valkey-tls", cfg.SyncValkeyTLS, "Connect to Valkey and Sentinel with TLS (env: HIVENET_ROUTER_SYNC_VALKEY_TLS)")
	syncTLSCA := flag.String("sync-valkey-tls-ca-file", cfg.SyncValkeyTLSCA, "PEM CA bundle that verifies Valkey and Sentinel with --sync-valkey-tls; empty uses the system roots (env: HIVENET_ROUTER_SYNC_VALKEY_TLS_CA_FILE)")
	advertiseGRPC := flag.String("advertise-grpc-addr", cfg.AdvertiseGRPCAddr, "gRPC address (host:port) agents reach this router at; with --sync-store the routers share it so agents find every router of the site (env: HIVENET_ROUTER_ADVERTISE_GRPC_ADDR)")
	syncSite := flag.String("sync-site", cfg.SyncSite, "Name of this site in the shared store: every router of the site uses the same one. Defaults to --site-id, else \"default\". Unlike --site-id it does not turn on cross-site redirect (env: HIVENET_ROUTER_SYNC_SITE)")
	syncMinRouters := flag.Int("sync-min-routers", max(cfg.SyncMinRouters, 1), "Routers of this site assumed while Valkey is unreachable or before it first answers; set it to the number of routers, so each one enforces its share (env: HIVENET_ROUTER_SYNC_MIN_ROUTERS)")
	syncInterval := flag.Duration("sync-interval", cfg.SyncInterval, "How often the routers exchange usage, between 100ms and 10s (env: HIVENET_ROUTER_SYNC_INTERVAL)")
	routerID := flag.String("router-id", cfg.RouterID, "Stable identity of this router among the routers of its site; defaults to the hostname, e.g. the pod name (env: HIVENET_ROUTER_ROUTER_ID)")

	flag.Parse()

	// Apply parsed flag values back into the config struct.
	// The config struct is the single source of truth passed to all router subsystems.
	cfg.HTTPPort = *httpPort
	cfg.GRPCPort = *grpcPort
	cfg.P2PPort = *p2pPort
	cfg.P2PListenAddr = *p2pListenAddr
	cfg.P2PAnnounceAddr = *p2pAnnounceAddr
	cfg.P2PMaxConnsPerIP = *p2pMaxConnsPerIP
	cfg.QueueSize = *queueSize
	cfg.RequestTimeout = *requestTimeout
	cfg.HealthCheckInterval = *healthCheckInterval
	cfg.UnhealthyAfter = *unhealthyAfter
	cfg.RemoveAfter = *removeAfter
	cfg.HeartbeatInterval = *heartbeatInterval
	cfg.DiskDBPath = *diskDBPath
	cfg.ResetDiskDB = *resetDiskDB
	if *storageIsolation != "process" && *storageIsolation != "inline" {
		log.Fatalf("--storage-isolation=%q: must be \"process\" or \"inline\"", *storageIsolation)
	}
	cfg.StorageIsolation = *storageIsolation
	cfg.KeyStoreBackend = *keyStoreBackend
	cfg.KeyStorePath = *keyStorePath
	cfg.KeyStoreMaxAge = *keyStoreMaxAge
	cfg.ResetKeyStore = *resetKeyStore
	cfg.ReadyWhenSynced = *readyWhenSynced
	cfg.ReadyAgentWait = *readyAgentWait
	cfg.ReadyKeysMaxWait = *readyKeysMaxWait
	cfg.ReadyMaxSnapshotAge = *readyMaxSnapshotAge
	cfg.RequireModelAllowlist = *requireModelAllowlist
	cfg.CacheSalt = *cacheSalt
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "cache-salt" {
			cfg.CacheSaltSet = true
		}
	})
	cfg.HideAgentIdentity = *hideAgentIdentity
	cfg.MultiTenant = *multiTenant
	router.ApplyMultiTenant(cfg) // also applied by router.New; here so the banner shows the effective settings
	cfg.DiskDBTTLDays = *diskDBTTLDays
	cfg.UniversalFlushInterval = *universalFlushInterval
	cfg.MetricsPort = *metricsPort
	cfg.AdminAddr = strings.TrimSpace(*adminAddr)
	cfg.AdminTLSCertFile = strings.TrimSpace(*adminTLSCertFile)
	cfg.AdminTLSKeyFile = strings.TrimSpace(*adminTLSKeyFile)
	cfg.HTTPTLSCertFile = strings.TrimSpace(*httpTLSCertFile)
	cfg.HTTPTLSKeyFile = strings.TrimSpace(*httpTLSKeyFile)
	cfg.MaxConcurrentForwards = *maxConcurrentForwards
	cfg.PolicyFile = *policyFile
	cfg.PolicyModelDir = *policyModelDir
	if *semanticPinMax < 1 || *semanticPinMaxPerKey < 1 {
		log.Fatalf("--semantic-pin-max and --semantic-pin-max-per-key must be >= 1")
	}
	cfg.SemanticPinMax = *semanticPinMax
	cfg.SemanticPinMaxPerKey = *semanticPinMaxPerKey
	cfg.ImageTokensDefault = *imageTokensDefault
	if *semanticDecisionLogBuffer < 1 {
		log.Fatalf("--semantic-decision-log-buffer must be >= 1")
	}
	cfg.SemanticDecisionLog = *semanticDecisionLog
	cfg.SemanticDecisionLogBuffer = *semanticDecisionLogBuffer
	if *maxTriesPerStep < 1 {
		log.Fatalf("--max-tries-per-step must be >= 1, got %d", *maxTriesPerStep)
	}
	cfg.MaxTriesPerStep = *maxTriesPerStep
	if *defaultQueueDepth < 0 {
		log.Fatalf("--queue-depth must be >= 0, got %d", *defaultQueueDepth)
	}
	cfg.QueueDepth = *defaultQueueDepth
	if *admissionQueueDepth < -1 {
		log.Fatalf("--admission-queue-depth must be >= -1, got %d", *admissionQueueDepth)
	}
	cfg.AdmissionQueueDepth = *admissionQueueDepth
	if *sessionTTL <= 5*time.Minute {
		log.Fatalf("--session-ttl must be greater than 5m (re-auth safety margin), got %v", *sessionTTL)
	}
	cfg.SessionTTL = *sessionTTL
	if *jwtSecretFile != "" {
		data, err := os.ReadFile(*jwtSecretFile)
		if err != nil {
			log.Fatalf("cannot read --jwt-secret-file %q: %v", *jwtSecretFile, err)
		}
		cfg.JWTSecret = strings.TrimSpace(string(data))
	}
	cfg.AgentTokenPublicKeysFile = strings.TrimSpace(*agentTokenPublicKeysFile)
	cfg.AgentTokenAudience = strings.TrimSpace(*agentTokenAudience)
	cfg.GRPCTLSCertFile = strings.TrimSpace(*grpcTLSCertFile)
	cfg.GRPCTLSKeyFile = strings.TrimSpace(*grpcTLSKeyFile)
	if *prefixHashKeyFile != "" {
		data, err := os.ReadFile(*prefixHashKeyFile)
		if err != nil {
			log.Fatalf("cannot read --prefix-hash-key-file %q: %v", *prefixHashKeyFile, err)
		}
		cfg.PrefixHashKey = strings.TrimSpace(string(data))
		if cfg.PrefixHashKey == "" {
			log.Fatalf("--prefix-hash-key-file %q is empty", *prefixHashKeyFile)
		}
	}
	if err := router.ValidateAgentAuth(cfg); err != nil {
		log.Fatal(err)
	}
	if *keyStoreSecretFile != "" {
		data, err := os.ReadFile(*keyStoreSecretFile)
		if err != nil {
			log.Fatalf("cannot read --key-store-secret-file %q: %v", *keyStoreSecretFile, err)
		}
		cfg.KeyStoreSecret = strings.TrimSpace(string(data))
	}
	if *metricsBearerTokenFile != "" {
		data, err := os.ReadFile(*metricsBearerTokenFile)
		if err != nil {
			log.Fatalf("cannot read --metrics-bearer-token-file %q: %v", *metricsBearerTokenFile, err)
		}
		cfg.MetricsBearerToken = strings.TrimSpace(string(data))
		if cfg.MetricsBearerToken == "" {
			// Asked for a token: an empty file must not leave /metrics open.
			log.Fatalf("--metrics-bearer-token-file %q is empty", *metricsBearerTokenFile)
		}
		cfg.MetricsBearerTokenFile = *metricsBearerTokenFile
	}
	if cfg.MetricsBearerToken != "" {
		if _, err := metrics.ParseMetricsTokens(cfg.MetricsBearerToken); err != nil {
			log.Fatalf("/metrics token (--metrics-bearer-token-file or HIVENET_ROUTER_METRICS_BEARER_TOKEN): %v", err)
		}
	}
	if *cacheSaltSecretFile != "" {
		data, err := os.ReadFile(*cacheSaltSecretFile)
		if err != nil {
			log.Fatalf("cannot read --cache-salt-secret-file %q: %v", *cacheSaltSecretFile, err)
		}
		cfg.CacheSaltSecret = strings.TrimSpace(string(data))
	}
	for _, err := range cfg.EnvErrors {
		log.Errorf("invalid environment value: %v", err)
	}
	if len(cfg.EnvErrors) > 0 {
		log.Fatalf("%d invalid environment value(s) — refusing to start", len(cfg.EnvErrors))
	}
	cfg.AuthConfigFile = *authConfigFile
	cfg.AdminTokensFile = strings.TrimSpace(*adminTokensFile)
	cfg.TrustedProxies = config.SplitList(*trustedProxies)
	if err := config.ValidateTrustedProxies(cfg.TrustedProxies); err != nil {
		log.Fatalf("--trusted-proxies: %v", err)
	}
	if len(cfg.TrustedProxies) == 0 {
		log.Info("trusted proxies: none: the audit and access logs record the connection's address and ignore X-Forwarded-For; behind a proxy, list it in --trusted-proxies")
	}
	for _, p := range config.WideTrustedProxies(cfg.TrustedProxies) {
		log.Warnf("--trusted-proxies %s trusts a very large range of senders: any client in it can set the source IP of the audit and access logs; list only your proxies", p)
	}
	cfg.SiteID = strings.TrimSpace(*siteID)
	if *redirectSecretFile != "" {
		data, err := os.ReadFile(*redirectSecretFile)
		if err != nil {
			log.Fatalf("cannot read --redirect-secret-file %q: %v", *redirectSecretFile, err)
		}
		cfg.RedirectSecrets = string(data) // redirect.ParseSecrets trims every line
	}
	if *redirectTokenTTL <= 0 {
		log.Fatalf("--redirect-token-ttl must be > 0, got %v", *redirectTokenTTL)
	}
	cfg.RedirectTokenTTL = *redirectTokenTTL
	cfg.RedirectAllowedDomains = strings.TrimSpace(*redirectAllowedDomains)
	cfg.RedirectOverloadSpill = *redirectOverloadSpill
	if *drainGrace <= 0 {
		log.Fatalf("--drain-grace must be > 0, got %v", *drainGrace)
	}
	if *drainDelay < 0 {
		log.Fatalf("--drain-delay must be 0 or more, got %v", *drainDelay)
	}
	cfg.DrainDelay = *drainDelay
	cfg.DrainGrace = *drainGrace
	if *maxConcurrentForwards <= 0 {
		log.Fatalf("--max-concurrent must be > 0, got %d", *maxConcurrentForwards)
	}
	if *maxForwards != 0 && *maxForwards < *maxConcurrentForwards {
		log.Fatalf("--max-forwards must be 0 (no ceiling) or at least --max-concurrent (%d), got %d", *maxConcurrentForwards, *maxForwards)
	}
	cfg.MaxForwards = *maxForwards
	switch {
	case *wakeHoldBudget <= 0:
		log.Fatalf("--wake-hold-budget must be > 0, got %v", *wakeHoldBudget)
	case *wakeHoldMax <= 0:
		log.Fatalf("--wake-hold-max must be > 0, got %d", *wakeHoldMax)
	case *wakeHoldMaxPerKey <= 0:
		log.Fatalf("--wake-hold-max-per-key must be > 0, got %d", *wakeHoldMaxPerKey)
	case *wakeHoldMaxTotal <= 0:
		log.Fatalf("--wake-hold-max-total must be > 0, got %d", *wakeHoldMaxTotal)
	case *wakeKeepAlive < 0:
		log.Fatalf("--wake-keepalive must be >= 0, got %v", *wakeKeepAlive)
	}
	cfg.WakeHoldBudget, cfg.WakeKeepAlive = *wakeHoldBudget, *wakeKeepAlive
	cfg.WakeHoldMax, cfg.WakeHoldMaxPerKey, cfg.WakeHoldMaxTotal = *wakeHoldMax, *wakeHoldMaxPerKey, *wakeHoldMaxTotal
	if *wakeLimitPerOwner < 0 {
		log.Fatalf("--wake-limit-per-owner must be >= 0, got %d", *wakeLimitPerOwner)
	}
	if *wakeLimitTotal < 0 {
		log.Fatalf("--wake-limit-total must be >= 0, got %d", *wakeLimitTotal)
	}
	cfg.WakeLimitPerOwner, cfg.WakeLimitTotal = *wakeLimitPerOwner, *wakeLimitTotal
	// Any invalid redirect setting stops startup rather than silently
	// disabling or weakening cross-site redirect.
	switch {
	case cfg.SiteID == "" && strings.TrimSpace(cfg.RedirectSecrets) != "":
		log.Fatal("redirect secrets are set but --site-id is empty — set HIVENET_ROUTER_SITE_ID or remove the secrets")
	case cfg.SiteID != "":
		if _, err := redirect.ParseSecrets(cfg.RedirectSecrets); err != nil {
			log.Fatalf("cross-site redirect (--site-id) needs valid signing secrets (HIVENET_ROUTER_REDIRECT_SECRETS or --redirect-secret-file): %v", err)
		}
		if _, err := redirect.ParseDomains(cfg.RedirectAllowedDomains); err != nil {
			log.Fatalf("cross-site redirect (--site-id) needs valid allowed domains (HIVENET_ROUTER_REDIRECT_ALLOWED_DOMAINS or --redirect-allowed-domains): %v", err)
		}
	}

	// Shared counters: any invalid setting stops startup rather than silently
	// running each router on its own limits.
	cfg.SyncStore = strings.TrimSpace(*syncStore)
	cfg.SyncValkeyAddrs = strings.TrimSpace(*syncValkeyAddrs)
	cfg.SyncSentinelMaster = strings.TrimSpace(*syncSentinelMaster)
	cfg.SyncValkeyTLS = *syncTLS
	cfg.SyncValkeyTLSCA = *syncTLSCA
	cfg.SyncInterval = *syncInterval
	cfg.SyncSite = strings.TrimSpace(*syncSite)
	cfg.AdvertiseGRPCAddr = strings.TrimSpace(*advertiseGRPC)
	if cfg.AdvertiseGRPCAddr != "" {
		if err := config.ValidAdvertiseAddr(cfg.AdvertiseGRPCAddr); err != nil {
			log.Fatalf("--advertise-grpc-addr: %v", err)
		}
		if cfg.SyncStore == "" || cfg.SyncStore == "none" {
			log.Warnf("--advertise-grpc-addr has no effect without --sync-store: the routers have nowhere to share it")
		}
	}
	cfg.SyncMinRouters = *syncMinRouters
	cfg.RouterID = strings.TrimSpace(*routerID)
	if *syncPasswordFile != "" {
		data, err := os.ReadFile(*syncPasswordFile)
		if err != nil {
			log.Fatalf("cannot read --sync-valkey-password-file %q: %v", *syncPasswordFile, err)
		}
		cfg.SyncValkeyPassword = strings.TrimSpace(string(data))
	}
	switch cfg.SyncStore {
	case "", "none":
		cfg.SyncStore = "none"
	case "valkey":
		if cfg.SyncValkeyAddrs == "" {
			log.Fatal("--sync-store=valkey needs --sync-valkey-addrs")
		}
		if cfg.SyncMinRouters < 1 {
			log.Fatalf("--sync-min-routers must be at least 1, got %d", cfg.SyncMinRouters)
		}
		if cfg.SyncMinRouters == 1 {
			log.Warn("--sync-min-routers is 1: a router that starts while Valkey is unreachable enforces the whole of every limit on its own. Set it to the number of routers of the site")
		}
		if cfg.SyncInterval < 100*time.Millisecond || cfg.SyncInterval > 10*time.Second {
			log.Fatalf("--sync-interval must be between 100ms and 10s, got %v", cfg.SyncInterval)
		}
		if cfg.QuotaBackend == "badger" {
			log.Fatal("--sync-store=valkey replaces HIVENET_ROUTER_QUOTA_BACKEND=badger: the shared store keeps the daily totals; use one or the other")
		}
		if cfg.RouterID == "" {
			h, err := os.Hostname()
			if err != nil || h == "" {
				log.Fatal("--sync-store=valkey needs --router-id (the hostname is not available)")
			}
			cfg.RouterID = h
		}
	default:
		log.Fatalf("--sync-store must be none or valkey, got %q", cfg.SyncStore)
	}

	// Log startup banner with resolved configuration for operator visibility.
	log.Info("Hivenet Router")
	log.Info("=================")
	log.Info("Network:")
	if cfg.HTTPTLSCertFile != "" {
		log.Infof("  HTTP API:            %s (HTTPS)", cfg.HTTPPort)
	} else {
		log.Infof("  HTTP API:            %s", cfg.HTTPPort)
	}
	switch {
	case cfg.AdminAddr == "":
		log.Infof("  Admin API:           %s (on the HTTP API port)", cfg.HTTPPort)
	case cfg.AdminTLSCertFile != "":
		log.Infof("  Admin API:           %s (HTTPS)", cfg.AdminAddr)
	default:
		log.Infof("  Admin API:           %s (plain HTTP)", cfg.AdminAddr)
	}
	log.Infof("  gRPC Auth:           %s", cfg.GRPCPort)
	log.Infof("  libp2p port:         %s", cfg.P2PPort)
	log.Infof("  libp2p listen addr:  %s", cfg.P2PListenAddr)
	if cfg.P2PAnnounceAddr != "" {
		log.Infof("  libp2p announce:     %s", cfg.P2PAnnounceAddr)
	}
	log.Infof("  libp2p max conns/IP: %d", cfg.P2PMaxConnsPerIP)
	log.Infof("  Metrics (Prometheus):%s", cfg.MetricsPort)
	if cfg.MetricsBearerToken != "" {
		log.Info("  Metrics auth:        bearer token required")
	}
	log.Info("Queue & Timeouts:")
	log.Infof("  Queue size:          %d", cfg.QueueSize)
	log.Infof("  Max concurrent fwd:  %d", cfg.MaxConcurrentForwards)
	log.Infof("  Max forwards:        %d (0 = no ceiling)", cfg.MaxForwards)
	log.Infof("  Request timeout:     %v", cfg.RequestTimeout)
	log.Info("Health & Heartbeat:")
	log.Infof("  Health check freq:   %v", cfg.HealthCheckInterval)
	log.Infof("  Unhealthy after:     %v", cfg.UnhealthyAfter)
	log.Infof("  Remove after:        %v", cfg.RemoveAfter)
	log.Infof("  Heartbeat interval:  %v", cfg.HeartbeatInterval)
	log.Info("Storage:")
	log.Infof("  Storage isolation:   %s", cfg.StorageIsolation)
	log.Infof("  Disk DB path:        %s", cfg.DiskDBPath)
	if cfg.DiskDBTTLDays == 0 {
		log.Info("  Disk DB TTL:         disabled")
	} else {
		log.Infof("  Disk DB TTL:         %d days", cfg.DiskDBTTLDays)
	}
	log.Infof("  GC flush period:     %v", cfg.FlushPeriod)
	log.Infof("  Universal flush:     %v", cfg.UniversalFlushInterval)
	log.Infof("  Reset disk DB:       %v", cfg.ResetDiskDB)
	log.Infof("  Key store:           %s", cfg.KeyStoreBackend)
	if cfg.KeyStoreBackend == "badger" {
		log.Infof("  Key store path:      %s", cfg.KeyStorePath)
		if cfg.KeyStoreMaxAge == 0 {
			log.Info("  Key store max age:   unlimited")
		} else {
			log.Infof("  Key store max age:   %v", cfg.KeyStoreMaxAge)
		}
		log.Infof("  Reset key store:     %v", cfg.ResetKeyStore)
	}
	if cfg.MultiTenant && cfg.CacheSalt {
		log.Info("  Multi-tenant:        on (allowlists required, per-tenant cache isolation, agent identity hidden)")
	} else if cfg.MultiTenant {
		log.Warn("  Multi-tenant:        on, but prefix-cache isolation is OFF (--cache-salt=false)")
	}
	if cfg.CacheSalt {
		log.Infof("  Prefix-cache salt:   per tenant, on agents whose engine supports it")
	}
	if cfg.RequireModelAllowlist {
		log.Infof("  Model allowlist:     required (keys without one can use no model)")
	}
	if cfg.ReadyWhenSynced {
		log.Infof("  Ready when synced:   /ready answers 503 until the API keys%s have arrived%s", map[bool]string{true: " and the sibling map"}[cfg.SiteID != ""],
			map[bool]string{true: " and the other routers' agents are connected"}[cfg.SyncStore == "valkey"])
	}
	log.Info("Security:")
	log.Info("  JWT secret:          configured")
	log.Info("Session:")
	log.Infof("  Session TTL:         %v", cfg.SessionTTL)
	log.Info("Routing Policy:")
	if cfg.PolicyFile != "" {
		log.Infof("  Policy file:         %s", cfg.PolicyFile)
	} else {
		log.Info("  Policy file:         (built-in default: least-loaded, no filter, no fallback)")
	}
	if cfg.PolicyModelDir != "" {
		log.Infof("  Policy model dir:    %s", cfg.PolicyModelDir)
	} else {
		log.Info("  Policy model dir:    (not configured)")
	}
	log.Infof("  Max tries per step:  %d", cfg.MaxTriesPerStep)
	if cfg.QueueDepth == 0 {
		log.Info("  Queue depth/model:   disabled")
	} else {
		log.Infof("  Queue depth/model:   %d", cfg.QueueDepth)
	}
	if cfg.AdmissionQueueDepth >= 0 {
		log.Infof("  Admission queue:     %d", cfg.AdmissionQueueDepth)
	}
	if cfg.SemanticDecisionLog != "" {
		log.Infof("  Semantic decisions:  %s", cfg.SemanticDecisionLog)
	}
	log.Info("Auth:")
	if cfg.AuthConfigFile != "" {
		log.Infof("  Auth config file:    %s", cfg.AuthConfigFile)
	} else {
		log.Info("  Auth config file:    (not configured — /v1/* defaults to mode: none)")
	}
	if cfg.SignedAgentTokens() {
		log.Infof("  Agent tokens:        signed, public keys %s (re-read every %v), audience %q; gRPC certificate %s", cfg.AgentTokenPublicKeysFile, cfg.AgentTokenReload, cfg.AgentTokenAudience, cfg.GRPCTLSCertFile)
	} else {
		log.Info("  Agent tokens:        JWT secret shared with the agents")
	}
	if cfg.AdminTokensFile != "" {
		log.Infof("  Admin tokens file:   %s (scoped tokens, re-read every %v)", cfg.AdminTokensFile, cfg.AdminTokensReload)
	} else {
		log.Info("  Admin API keys:      set via HIVENET_ROUTER_ADMIN_API_KEYS env var (each reaches every admin route)")
	}
	log.Info("Cross-site redirect:")
	if cfg.SiteID != "" {
		log.Infof("  Site ID:             %s (token TTL %v; sibling map via POST /admin/sibling-map)", cfg.SiteID, cfg.RedirectTokenTTL)
		log.Infof("  Allowed domains:     %s", cfg.RedirectAllowedDomains)
		log.Infof("  Overload spill:      %v", cfg.RedirectOverloadSpill)
		log.Infof("  Hold at zero:        budget %v, at most %d per model / %d per key and model / %d in total, keepalive %v",
			cfg.WakeHoldBudget, cfg.WakeHoldMax, cfg.WakeHoldMaxPerKey, cfg.WakeHoldMaxTotal, cfg.WakeKeepAlive)
		log.Infof("  Wake limits:         %d per owner / %d in total, per sliding hour (0 = none)",
			cfg.WakeLimitPerOwner, cfg.WakeLimitTotal)
	} else {
		log.Info("  Site ID:             (not configured — redirect disabled)")
	}
	log.Info("=================")

	// Initialize OpenTelemetry tracing.
	// Reads OTEL_EXPORTER_OTLP_ENDPOINT env var; noop when unset.
	shutdownTracer, err := tracing.Init(context.Background(), "hivenet-router", "1.0.0")
	if err != nil {
		log.Fatalf("Failed to initialize tracing: %v", err)
	}
	defer func() {
		if err := shutdownTracer(context.Background()); err != nil {
			log.Errorf("Error shutting down tracer: %v", err)
		}
	}()
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		log.Infof("Tracing enabled — exporting to %s", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	} else {
		log.Info("Tracing disabled — set OTEL_EXPORTER_OTLP_ENDPOINT to enable")
	}

	// Initialize the router with all subsystems: registry, selector, processor, session manager, storage.
	// This does NOT start listening yet — that happens in r.Start().
	r, err := router.New(cfg)
	if err != nil {
		fatalExit(err, "Failed to create router")
	}

	// Set up graceful shutdown handler.
	// On SIGINT (Ctrl+C) or SIGTERM (kill), close the router cleanly:
	// this shuts down the libp2p host (disconnecting all agents) and releases storage resources.
	sigChan := make(chan os.Signal, 1)
	// A listener that stops while the router runs (see api.Server.ServeAdmin)
	// ends the process through the same shutdown as a signal, with a
	// non-zero status, so that its supervisor restarts it.
	var listenerFailed atomic.Bool
	r.SetOnFatal(func(error) {
		listenerFailed.Store(true)
		select {
		case sigChan <- syscall.SIGTERM:
		default:
		}
	})
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Info("Received shutdown signal...")
		// A second signal stops the drain: the requests still in progress
		// are closed and the router goes on with its close.
		drainCtx, forceStop := context.WithCancel(context.Background())
		var drained atomic.Bool
		go func() {
			<-sigChan
			if drained.Load() {
				log.Warn("Received a second shutdown signal: the drain is over, the router is already closing")
				return
			}
			log.Warn("Received a second shutdown signal: stopping the drain")
			forceStop()
		}()
		// Report not-ready immediately so a load balancer stops routing here
		// (Drain does it first), and go on serving for --drain-delay: the
		// load balancer learns it a moment later, and the requests it sends
		// meanwhile must not find the listener closed. Give the container a
		// terminationGracePeriodSeconds of --drain-delay + --drain-grace +
		// 60s for the close stages below.
		// Stop accepting requests next and wait for in-flight ones to finish,
		// up to --drain-grace: streams and held requests run to their end
		// (Router.Drain). After it, the remaining connections are
		// force-closed and their handlers still run the deferred audit
		// write, which must land before SyncAuditLog closes the writer.
		r.Drain(drainCtx, cfg.DrainDelay, cfg.DrainGrace)
		drained.Store(true)
		exitCode := 0
		if listenerFailed.Load() {
			exitCode = 1
		}
		if err := closeRouter(r); errors.Is(err, router.ErrCloseTimeout) {
			// A close stage was abandoned: say so in the exit status too, so
			// an abandoned close is visible without reading the log.
			exitCode = 1
		}
		api.SyncAuditLog()
		logger.Close()
		os.Exit(exitCode)
	}()

	// Start the router. This is a blocking call that:
	// 1. Creates the libp2p host and sets the stream handler
	// 2. Starts the gRPC auth server in a goroutine
	// 3. Starts the health monitor in a goroutine
	// 4. Starts the request processor in a goroutine
	// 5. Starts the HTTP API server in a goroutine
	// 6. Blocks forever with select{}
	if err := r.Start(); err != nil {
		// Start fails only while the libp2p host is being set up, before
		// anything is served; closing still releases the stores cleanly
		// (a drain of nothing). closeRouter runs the close once, so a SIGTERM
		// that lands in the same window does not close the router twice.
		closeRouter(r) //nolint:errcheck // exiting with the start error anyway
		fatalExit(err, "Router error")
	}
}

// storageCloseBudget bounds each of the three disk-bound stages of the router
// close (counter flush, side-store close, storage close; see
// Router.CloseWithTimeout): a faulted volume must never hold the process past
// the container's termination grace, or the container sits "Terminating" until
// the thaw and is then SIGKILLed with 137.
//
// The full worst case has to fit inside terminationGracePeriodSeconds,
// counted from SIGTERM: --drain-delay plus --drain-grace plus about 45s with
// a forced close, so delay + grace + 60s, as the docs ask for, leaves a
// margin:
//
//	still serving, not ready (--drain-delay, default 3s)      delay
//	drain (--drain-grace, default 5s)                         grace
//	forced close: wait for the closed handlers' audit writes   2s
//	libp2p host close (network, unbounded, normally fast)     ~ 1s
//	shared-store credit release (own timeout)                  2s
//	billing close (Gate.CloseBudget: grace 3s + POST 5s + 2s) 10s
//	counter flush + side stores + storage close (3 × 5s)      15s
//	audit queue drained and synced, application log flushed  ~ 15s
//	                                                        -------
//	                                           delay + grace + ~45s
//
// On a healthy store every step finishes in milliseconds; the budgets only
// matter when the volume is faulted.
const storageCloseBudget = 5 * time.Second

var (
	closeOnce sync.Once
	closeErr  error
)

// closeRouter closes r once, within storageCloseBudget per disk-bound stage,
// logging the outcome. Later calls (the signal path and a failed Start racing)
// wait for and return the first result.
func closeRouter(r *router.Router) error {
	closeOnce.Do(func() {
		closeErr = r.CloseWithTimeout(storageCloseBudget)
		if closeErr == nil {
			return
		}
		if errors.Is(closeErr, router.ErrCloseTimeout) {
			log.Warnf("a close stage exceeded its budget (storage faulted?) — exiting anyway: %v", closeErr)
		} else {
			log.Errorf("Error shutting down router: %v", closeErr)
		}
	})
	return closeErr
}

// fatalExit logs a fatal startup error and exits with status 1. The line goes
// through the bounded async writer installed by logger.Setup, so the writers
// must be flushed before the process dies — otherwise the fatal line (the
// only clue why the container exited 1) never reaches the container log.
func fatalExit(err error, what string) {
	log.Errorf("%s: %v", what, err)
	api.SyncAuditLog() // no-op when the audit log was never opened
	logger.Close()
	os.Exit(1)
}
