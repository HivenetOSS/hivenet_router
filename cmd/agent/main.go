// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package main is the entry point for the Hivenet Agent daemon.
//
// The agent runs as a long-lived daemon process that:
//  1. Polls the local inference server until it becomes healthy and a model is detected
//  2. Authenticates with the router via gRPC and connects over libp2p
//  3. Forwards inference requests from the router to the local backend
//  4. Automatically reconnects on any failure (backend down, router disconnect, etc.)
//
// The agent supports multiple backends via the --engine flag:
//   - vllm (default): vLLM inference server
//   - ollama: Ollama inference server
//   - sglang: SGLang inference server
//   - llamacpp: llama.cpp inference server (launch with --metrics)
//   - infinity: Infinity server (embedding + reranking models)
//   - custom: any OpenAI-compatible server (requires --model and --health-url)
//
// Usage:
//
//	./hivenet-agent [flags]
//	./hivenet-agent --engine vllm --backend-url http://localhost:8888
//	./hivenet-agent --engine ollama --backend-url http://localhost:8888
//	./hivenet-agent --engine ollama --model gpt-oss:20b --backend-url http://localhost:8888
//	./hivenet-agent --engine custom --model mistral-7b --health-url http://localhost:1234/health --backend-url http://localhost:1234
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p/core/peer"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/logger"
	"hivenet_router/internal/tracing"
	"hivenet_router/internal/transport/p2p"
)

var log = logging.Logger("agent")

func main() {
	cfg := config.DefaultAgentConfig()

	// Engine selection
	engineName := flag.String("engine", cfg.Engine, "Inference engine: vllm, ollama, sglang, or custom")

	// Backend URL
	backendURL := flag.String("backend-url", cfg.BackendURL, "Backend inference server URL")

	// Model override — if set, skips auto-detection
	modelOverride := flag.String("model", "", "Model name (overrides auto-detection; required for --engine custom)")

	// Health URL — custom endpoint for health checking (required for --engine custom)
	healthURL := flag.String("health-url", "", "Health check URL (required for --engine custom)")

	// Standard agent flags
	capacity := flag.Int("capacity", cfg.Capacity, "Deprecated: routers ignore it and admit by the engine's KV capacity and live load. Still sent so older routers accept the agent")
	version := flag.String("version", cfg.Version, "Agent version")
	region := flag.String("region", cfg.Region, "Deployment region")
	reservedFor := flag.String("reserved-for", os.Getenv("HIVENET_AGENT_RESERVED_FOR"), "Dedicated replica: serve only API keys whose reservation is this name (letters, digits, . _ -; up to 64). Empty (default): a shared replica, which keys with a reservation never use (env: HIVENET_AGENT_RESERVED_FOR)")
	country := flag.String("country", os.Getenv("HIVENET_AGENT_COUNTRY"), "ISO 3166-1 alpha-2 country this agent runs in (e.g. FR). Requests with a scope (X-Hivenet-Scope, or the API key's scope_max / home_country) are served only by agents whose country is inside it; an agent without a country serves only scope \"all\" (env: HIVENET_AGENT_COUNTRY)")
	organization := flag.String("organization", cfg.Organization, "Cloud/compute provider hosting this agent (e.g. AWS, OVH, Hivenet Compute)")
	machine := flag.String("machine", cfg.Machine, "Machine name within the organization")
	routerGRPC := flag.String("router-grpc", cfg.RouterGRPCAddr, "Router gRPC address (one router); see --routers")
	routers := flag.String("routers", os.Getenv("HIVENET_AGENT_ROUTERS"), "Comma-separated gRPC addresses of every router of the site, each reaching one specific router (never a load balancer; in Kubernetes, headless-Service pod DNS); the agent keeps a session with each, and also with every router these list as part of the site (routers with --advertise-grpc-addr). Overrides --router-grpc (env: HIVENET_AGENT_ROUTERS)")
	routerP2P := flag.String("router-p2p", cfg.RouterP2PAddr, "Unused: each router sends its libp2p address in the auth response")
	tagsStr := flag.String("tags", strings.Join(cfg.Tags, ","), "Comma-separated tags")
	httpTimeout := flag.Duration("http-timeout", cfg.HTTPTimeout, "HTTP timeout for backend requests. For an inference request that carries the router's deadline it is the longest the response body may stay silent once its headers arrive (the router's deadline bounds the rest); other requests, and routers that send no deadline, use it as a total timeout")
	streamWriteTimeout := flag.Duration("stream-write-timeout", cfg.StreamWriteIdleTimeout, "Rolling per-chunk deadline for writing a streaming response back to the router; bounds how long a stalled write may block before the stream is released (0 disables)")
	routerConnectTimeout := flag.Duration("router-connect-timeout", envDuration("HIVENET_AGENT_ROUTER_CONNECT_TIMEOUT", cfg.RouterConnectTimeout), "Limit for one connection attempt to a router, TLS handshake included; raise it when the routers are reached over a slow link (env: HIVENET_AGENT_ROUTER_CONNECT_TIMEOUT)")
	identityPath := flag.String("identity-path", cfg.IdentityPath, "Path to the persistent libp2p private key file (stable peer ID across restarts)")
	p2pListenPort := flag.Int("p2p-listen-port", cfg.P2PListenPort, "Local libp2p port, bound to 127.0.0.1 only (0 = random). The agent needs no inbound port: it dials the router.")
	hardwareSampleInterval := flag.Duration("hardware-sample-interval", cfg.HardwareSampleInterval, "How often the background hardware sampler collects GPU/CPU/memory metrics")
	engineSampleInterval := flag.Duration("engine-sample-interval", cfg.EngineSampleInterval, "How often the engine metrics poller scrapes the backend /metrics endpoint (vLLM, SGLang, llama.cpp)")
	kvEventsEndpoint := flag.String("kv-events-endpoint", os.Getenv("HIVENET_AGENT_KV_EVENTS_ENDPOINT"), "Local ZMQ address for the engine's KV-cache events (vLLM/SGLang --kv-events-config with the same endpoint), e.g. tcp://127.0.0.1:5557: the agent listens and the engine connects (or the agent connects to an engine bound to tcp://*). Empty disables. Local addresses only: the events carry prompt token IDs (env: HIVENET_AGENT_KV_EVENTS_ENDPOINT)")
	kvEventsAllowRemote := flag.Bool("kv-events-allow-remote", os.Getenv("HIVENET_AGENT_KV_EVENTS_ALLOW_REMOTE") == "true", "Accept a --kv-events-endpoint that is not a loopback address or a Unix socket (ipc://) (e.g. a pod IP in a multi-container pod). Without it such an endpoint is refused: the events carry prompt token IDs and the ZMQ socket has no authentication (env: HIVENET_AGENT_KV_EVENTS_ALLOW_REMOTE)")
	routingSignalInterval := flag.Duration("routing-signal-interval", cfg.RoutingSignalInterval, "How often the agent pushes fresh engine+hardware metrics to the router's /routing-signals endpoint (default 500ms)")
	jwtSecretFile := flag.String("jwt-secret-file", "", "Path to file containing the HMAC-SHA256 secret (env: HIVENET_ROUTER_JWT_SECRET); not with a signed agent token")
	agentTokenFile := flag.String("agent-token-file", cfg.AgentTokenFile, "File holding a signed agent token, issued for this replica with its model, reservation and country; read at every authentication, so a renewed token is used without a restart. Replaces the JWT secret, which must then be unset (env: HIVENET_AGENT_TOKEN_FILE; or the token itself in HIVENET_AGENT_TOKEN)")
	routerCAFile := flag.String("router-ca-file", cfg.RouterCAFile, "CA certificates (PEM) the routers' gRPC certificates must chain to; only these are trusted. Required with a signed agent token (env: HIVENET_AGENT_ROUTER_CA_FILE)")
	routerTLSServerName := flag.String("router-tls-server-name", cfg.RouterTLSServerName, "Name the routers' gRPC certificates must carry, instead of each router address's host (for addresses that are IPs) (env: HIVENET_AGENT_ROUTER_TLS_SERVER_NAME)")
	prefixHashKeyFile := flag.String("prefix-hash-key-file", "", "File holding the key of the prompt prefix hashes, the same as the routers'; not a credential. Unset: derived from the JWT secret; with a signed agent token, no prefix is reported (env: HIVENET_AGENT_PREFIX_HASH_KEY)")
	backendAPIKeyFile := flag.String("backend-api-key-file", "", "Path to file containing an API key sent as 'Authorization: Bearer' on every backend request, replacing the client's credentials (env: HIVENET_ROUTER_BACKEND_API_KEY)")
	gpuDevicesFile := flag.String("gpu-devices-file", "", "Path to a file containing the GPU UUIDs assigned to the engine (NVIDIA_VISIBLE_DEVICES format). When set, hardware metrics are restricted to those GPUs only.")
	gpuModel := flag.String("gpu-model", os.Getenv("HIVENET_ROUTER_GPU_MODEL"), "Hardware identifier used as routing metadata (e.g. RTX4090, RTX5090). Unset: the GPU model NVML reports when all the agent's GPUs are one model. Env: HIVENET_ROUTER_GPU_MODEL")
	deploymentID := flag.String("deployment-id", os.Getenv("HIVENET_ROUTER_DEPLOYMENT_ID"), "Identifier of the logical deployment this agent serves. Env: HIVENET_ROUTER_DEPLOYMENT_ID")
	replicaID := flag.String("replica-id", os.Getenv("HIVENET_ROUTER_REPLICA_ID"), "Identifier of this replica; with --deployment-id it forms a stable join key for external schedulers. Env: HIVENET_ROUTER_REPLICA_ID")
	capability := flag.String("capability", cfg.Capability, "Inference capability: llm (default), embedding, reranker")
	hideLLM := flag.Bool("hide-llm", cfg.HideLLM, "Exclude this agent from the /v1/models listing (agent still accepts requests)")
	llmPrettyName := flag.String("llm-pretty-name", cfg.LLMPrettyName, "Human-readable display name for the model (e.g. \"xLAM 8B\")")
	llmInfo := flag.String("llm-info", cfg.LLMInfo, "Short description of the model's capabilities (e.g. \"A small model useful for FC\")")
	flag.Parse()

	// Apply parsed values
	cfg.Engine = *engineName
	cfg.BackendURL = *backendURL
	cfg.Model = *modelOverride
	cfg.HealthURL = *healthURL
	cfg.Capacity = *capacity
	cfg.Version = *version
	cfg.Region = *region
	cfg.Country = strings.ToUpper(strings.TrimSpace(*country))
	if cfg.Country != "" && !domain.ValidCountry(cfg.Country) {
		log.Fatalf("--country %q: want an ISO 3166-1 alpha-2 code such as FR", *country)
	}
	cfg.ReservedFor = strings.TrimSpace(*reservedFor)
	if cfg.ReservedFor != "" && !domain.ValidReservation(cfg.ReservedFor) {
		log.Fatalf("--reserved-for %q: use 1-64 letters, digits, '.', '_' or '-'", *reservedFor)
	}
	cfg.Organization = *organization
	cfg.Machine = *machine
	cfg.RouterGRPCAddr = *routerGRPC
	if *routers != "" {
		cfg.Routers = strings.Split(*routers, ",")
	}
	if len(cfg.RouterList()) == 0 {
		log.Fatal("no router: set --routers or --router-grpc")
	}
	cfg.RouterP2PAddr = *routerP2P
	cfg.HTTPTimeout = *httpTimeout
	cfg.StreamWriteIdleTimeout = *streamWriteTimeout
	cfg.RouterConnectTimeout = *routerConnectTimeout
	cfg.IdentityPath = *identityPath
	cfg.P2PListenPort = *p2pListenPort
	cfg.HardwareSampleInterval = *hardwareSampleInterval
	cfg.EngineSampleInterval = *engineSampleInterval
	cfg.RoutingSignalInterval = *routingSignalInterval
	cfg.KVEventsEndpoint = *kvEventsEndpoint
	cfg.KVEventsAllowRemote = *kvEventsAllowRemote
	cfg.GPUDevicesFile = *gpuDevicesFile
	cfg.GPUModel = *gpuModel
	cfg.DeploymentID = *deploymentID
	cfg.ReplicaID = *replicaID
	cfg.Capability = *capability
	cfg.HideLLM = *hideLLM
	cfg.LLMPrettyName = *llmPrettyName
	cfg.LLMInfo = *llmInfo

	// Load or generate the persistent libp2p identity so every subsequent log line
	// can be tagged with the agent's peer_id via go-log labels. The agent also
	// calls LoadOrCreateIdentity later in Run(); the second read is idempotent
	// (same key file), so there's no duplicated state — just a tiny extra file
	// read at startup.
	//
	// Logging is not yet configured at this point, so errors go to stderr directly.
	identityKey, err := p2p.LoadOrCreateIdentity(cfg.IdentityPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load/create agent identity at %s: %v\n", cfg.IdentityPath, err)
		os.Exit(1)
	}
	peerID, err := peer.IDFromPrivateKey(identityKey)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to derive peer ID from identity: %v\n", err)
		os.Exit(1)
	}

	logger.Setup(map[string]string{"peer_id": peerID.String()})

	log.Infof("Hivenet Agent (daemon) peer_id=%s", peerID)

	if *jwtSecretFile != "" {
		data, err := os.ReadFile(*jwtSecretFile)
		if err != nil {
			log.Fatalf("cannot read --jwt-secret-file %q: %v", *jwtSecretFile, err)
		}
		cfg.JWTSecret = strings.TrimSpace(string(data))
	}
	cfg.AgentTokenFile = strings.TrimSpace(*agentTokenFile)
	cfg.RouterCAFile = strings.TrimSpace(*routerCAFile)
	cfg.RouterTLSServerName = strings.TrimSpace(*routerTLSServerName)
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
	authWarnings, err := agent.CheckAgentAuth(cfg)
	if err != nil {
		log.Fatal(err)
	}
	for _, w := range authWarnings {
		log.Warn(w)
	}
	if cfg.SignedAgentTokens() {
		log.Infof("Signed agent token: replica %s, reserved for %q, country %q; router certificates checked against %s", cfg.ReplicaID, cfg.ReservedFor, cfg.Country, cfg.RouterCAFile)
	}
	if *backendAPIKeyFile != "" {
		data, err := os.ReadFile(*backendAPIKeyFile)
		if err != nil {
			log.Fatalf("cannot read --backend-api-key-file %q: %v", *backendAPIKeyFile, err)
		}
		cfg.BackendAPIKey = strings.TrimSpace(string(data))
	}
	if cfg.BackendAPIKey != "" {
		// The key is only sent to these hosts, so a URL without one would
		// silently leave every backend request unauthenticated.
		for _, f := range []struct{ flag, value string }{{"--backend-url", cfg.BackendURL}, {"--health-url", cfg.HealthURL}} {
			if u, err := url.Parse(f.value); f.value != "" && (err != nil || u.Scheme == "" || u.Host == "") {
				log.Fatalf("%s %q must be an absolute URL (scheme://host[:port]) when a backend API key is set", f.flag, f.value)
			}
		}
		log.Info("Backend API key configured — every backend request (health, discovery, inference) carries it, replacing client credentials; it is sent only to the --backend-url and --health-url hosts")
	}

	if *tagsStr != "" {
		cfg.Tags = strings.Split(*tagsStr, ",")
	}

	// Select and validate engine
	var engine agent.Engine
	switch cfg.Engine {
	case "vllm":
		engine = &agent.VLLMEngine{}
	case "ollama":
		engine = &agent.OllamaEngine{}
	case "sglang":
		engine = &agent.SGLangEngine{}
	case "llamacpp":
		engine = &agent.LlamaCPPEngine{}
	case "infinity":
		engine = &agent.InfinityEngine{}
	case "custom":
		if cfg.Model == "" {
			log.Error("Error: --model is required for --engine custom")
			os.Exit(1)
		}
		if cfg.HealthURL == "" {
			log.Error("Error: --health-url is required for --engine custom")
			os.Exit(1)
		}
		engine = &agent.CustomEngine{HealthURL: cfg.HealthURL}
	default:
		log.Errorf("Error: unknown engine %q (supported: vllm, ollama, sglang, llamacpp, infinity, custom)", cfg.Engine)
		os.Exit(1)
	}

	// Validate capability value.
	switch cfg.Capability {
	case "llm", "embedding", "reranker":
		// valid
	default:
		log.Errorf("Error: unknown capability %q (supported: llm, embedding, reranker)", cfg.Capability)
		os.Exit(1)
	}

	// Validate capability/engine combination.
	// Ollama has no native /v1/rerank endpoint (PR pending, not merged).
	// All other engines (vllm, sglang, llamacpp, infinity, custom) support reranking.
	if cfg.Capability == "reranker" && cfg.Engine == "ollama" {
		log.Error("Error: --capability reranker is not supported with --engine ollama (no /v1/rerank endpoint)")
		os.Exit(1)
	}

	// Initialize OpenTelemetry tracing.
	// Reads OTEL_EXPORTER_OTLP_ENDPOINT env var; noop when unset.
	shutdownTracer, err := tracing.Init(context.Background(), "hivenet-agent", cfg.Version)
	if err != nil {
		log.Fatalf("Failed to initialize tracing: %v", err)
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		log.Infof("Tracing enabled — exporting to %s", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	} else {
		log.Info("Tracing disabled — set OTEL_EXPORTER_OTLP_ENDPOINT to enable")
	}

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	a := agent.NewAgent(cfg, engine)

	go func() {
		<-sigCh
		log.Info("Shutdown signal received, stopping agent...")
		a.Stop()
		if err := shutdownTracer(context.Background()); err != nil {
			log.Errorf("Error shutting down tracer: %v", err)
		}
	}()

	if err := a.Run(); err != nil {
		log.Errorf("Agent error: %v", err)
		os.Exit(1)
	}
}

// envDuration is the duration in the environment variable name, or def when
// the variable is unset or is not a positive duration (such as "5s").
func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil && d > 0 {
		return d
	}
	return def
}
