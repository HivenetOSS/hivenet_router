// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent implements the inference agent daemon that bridges a local
// inference server (vLLM, Ollama, etc.) with a remote Hivenet Router.
//
// This daemon is intentionally resilient and long-lived:
//
//   - It does NOT assume the backend is running at startup
//   - It does NOT assume the router is reachable
//   - It does NOT crash on transient failures
//
// Instead, it runs a retry loop that:
//  1. Waits for the backend to become healthy
//  2. Auto-discovers the model
//  3. Authenticates with the router (gRPC)
//  4. Starts a libp2p HTTP server for handling inference requests
//  5. Registers itself with the router via libp2p HTTP (NamespacedClient)
//  6. Sends periodic heartbeats to the router
//  7. On any failure, backs off and restarts
//
// The backend-specific logic (health check, model discovery, request forwarding)
// is abstracted behind the Engine interface, allowing different backends to be
// supported via the --engine flag.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/hardware"
	rpcClient "hivenet_router/internal/transport/grpc"
	"hivenet_router/internal/transport/p2p"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	p2phttp "github.com/libp2p/go-libp2p/p2p/http"
	"github.com/multiformats/go-multiaddr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	pb "hivenet_router/proto"
)

var log = logging.Logger("agent")

const (
	// inferenceProtocolID is the protocol the agent exposes for inference requests.
	// Must match the ID the router uses in processor.go's NamespacedClient call.
	inferenceProtocolID = "/hivenet_router/inference/1.0.0"

	// routerProtocolID is the protocol the router exposes for management endpoints
	// (/register, /heartbeat). Must match the ID in router.go's SetHTTPHandler call.
	routerProtocolID = "/hivenet_router/router/1.0.0"

	backendPollInterval = 5 * time.Second
	retryBaseInterval   = 5 * time.Second
)

// Agent is the main agent type.
type Agent struct {
	cfg        *config.AgentConfig
	engine     Engine
	httpClient *http.Client
	// deadlineClient serves inference requests that carry the router's deadline. It
	// has no timeout of its own (a total timeout would cap every long response at
	// HTTPTimeout): the router's deadline, applied to the request context by track,
	// bounds the call. nil, or a request without that deadline, uses httpClient.
	deadlineClient *http.Client

	// engineVersion is the backend's version as the engine reported it
	// (VersionReporter), a string; unset when unknown. Read at startup,
	// sent at every registration.
	engineVersion atomic.Value
	identity      crypto.PrivKey // persistent libp2p identity — same peer ID across reconnects
	peerID        peer.ID        // derived from identity once at startup; stamped on agent-side spans so Tempo spanmetrics carry peer_id

	// gater restricts the libp2p node to the routers this agent authenticated
	// against. Set to the router's peer ID from the auth response before dialing.
	gater *p2p.RouterGater

	// Hardware metric collection — sampled in background, read on every heartbeat.
	collector  hardware.Collector
	snapshotMu sync.RWMutex
	snapshot   *domain.HardwareSnapshot
	samplerWg  sync.WaitGroup // ensures sampler exits before collector.Close() (NVML Shutdown)

	// Engine backend metrics — scraped by the fast poller goroutine at EngineSampleInterval.
	// Stored in an atomic pointer so sendHeartbeat reads with zero lock contention.
	// Nil until the first successful scrape or when the engine does not implement MetricsProvider.
	engineMetrics atomic.Pointer[domain.BackendMetrics]
	// engineWindow turns the engine's cumulative counters into figures over
	// the last EngineWindow (see engine_window.go).
	engineWindow *engineWindow
	// prefillCheck logs once whether the engine's prefill speed can be measured.
	prefillCheck sync.Once

	// backendHealthy is the result of the most recent periodic backend health check.
	// Initialised to true at the start of each session (backend was healthy at registration).
	// Updated every HardwareSampleInterval by runBackendHealthChecker.
	backendHealthy atomic.Bool

	// inFlight counts the requests this agent is serving right now, from all
	// routers together. It is reported in every routing signal so each router
	// sees the backend's real load, not only the requests it sent itself.
	inFlight atomic.Int64
	// pendingPrefill sums HeaderPrefillTokens over the requests not yet
	// answering: the engine's prefill backlog, reported to every router.
	pendingPrefill atomic.Int64

	// prefix is the prefix-aware routing state; nil when the engine cannot
	// return prompt tokens (nothing is reported then).
	prefix *prefixState
	// kv mirrors the engine's KV cache from its events; nil without
	// --kv-events-endpoint.
	kv *kvMirror
	// kvWarnMu guards kvWarnedAt, the last unusable-endpoint warning.
	kvWarnMu   sync.Mutex
	kvWarnedAt time.Time

	// node is the shared libp2p host (set once in Run); inFlightBy tracks the
	// requests in flight per router peer, and sessions counts the sessions
	// open with each router peer (one router may be listed under several
	// addresses). Together they tell each router which routers this agent is
	// connected to right now (see routerReport).
	node       host.Host
	inFlightBy sync.Map // peer.ID → *routerRequests
	sessionsMu sync.Mutex
	sessions   map[peer.ID]int

	routers routerSet // the router sessions, seeds and discovered (discovery.go)

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewAgent initializes a new agent instance with the given engine but does not start it.
// The hardware collector is auto-detected: NVML when available, NullCollector otherwise.
func NewAgent(cfg *config.AgentConfig, engine Engine) *Agent {
	return &Agent{
		cfg:          cfg,
		engine:       engine,
		engineWindow: newEngineWindow(),
		collector:    hardware.NewCollector(cfg.GPUDevicesFile),
		gater:        p2p.NewRouterGater(),
		// All backend traffic goes through this client, so the backend API key
		// (if configured) applies to health checks and model discovery as well
		// as inference. The key only goes to the backend and health URL hosts.
		httpClient: &http.Client{
			Timeout:   cfg.HTTPTimeout,
			Transport: BackendTransport(nil, cfg.BackendAPIKey, cfg.BackendURL, cfg.HealthURL),
		},
		deadlineClient: newDeadlineClient(cfg),
		stopCh:         make(chan struct{}),
	}
}

// newDeadlineClient is the backend client for requests that carry the router's
// deadline: no total timeout, the request context bounds the call. Once the
// response headers arrive, a body that stays silent for cfg.HTTPTimeout is cut, so
// a backend that sends headers and then hangs cannot hold the request's slot until
// the deadline. The wait for the headers is bounded by the deadline alone: a
// non-streaming response sends nothing until it is complete.
func newDeadlineClient(cfg *config.AgentConfig) *http.Client {
	base := http.DefaultTransport.(*http.Transport).Clone()
	rt := BackendTransport(base, cfg.BackendAPIKey, cfg.BackendURL, cfg.HealthURL)
	if cfg.HTTPTimeout > 0 {
		rt = &idleBodyTransport{base: rt, idle: cfg.HTTPTimeout}
	}
	return &http.Client{Transport: rt}
}

// idleBodyTransport cancels a request whose response body goes idle.
type idleBodyTransport struct {
	base http.RoundTripper
	idle time.Duration
}

func (t *idleBodyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	b := &idleBody{rc: resp.Body, cancel: cancel}
	b.timer = time.AfterFunc(t.idle, cancel)
	b.idle = t.idle
	resp.Body = b
	return resp, nil
}

type idleBody struct {
	rc     io.ReadCloser
	timer  *time.Timer
	idle   time.Duration
	cancel context.CancelFunc
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.timer.Reset(b.idle)
	}
	return n, err
}

func (b *idleBody) Close() error {
	b.timer.Stop()
	err := b.rc.Close()
	b.cancel()
	return err
}

type routerDeadlineKey struct{}

// hasRouterDeadline reports whether track bounded ctx with the router's deadline.
func hasRouterDeadline(ctx context.Context) bool {
	v, _ := ctx.Value(routerDeadlineKey{}).(bool)
	return v
}

// clientFor is the backend client for an inference call made under ctx. A request
// the router bounded with its deadline may run as long as that allows; one without
// it (an older router) keeps the HTTPTimeout cap, as nothing else would stop it.
func (a *Agent) clientFor(ctx context.Context) *http.Client {
	if a.deadlineClient != nil && hasRouterDeadline(ctx) {
		return a.deadlineClient
	}
	return a.httpClient
}

// Stop signals the daemon to shut down gracefully.
func (a *Agent) Stop() {
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
}

// stopped is a non-blocking helper to check if the agent is stopping.
func (a *Agent) stopped() bool {
	select {
	case <-a.stopCh:
		return true
	default:
		return false
	}
}

// Run starts the agent daemon and implements the infinite retry loop.
func (a *Agent) Run() error {
	log.Info("Starting Hivenet Agent (daemon mode)")
	log.Infof("Engine: %s", a.engine.Name())
	log.Infof("Backend URL: %s", a.cfg.BackendURL)
	log.Infof("Routers: %s", strings.Join(a.cfg.RouterList(), ", "))

	// Load or create a persistent libp2p identity so the peer ID is stable
	// across reconnects and process restarts.
	key, err := p2p.LoadOrCreateIdentity(a.cfg.IdentityPath)
	if err != nil {
		log.Errorf("Failed to load/create agent identity at %s: %v", a.cfg.IdentityPath, err)
		return err
	}
	a.identity = key
	peerID, err := peer.IDFromPrivateKey(key)
	if err != nil {
		log.Errorf("Failed to derive peer ID from identity: %v", err)
		return err
	}
	a.peerID = peerID
	log.Infof("Agent identity path: %s (peer_id=%s)", a.cfg.IdentityPath, peerID)

	// Start hardware sampler AFTER identity load so a failed identity load does not
	// race between a running sampler goroutine and collector.Close() (NVML Shutdown).
	// samplerWg ensures the sampler has fully exited before NVML is shut down.
	a.samplerWg.Add(1)
	go a.runHardwareSampler()

	// Start engine metrics poller if the engine implements MetricsProvider.
	// The poller scrapes the engine's /metrics endpoint at EngineSampleInterval (default 500ms)
	// and stores the result in engineMetrics for the next heartbeat to pick up.
	if provider, ok := a.engine.(MetricsProvider); ok {
		log.Infof("Engine %s supports metrics scraping — starting fast poller (interval %s)",
			a.engine.Name(), a.cfg.EngineSampleInterval)
		a.samplerWg.Add(1)
		go a.runEnginePoller(provider)
	}

	defer func() {
		a.samplerWg.Wait()
		a.collector.Close()
	}()

	// The backend, the libp2p node and the backend health check are shared by
	// every router session: one model, one identity, one view of the engine.
	model, err := a.waitForBackend()
	if err != nil {
		return nil // only returns on stop
	}
	a.cfg.Model = model
	log.Infof("Model ready: %s", a.cfg.Model)
	a.warnTokenModel()
	a.detectGPUModel()
	a.initPrefix()

	var node host.Host
	var httpHost *p2phttp.Host
	for {
		node, httpHost, err = a.startP2PServer()
		if err == nil {
			break
		}
		log.Warnf("Failed to start P2P server: %v, retrying in %v...", err, retryBaseInterval)
		if a.sleepOrStop(retryBaseInterval) {
			return nil
		}
	}
	defer node.Close()
	a.node = node
	// A router whose connection is gone cannot receive a response: stop its
	// requests so the engine frees their KV cache. libp2p HTTP half-closes
	// each request stream, so the request context alone never sees it go.
	node.Network().Notify(&network.NotifyBundle{
		DisconnectedF: func(n network.Network, c network.Conn) {
			p := c.RemotePeer()
			go func() {
				if n.Connectedness(p) != network.Connected {
					a.cancelFrom(p)
				}
			}()
		},
	})

	a.backendHealthy.Store(true) // confirmed by waitForBackend
	go a.runBackendHealthChecker(nil)

	// One independent session per router: a router that is down or restarts
	// never interrupts the others. The routers of the site that advertise
	// themselves are added as they are learned (see discovery.go).
	routers := a.cfg.RouterList()
	log.Infof("Connecting to %d router(s): %s", len(routers), strings.Join(routers, ", "))
	a.startRouters(routers, node, httpHost)
	a.waitRouters()
	log.Info("Agent stopped")
	return nil
}

// routerSession is this agent's link to one router: its own authentication,
// registration, heartbeat, routing signals and re-authentication.
type routerSession struct {
	stop   chan struct{} // closed when the agent drops this router (see pruneRouters); nil = never
	up     atomic.Bool   // registered and serving
	addr   string        // router gRPC address
	peer   peer.ID       // router peer ID, from the auth response
	client *http.Client  // namespaced client for the router protocol
	token  atomic.Value  // current session token (string)
}

// dropped reports whether the agent dropped this router (see pruneRouters).
func (rs *routerSession) dropped() bool {
	select {
	case <-rs.stop:
		return true
	default:
		return false
	}
}

func (rs *routerSession) sessionToken() string {
	tok, _ := rs.token.Load().(string)
	return tok
}

// Reconnect backoff per router: doubles from the first value up to the last,
// with jitter so agents do not reconnect in lockstep after a router restart.
const (
	sessionBackoffMin = time.Second
	sessionBackoffMax = 30 * time.Second
)

// runRouterSession keeps one router session alive until the agent stops:
// authenticate, connect, register, then heartbeat until the router is lost,
// and start over with exponential backoff.
func (a *Agent) runRouterSession(rs *routerSession, node host.Host, httpHost *p2phttp.Host) {
	backoff := sessionBackoffMin
	for !a.stopped() && !rs.dropped() {
		if a.runSessionOnce(rs, node, httpHost) {
			backoff = sessionBackoffMin // the session was up; start the backoff over
		}
		if a.stopped() || rs.dropped() {
			return
		}
		wait := backoff/2 + time.Duration(rand.Int64N(int64(backoff/2)+1))
		log.Warnf("Router %s: reconnecting in %v", rs.addr, wait.Round(time.Millisecond))
		select {
		case <-a.stopCh:
			return
		case <-rs.stop:
			return
		case <-time.After(wait):
		}
		backoff = min(backoff*2, sessionBackoffMax)
	}
}

// runSessionOnce runs one session with the router and reports whether it got
// as far as registering.
func (a *Agent) runSessionOnce(rs *routerSession, node host.Host, httpHost *p2phttp.Host) bool {
	authResp, err := a.authenticate(rs.addr, node.ID())
	if err != nil {
		log.Warnf("Router %s: authentication failed: %v", rs.addr, err)
		return false
	}
	client, routerPeer, err := a.buildRouterClient(node, httpHost, authResp)
	if err != nil {
		log.Warnf("Router %s: failed to connect over libp2p: %v", rs.addr, err)
		return false
	}
	rs.peer, rs.client = routerPeer, client
	a.setPeer(rs, routerPeer)
	a.openSession(routerPeer)
	defer a.closeSession(routerPeer)
	// Runs first: its requests are stopped before the router leaves the report.
	defer a.dropRouter(node, routerPeer)

	registerCtx, registerCancel := context.WithTimeout(context.Background(), 30*time.Second)
	err = a.registerWithRouter(registerCtx, client, node, authResp.SessionToken)
	registerCancel()
	if err != nil {
		log.Warnf("Router %s: registration failed: %v", rs.addr, err)
		return false
	}
	log.Infof("Router %s: registered, ready for requests", rs.addr)
	a.learnRouters(fromProto(authResp.GetSiteRouters()))
	a.sessionUp(rs)
	defer rs.up.Store(false)
	a.runUntilDisconnect(rs, node, authResp)
	log.Warnf("Router %s: disconnected", rs.addr)
	return true
}

// openSession and closeSession count the sessions open with a router peer:
// it stays in the report until the last one ends.
func (a *Agent) openSession(p peer.ID) {
	a.sessionsMu.Lock()
	defer a.sessionsMu.Unlock()
	if a.sessions == nil {
		a.sessions = map[peer.ID]int{}
	}
	a.sessions[p]++
}

func (a *Agent) closeSession(p peer.ID) {
	a.sessionsMu.Lock()
	defer a.sessionsMu.Unlock()
	if a.sessions[p]--; a.sessions[p] <= 0 {
		delete(a.sessions, p)
	}
}

// dropRouter forgets a router whose session ended: it is no longer allowed
// through the gater, its requests in flight are stopped and its connection is
// closed, unless another session (another address of the same router) still
// uses it. A new session adds it back.
func (a *Agent) dropRouter(node host.Host, routerPeer peer.ID) {
	a.gater.RemoveRouter(routerPeer)
	if a.gater.Allowed(routerPeer) {
		return
	}
	a.cancelFrom(routerPeer)
	node.ConnManager().Unprotect(routerPeer, "router")
	_ = node.Network().ClosePeer(routerPeer)
}

// startP2PServer creates a libp2p node, mounts the inference handler on a single
// protocol using SetHTTPHandler + ServeMux, and starts serving.
// Using SetHTTPHandler (not SetHTTPHandlerAtPath) keeps the well-known path equal
// to the protocol ID, which is what NamespacedClient on the router side resolves.
//
// The node does not listen by default and only accepts the authenticated
// router (see p2p.RouterGater); the handlers check the caller again.
func (a *Agent) startP2PServer() (host.Host, *p2phttp.Host, error) {
	node, err := p2p.NewHost(a.identity, a.cfg.P2PListenPort, a.gater)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create libp2p node: %w", err)
	}
	log.Infof("Local Peer ID: %s...", node.ID().String()[:min(len(node.ID().String()), 16)])

	httpHost := &p2phttp.Host{StreamHost: node}
	// libp2p creates its peer-metadata cache lazily and without a lock; the
	// router sessions build their clients concurrently, so create it now.
	httpHost.SetPeerMetadata(node.ID(), p2phttp.PeerMeta{})

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", a.chatHandler)
	mux.HandleFunc("/", a.proxyHandler)
	mux.HandleFunc("/health", a.healthHandler)
	httpHost.SetHTTPHandler(inferenceProtocolID, a.routerOnly(mux))

	go httpHost.Serve() //nolint:errcheck

	return node, httpHost, nil
}

// routerOnly rejects any request whose libp2p peer is not an authenticated
// router. The connection gater already drops other peers; this is a second
// check at the handler, in case the gater is ever bypassed or misconfigured.
func (a *Agent) routerOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if caller := p2phttp.ClientPeerID(r); !a.gater.Allowed(caller) {
			log.Warnf("Rejected request from unauthorized peer %q on %s", caller, r.URL.Path)
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// buildRouterClient parses the router's libp2p info from the auth response,
// connects to the router peer, and returns a NamespacedClient for routerProtocolID.
// Using NamespacedClient instead of NewConstrainedRoundTripper ensures the correct
// URL path prefix is prepended to every request, preventing the 301-redirect/body-loss
// issue that occurs with SetHTTPHandler's forced trailing-slash registration.
func (a *Agent) buildRouterClient(node host.Host, httpHost *p2phttp.Host, authResp *pb.AuthResponse) (*http.Client, peer.ID, error) {
	if len(authResp.Libp2PInfo.Addresses) == 0 {
		return nil, "", fmt.Errorf("no router addresses provided")
	}

	routerPeerID, err := peer.Decode(authResp.Libp2PInfo.PeerId)
	if err != nil {
		return nil, "", fmt.Errorf("invalid router peer ID: %w", err)
	}

	var routerAddrs []multiaddr.Multiaddr
	for _, addrStr := range authResp.Libp2PInfo.Addresses {
		addr, err := multiaddr.NewMultiaddr(addrStr)
		if err != nil {
			log.Warnf("buildRouterClient: skipping invalid multiaddr %q: %v", addrStr, err)
			continue
		}
		routerAddrs = append(routerAddrs, addr)
	}
	if len(routerAddrs) == 0 {
		return nil, "", fmt.Errorf("no valid router addresses in auth response")
	}

	// Allow this router through the connection gater before dialing it,
	// alongside the other routers this agent is connected to.
	a.gater.AddRouter(routerPeerID)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := node.Connect(ctx, peer.AddrInfo{ID: routerPeerID, Addrs: routerAddrs}); err != nil {
		a.gater.RemoveRouter(routerPeerID)
		return nil, "", fmt.Errorf("failed to connect to router: %w", err)
	}

	// This connection is the agent's only link to the router: the router opens
	// inference streams back over it instead of dialing the agent (the agent
	// advertises no dialable address). Protect it so libp2p's connection
	// manager can never trim it as idle.
	node.ConnManager().Protect(routerPeerID, "router")

	// NamespacedClient fetches /.well-known/libp2p from the router, resolves the
	// path prefix for routerProtocolID (e.g. /hivenet_router/router/1.0.0), trims the
	// trailing slash, and wraps the transport so every subsequent request URL has
	// that prefix prepended. The handler on the router side strips the same prefix
	// before the ServeMux routes to /register or /heartbeat.
	client, err := httpHost.NamespacedClient(
		routerProtocolID,
		peer.AddrInfo{ID: routerPeerID, Addrs: routerAddrs},
	)
	if err != nil {
		// Connected and protected above: undo both, unless another session
		// still uses this router.
		a.dropRouter(node, routerPeerID)
		return nil, "", fmt.Errorf("failed to create namespaced client: %w", err)
	}

	return &client, routerPeerID, nil
}

// registerWithRouter POSTs the agent's peer information to /register.
// The path is relative to the router protocol namespace; NamespacedClient
// prepends the protocol prefix automatically.
// ctx controls the total deadline for the HTTP round-trip; callers should
// always supply a timeout so a stalled libp2p connection cannot block
// indefinitely (see runReAuth for the session-renewal path).
func (a *Agent) registerWithRouter(ctx context.Context, routerClient *http.Client, node host.Host, sessionToken string) error {
	// The engine may have been replaced since the last registration: every
	// registration carries the version it reports now. Bounded, so a backend
	// slow to answer does not hold the registration up.
	vctx, vcancel := context.WithTimeout(ctx, 5*time.Second)
	a.readEngineVersion(vctx)
	vcancel()
	payload := map[string]any{
		"session_token":  sessionToken,
		"peer_id":        node.ID().String(),
		"deployment_id":  a.cfg.DeploymentID,
		"replica_id":     a.cfg.ReplicaID,
		"engine_version": a.EngineVersion(),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal registration payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://router/register", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create registration request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := routerClient.Do(req)
	if err != nil {
		return fmt.Errorf("registration request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("router rejected registration: HTTP %d: %s", resp.StatusCode, refusalReason(resp.Body))
	}

	return nil
}

// runUntilDisconnect sends periodic heartbeats to the router's /heartbeat endpoint
// and starts the high-frequency routing-signal pusher for the duration of the session.
// node is required by the re-auth goroutine to re-register with the new session token.
// Returns when a heartbeat fails or the agent is stopped.
func (a *Agent) runUntilDisconnect(rs *routerSession, node host.Host, authResp *pb.AuthResponse) {
	interval := time.Duration(authResp.Config.HeartbeatInterval) * time.Second
	if interval <= 0 {
		interval = 10 * time.Second
	}

	// Initialise the session token so sendHeartbeat and pushRoutingSignals can read it.
	rs.token.Store(authResp.SessionToken)

	sessionTTL := time.Duration(authResp.Config.SessionTtl) * time.Second
	if sessionTTL <= reAuthBefore {
		sessionTTL = time.Hour // fallback: zero (old router) or too-short value from misconfigured router
	}

	// pushDone is closed when this session ends, stopping all session-scoped
	// goroutines; they have exited before the next session reuses rs.
	pushDone := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); a.runRoutingSignalPusher(rs, pushDone) }()
	go func() { defer wg.Done(); a.runPrefixStatePusher(rs, pushDone) }()
	go func() { defer wg.Done(); a.runReAuth(rs, node, pushDone, sessionTTL) }()
	defer wg.Wait()
	defer close(pushDone)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-a.stopCh:
			return
		case <-rs.stop:
			// Dropped (see pruneRouters), possibly between authentication
			// and registration: end the session rather than serve outside
			// the set.
			return
		case <-ticker.C:
			if err := a.sendHeartbeat(rs); err != nil {
				log.Warnf("Router %s: heartbeat failed: %v", rs.addr, err)
				return
			}
		}
	}
}

// routingSignalPayload is the JSON body sent to /routing-signals every RoutingSignalInterval.
// It carries only the instantaneous routing-critical snapshots — engine backend metrics
// and hardware state. It does NOT renew the session or update health state; the heartbeat
// remains the sole health/session mechanism.
type routingSignalPayload struct {
	SessionToken   string                   `json:"session_token"`
	BackendMetrics *domain.BackendMetrics   `json:"backend_metrics,omitempty"`
	Hardware       *domain.HardwareSnapshot `json:"hardware,omitempty"`
	// InFlight is the number of requests this agent is serving, from all
	// routers together.
	InFlight int64 `json:"in_flight"`
	// Routers maps the libp2p peer ID of every router this agent is
	// connected to right now to the requests it is serving for that router.
	// A router missing from every agent's map has no path to the GPUs.
	Routers map[string]int64 `json:"routers"`
	// ReportEveryMs is how often this agent sends these signals, so the
	// router knows how old a report may be before it is stale.
	ReportEveryMs int64 `json:"report_every_ms,omitempty"`
	// PendingPrefill is the prompt tokens (as the routers estimated them) of
	// the requests this agent has not started answering, from all routers.
	PendingPrefill int64 `json:"pending_prefill_tokens"`
}

// runRoutingSignalPusher sends fresh engine and hardware snapshots to the router at
// RoutingSignalInterval (default 500ms), independently of the heartbeat cadence.
// Push failures are non-fatal: logged at debug level and skipped. The heartbeat
// provides a fallback — if all pushes fail the router still gets metrics every
// HeartbeatInterval. Exits when done or stopCh is closed.
func (a *Agent) runRoutingSignalPusher(rs *routerSession, done <-chan struct{}) {
	interval := a.routingSignalInterval()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := a.pushRoutingSignals(rs); err != nil {
				log.Debugf("routing signal push: %v", err)
			}
		case <-done:
			return
		case <-a.stopCh:
			return
		}
	}
}

// routingSignalInterval is how often routing signals are pushed.
func (a *Agent) routingSignalInterval() time.Duration {
	if a.cfg.RoutingSignalInterval <= 0 {
		return 500 * time.Millisecond
	}
	return a.cfg.RoutingSignalInterval
}

// pushRoutingSignals sends one routing-signal POST to /routing-signals of
// one router session, with the latest cached snapshot and this agent's
// in-flight count. It does not retry: the next tick sends fresh values.
func (a *Agent) pushRoutingSignals(rs *routerSession) error {
	a.snapshotMu.RLock()
	snap := a.snapshot
	a.snapshotMu.RUnlock()

	body, err := json.Marshal(routingSignalPayload{
		SessionToken:   rs.sessionToken(),
		BackendMetrics: a.engineMetrics.Load(),
		Hardware:       snap,
		InFlight:       a.inFlight.Load(),
		Routers:        a.routerReport(),
		ReportEveryMs:  a.routingSignalInterval().Milliseconds(),
		PendingPrefill: a.pendingPrefill.Load(),
	})
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	resp, err := rs.client.Post("http://router/routing-signals", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

// backendFailureThreshold is the number of consecutive backend health check
// failures required before marking the backend unhealthy. Mirrors the router's
// heartbeat tolerance (UnhealthyAfter / HeartbeatInterval ≈ 3).
const backendFailureThreshold = 3

// runBackendHealthChecker periodically calls WaitForReady on the engine backend
// (e.g. GET /health on vLLM) and stores the result in backendHealthy.
// Requires backendFailureThreshold consecutive failures before flipping to false,
// tolerating transient errors (timeouts, momentary GC pauses, brief GPU swaps).
// A single success resets the counter and immediately flips back to true.
// One checker serves every router session; it exits when done (nil: never)
// or stopCh is closed.
func (a *Agent) runBackendHealthChecker(done <-chan struct{}) {
	interval := a.cfg.HardwareSampleInterval
	if interval <= 0 {
		interval = 2 * time.Second
	}

	var consecutiveFailures int

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-a.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := a.engine.WaitForReady(ctx, a.cfg.BackendURL, a.httpClient)
			cancel()

			if err == nil {
				if !a.backendHealthy.Load() {
					log.Infof("Backend health check recovered")
				}
				// A backend that failed a check and answers again may be
				// another engine build (a restart with a new image).
				if consecutiveFailures > 0 {
					a.refreshEngineVersion()
				}
				consecutiveFailures = 0
				a.backendHealthy.Store(true)
			} else {
				consecutiveFailures++
				switch {
				case consecutiveFailures < backendFailureThreshold:
					// Still building up — warn so the operator sees it coming.
					log.Warnf("Backend health check failed (%d/%d): %v",
						consecutiveFailures, backendFailureThreshold, err)
				case consecutiveFailures == backendFailureThreshold:
					// Threshold crossed — one final warning, then silence.
					log.Warnf("Backend marked unhealthy after %d consecutive failures — removed from routing pool",
						backendFailureThreshold)
					a.backendHealthy.Store(false)
					// consecutiveFailures > backendFailureThreshold: already unhealthy, stay silent.
				}
			}
		}
	}
}

// runHardwareSampler runs a background goroutine that collects hardware metrics
// at HardwareSampleInterval. The cached snapshot is included in every heartbeat.
// Runs for the full agent lifetime — exits when stopCh is closed.
func (a *Agent) runHardwareSampler() {
	defer a.samplerWg.Done()

	interval := a.cfg.HardwareSampleInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}

	// Sample immediately so the first heartbeat after connect carries real data.
	a.sampleHardware()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-a.stopCh:
			return
		case <-ticker.C:
			a.sampleHardware()
		}
	}
}

// sampleHardware calls the collector and caches the result.
func (a *Agent) sampleHardware() {
	snap, err := a.collector.Collect()
	if err != nil {
		log.Warnf("hardware: Collect failed: %v", err)
		return
	}
	a.snapshotMu.Lock()
	a.snapshot = snap
	a.snapshotMu.Unlock()
}

// runEnginePoller runs a background goroutine that scrapes the engine's /metrics
// endpoint at EngineSampleInterval and stores the result atomically so that
// sendHeartbeat can read it with zero contention. Each scrape uses a 5-second
// context timeout; failures are logged only on state change (first failure and
// recovery) to avoid flooding logs at 500ms intervals. Exits when stopCh is closed.
func (a *Agent) runEnginePoller(provider MetricsProvider) {
	defer a.samplerWg.Done()

	interval := a.cfg.EngineSampleInterval
	if interval <= 0 {
		interval = 2 * time.Second
	}

	// Scrape immediately so the first heartbeat after connect carries real data.
	// Treat the initial scrape as healthy baseline — vLLM may not expose /metrics
	// until the first request, so a failure here is not worth a warning yet.
	scrapeOK := a.scrapeEngineMetrics(provider)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-a.stopCh:
			return
		case <-ticker.C:
			ok := a.scrapeEngineMetrics(provider)
			switch {
			case !ok && scrapeOK:
				// First failure after a healthy period — log WARN once.
				log.Warnf("Engine metrics scrape started failing — routing signals will carry stale data")
			case ok && !scrapeOK:
				// Recovery after one or more failures — log INFO once.
				log.Infof("Engine metrics scrape recovered")
			}
			scrapeOK = ok
		}
	}
}

// scrapeEngineMetrics performs a single scrape and stores the result.
// Returns true on success, false on error (error logged at DEBUG level by caller context).
func (a *Agent) scrapeEngineMetrics(provider MetricsProvider) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bm, err := provider.ScrapeMetrics(ctx, a.cfg.BackendURL, a.httpClient)
	if err != nil {
		log.Debugf("engine metrics scrape failed: %v", err)
		return false
	}
	a.engineWindow.apply(bm) // latency figures over the last EngineWindow, not since the engine started
	a.prefillCheck.Do(func() {
		if bm.PrefillComputedTokensTotal == nil || bm.PrefillSecondsTotal == nil {
			log.Infof("Engine %s exposes no prefill counters: routers cost this agent with their default prefill speed", a.engine.Name())
		} else {
			log.Infof("Engine %s exposes prefill counters: routers learn this replica group's prefill speed", a.engine.Name())
		}
	})
	a.engineMetrics.Store(bm)
	return true
}

// heartbeatPayload is the JSON body sent by the agent on each heartbeat.
// Hardware is nil (and omitted from JSON) only before the first sample
// completes or when Collect() keeps returning errors. CPU-only nodes
// (NullCollector) still populate this field — it carries CPU and memory
// metrics with an empty GPU slice.
// BackendMetrics is nil when the engine does not implement MetricsProvider
// (e.g. CustomEngine) or before the first successful scrape completes.
type heartbeatPayload struct {
	SessionToken   string                   `json:"session_token"`
	Hardware       *domain.HardwareSnapshot `json:"hardware,omitempty"`
	BackendMetrics *domain.BackendMetrics   `json:"backend_metrics,omitempty"`
	BackendHealthy bool                     `json:"backend_healthy"`
}

// sendHeartbeat sends a single heartbeat POST to /heartbeat with the latest
// hardware snapshot and engine backend metrics attached (relative to the router
// protocol namespace).
func (a *Agent) sendHeartbeat(rs *routerSession) error {
	a.snapshotMu.RLock()
	snap := a.snapshot
	a.snapshotMu.RUnlock()

	body, err := json.Marshal(heartbeatPayload{
		SessionToken:   rs.sessionToken(),
		Hardware:       snap,
		BackendMetrics: a.engineMetrics.Load(),
		BackendHealthy: a.backendHealthy.Load(),
	})
	if err != nil {
		return fmt.Errorf("failed to marshal heartbeat payload: %w", err)
	}
	resp, err := rs.client.Post("http://router/heartbeat", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("heartbeat rejected: HTTP %d", resp.StatusCode)
	}
	// The reply lists the site's live routers (older routers send nothing).
	var reply domain.HeartbeatReply
	if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&reply) == nil {
		list := make([]siteRouter, 0, len(reply.Routers))
		for _, r := range reply.Routers {
			list = append(list, siteRouter{addr: r.GRPCAddr, peerID: r.PeerID})
		}
		a.learnRouters(list)
	}
	return nil
}

func fromProto(rs []*pb.SiteRouter) []siteRouter {
	out := make([]siteRouter, 0, len(rs))
	for _, r := range rs {
		out = append(out, siteRouter{addr: r.GetGrpcAddr(), peerID: r.GetPeerId()})
	}
	return out
}

// chatHandler handles inference requests forwarded by the router via libp2p HTTP.
// The path received here is stripped of the inference protocol prefix by SetHTTPHandler.
func (a *Agent) chatHandler(w http.ResponseWriter, r *http.Request) {
	a.inFlight.Add(1)
	defer a.inFlight.Add(-1)
	r, done := a.track(r)
	defer done()
	prefixHeader := r.Header.Get(domain.HeaderPrefixAnchors)
	r.Header.Del(domain.HeaderPrefixAnchors) // router to agent only, never to the backend
	answering := a.holdPrefill(r)
	defer answering()
	// Extract W3C trace context from incoming headers so this span becomes
	// a child of the router's forward_to_agent span.
	ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))

	// Derive a request_id for log correlation with the router's audit/trace logs.
	// Prefer X-Request-ID forwarded from the original client headers; fall back to
	// the trace ID from the propagated W3C context (shared with the router spans).
	requestID := extractRequestID(r, ctx)

	tracer := otel.Tracer("hivenet-agent")
	ctx, span := tracer.Start(ctx, "chat_completion",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("peer_id", a.peerID.String()),
			attribute.String("model", a.cfg.Model),
			attribute.String("engine", a.engine.Name()),
			attribute.String("request.id", requestID),
		),
	)
	defer span.End()

	log.Infof("[request_id=%s] Chat completion request received (model=%s, engine=%s)",
		requestID, a.cfg.Model, a.engine.Name())

	// Read the entire body
	rawBytes, err := io.ReadAll(r.Body)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to read request body")
		writeErrorJSON(w, domain.NewRouterError(
			domain.ErrCodeRequestInvalid,
			"failed to read request body",
			domain.SourceRouter,
		))
		return
	}
	if len(rawBytes) == 0 {
		span.SetStatus(codes.Error, "empty request body")
		writeErrorJSON(w, domain.NewRouterError(
			domain.ErrCodeRequestInvalid,
			"empty request body",
			domain.SourceRouter,
		))
		return
	}

	var chatReq domain.ChatRequest
	if err := json.Unmarshal(rawBytes, &chatReq); err != nil {
		// Described, never err itself: a decode error quotes the input.
		reason := "invalid request: " + domain.DescribeDecodeError(err)
		span.RecordError(errors.New(reason))
		span.SetStatus(codes.Error, "invalid request")
		writeErrorJSON(w, domain.NewRouterError(
			domain.ErrCodeRequestInvalid,
			reason,
			domain.SourceRouter,
		))
		return
	}
	chatReq.RawBytes = domain.NewContent(rawBytes)
	var pr *prefixRequest
	var prepared []byte
	prepared, pr = a.preparePrefix(prefixHeader, &chatReq)
	chatReq.RawBytes = domain.NewContent(prepared)

	// Record request attributes on the span.
	span.SetAttributes(
		attribute.Int("request.message_count", len(chatReq.Messages)),
		attribute.Int("request.max_tokens", chatReq.MaxTokens),
		attribute.Float64("request.temperature", chatReq.Temperature),
	)

	start := time.Now()

	if chatReq.Stream {
		// Streaming: pipe backend SSE directly to the libp2p response writer
		// without buffering. forwardStreamingResponse writes headers+body to w,
		// so we must not write anything to w after it returns on success.
		opts := []EngineOption{WithHttpHeader(forwardableHeaders(r.Header)), WithPeerID(a.peerID.String()),
			WithStreamWriteTimeout(a.cfg.StreamWriteIdleTimeout), WithFirstByte(answering)}
		if pr != nil && a.prefix.source == sourceResponse {
			opts = append(opts, WithStreamFilter(func(dst io.Writer) (io.Writer, func()) {
				fw := &tokenFieldWriter{a: a, pr: pr, dst: dst}
				return fw, fw.flush
			}))
		}
		err := forwardStreamingResponse(ctx, w, a.cfg.BackendURL, a.clientFor(ctx),
			chatReq.RawBytes.Bytes(), a.engine.Name(), opts...)
		if err == nil {
			a.served(pr, chatReq.RawBytes.Bytes())
		}
		span.SetAttributes(attribute.Float64("duration_ms", float64(time.Since(start).Milliseconds())))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			var be *BackendError
			if errors.As(err, &be) {
				span.SetAttributes(attribute.Int("backend.status_code", be.HTTPStatus))
				writeErrorJSON(w, classifyBackendHTTPStatus(be.HTTPStatus, be.Body))
			} else {
				writeErrorJSON(w, domain.NewRouterError(
					domain.ErrCodeBackendUnavailable,
					fmt.Sprintf("backend unreachable: %v", err),
					domain.SourceBackend,
				))
			}
		}
		return
	}

	respBytes, responseHeader, err := a.engine.ForwardChat(ctx, a.cfg.BackendURL, a.clientFor(ctx), a.cfg.Model, chatReq,
		WithHttpHeader(forwardableHeaders(r.Header)), WithPeerID(a.peerID.String()))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())

		var be *BackendError
		var routerErr *domain.RouterError
		if errors.As(err, &routerErr) {
			// Engine returned a structured error (e.g. Infinity rejecting chat completions).
			// Propagate as-is so the router receives the correct error code and message.
		} else if errors.As(err, &be) {
			span.SetAttributes(attribute.Int("backend.status_code", be.HTTPStatus))
			routerErr = classifyBackendHTTPStatus(be.HTTPStatus, be.Body)
		} else {
			// Transport-level failure (connection refused, context cancelled, etc.)
			routerErr = domain.NewRouterError(
				domain.ErrCodeBackendUnavailable,
				fmt.Sprintf("backend unreachable: %v", err),
				domain.SourceBackend,
			)
		}
		writeErrorJSON(w, routerErr)
		return
	}

	if pr != nil {
		var ok bool
		if respBytes, ok = a.handleTokenFields(pr, respBytes); !ok {
			log.Warnf("prefix: dropped a response whose token IDs could not be removed")
			writeErrorJSON(w, domain.NewRouterError(domain.ErrCodeBackendUnavailable, "malformed backend response", domain.SourceBackend))
			return
		}
		a.served(pr, chatReq.RawBytes.Bytes())
	}

	inferenceMs := float64(time.Since(start).Milliseconds())
	span.SetAttributes(attribute.Float64("duration_ms", inferenceMs))

	// Parse response to record token usage on the span.
	var chatResp domain.ChatResponse
	if json.Unmarshal(respBytes, &chatResp) == nil {
		span.SetAttributes(
			attribute.Int("response.prompt_tokens", chatResp.Usage.PromptTokens),
			attribute.Int("response.completion_tokens", chatResp.Usage.CompletionTokens),
			attribute.Int("response.total_tokens", chatResp.Usage.TotalTokens),
		)
		if chatResp.Usage.CompletionTokens > 0 {
			tokPerSec := float64(chatResp.Usage.CompletionTokens) / (inferenceMs / 1000.0)
			span.SetAttributes(attribute.Float64("response.tokens_per_second", tokPerSec))
		}
		if len(chatResp.Choices) > 0 && chatResp.Choices[0].FinishReason != "" {
			span.SetAttributes(attribute.String("response.finish_reason", chatResp.Choices[0].FinishReason))
		}
	}

	log.Infof("[request_id=%s] Response ready in %v", requestID, time.Since(start))

	if responseHeader != nil {
		domain.CopyHttpHeaders(w.Header(), responseHeader)
	}
	w.WriteHeader(http.StatusOK)
	w.Write(respBytes) //nolint:errcheck
}

// extractRequestID returns a request identifier for log correlation.
// It checks the X-Request-ID header first (forwarded from the original client
// request by the router) and falls back to the trace ID from the propagated
// W3C trace context, which is shared across router and agent spans.
func extractRequestID(r *http.Request, ctx context.Context) string {
	if id := r.Header.Get("X-Request-ID"); id != "" {
		return id
	}
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return "unknown"
}

// writeErrorJSON writes a structured RouterError as JSON with the appropriate HTTP status.
func writeErrorJSON(w http.ResponseWriter, re *domain.RouterError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(domain.HTTPStatusFor(re.Code))
	body, _ := json.Marshal(domain.RouterErrorResponse{Error: re})
	w.Write(body) //nolint:errcheck
}

// healthHandler reports that the agent is alive.
func (a *Agent) healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok")) //nolint:errcheck
}

// proxyHandler is the catch-all P2P handler. Any path that is not handled
// by a more specific handler (e.g. /v1/chat/completions) lands here and is
// forwarded transparently to the backend at the same path.
func (a *Agent) proxyHandler(w http.ResponseWriter, r *http.Request) {
	a.inFlight.Add(1)
	defer a.inFlight.Add(-1)
	r, done := a.track(r)
	defer done()
	r.Header.Del(domain.HeaderPrefixAnchors) // router to agent only, never to the backend
	answering := a.holdPrefill(r)
	defer answering()
	a.proxyToBackend(w, r, r.URL.Path)
}

// proxyToBackend proxies an incoming libp2p HTTP request to the backend at
// the given path and writes the raw response back to w.
func (a *Agent) proxyToBackend(w http.ResponseWriter, r *http.Request, path string) {
	body, err := domain.ReadContent(r.Body)
	if err != nil {
		writeErrorJSON(w, domain.NewRouterError(domain.ErrCodeRequestInvalid, "failed to read request body", domain.SourceRouter))
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, a.cfg.BackendURL+path, bytes.NewReader(body.Bytes()))
	if err != nil {
		writeErrorJSON(w, domain.NewRouterError(domain.ErrCodeBackendError, "failed to build backend request", domain.SourceRouter))
		return
	}
	// Clone all incoming headers (preserves W3C trace context injected by the router).
	req.Header = forwardableHeaders(r.Header)
	req.Header.Del("Content-Length") // Go's http client sets this from the body.
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := a.clientFor(r.Context()).Do(req)
	if err != nil {
		writeErrorJSON(w, domain.NewRouterError(domain.ErrCodeBackendUnavailable, fmt.Sprintf("backend unreachable: %v", err), domain.SourceBackend))
		return
	}
	defer resp.Body.Close()

	// A backend error goes back in the router's envelope, classified like
	// the native chat path's: its body (which can echo the input) becomes
	// the message the client gets, from the backend, never something the
	// router could log or trace as its own (see domain.DecodeAgentError).
	if resp.StatusCode >= http.StatusBadRequest {
		errBody, _ := domain.ReadContent(io.LimitReader(resp.Body, 64<<10))
		writeErrorJSON(w, domain.ClassifyBackendError(resp.StatusCode, errBody))
		return
	}

	domain.CopyHttpHeaders(w.Header(), resp.Header)
	w.Header().Del("Content-Length")
	w.WriteHeader(resp.StatusCode)
	// Streaming (SSE) responses must be flushed per-chunk so the router and the
	// end client see tokens as they arrive instead of one buffered blob. The
	// native chat handler does this via forwardStreamingResponse; the generic
	// passthrough (e.g. /v1/messages) needs the same treatment here.
	dst := io.Writer(w)
	if domain.IsStreamingResponse(resp.Header) {
		dst = NewStreamWriter(w, a.cfg.StreamWriteIdleTimeout)
	}
	io.Copy(dst, resp.Body) //nolint:errcheck
}

// servesChat reports whether the agent serves a chat model. An empty
// capability means llm, as on the router.
func (a *Agent) servesChat() bool {
	return a.cfg.Capability == "" || a.cfg.Capability == domain.CapabilityLLM
}

// waitForBackend polls the backend server until it is healthy and a model is detected.
func (a *Agent) waitForBackend() (string, error) {
	if a.cfg.Model != "" {
		log.Infof("Waiting for %s backend to become available (model override: %s)...",
			a.engine.Name(), a.cfg.Model)
	} else {
		log.Infof("Waiting for %s backend to become available...", a.engine.Name())
	}

	ctx := context.Background()
	for {
		if a.stopped() {
			return "", fmt.Errorf("agent stopped")
		}

		if err := a.engine.WaitForReady(ctx, a.cfg.BackendURL, a.httpClient); err != nil {
			log.Warnf("Backend not ready: %v (retrying in %v)", err, backendPollInterval)
			if a.sleepOrStop(backendPollInterval) {
				return "", fmt.Errorf("agent stopped")
			}
			continue
		}

		model := a.cfg.Model
		if model == "" {
			models, err := a.engine.DiscoverModels(ctx, a.cfg.BackendURL, a.httpClient)
			if err != nil {
				log.Warnf("Backend healthy but no model yet: %v (retrying in %v)", err, backendPollInterval)
				if a.sleepOrStop(backendPollInterval) {
					return "", fmt.Errorf("agent stopped")
				}
				continue
			}
			model = models[0]
		}
		a.readEngineVersion(ctx)

		// The warm-up is a chat completion, so only a chat model gets one:
		// an embedding or rerank model would fail it on every try.
		if w, ok := a.engine.(Warmer); ok && a.servesChat() {
			start := time.Now()
			if err := w.Warm(ctx, a.cfg.BackendURL, a.httpClient, model); err != nil {
				log.Warnf("Backend healthy but model %s not warm yet: %v (retrying in %v)", model, err, backendPollInterval)
				if a.sleepOrStop(backendPollInterval) {
					return "", fmt.Errorf("agent stopped")
				}
				continue
			}
			log.Infof("Model %s warmed up in %v", model, time.Since(start).Round(time.Millisecond))
		}
		return model, nil
	}
}

// readEngineVersion reads the backend's version, so the router can tell
// which isolation features it has (see VersionReporter). It runs once the
// backend first answers, before every registration and when the backend
// recovers from a failed health check. An engine that cannot report one is
// left unknown (see cachesalt.Support for how the router counts that); a
// failed read keeps the last version read.
func (a *Agent) readEngineVersion(ctx context.Context) {
	vr, ok := a.engine.(VersionReporter)
	if !ok {
		return
	}
	v, err := vr.EngineVersion(ctx, a.cfg.BackendURL, a.httpClient)
	if err != nil {
		log.Warnf("Could not read the %s engine version (%v): the router treats it as unknown", a.engine.Name(), err)
		return
	}
	if old, _ := a.engineVersion.Load().(string); old != v {
		log.Infof("Engine %s version %s", a.engine.Name(), v)
	}
	a.engineVersion.Store(v)
}

// refreshEngineVersion reads the engine version again and, when it changed,
// registers again with every router the agent is serving, so each router's
// view of the engine (and of what it isolates, see cachesalt) follows a
// restart with another build. A failed registration is logged and left to
// the next session renewal.
func (a *Agent) refreshEngineVersion() {
	old := a.EngineVersion()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	a.readEngineVersion(ctx)
	cancel()
	if now := a.EngineVersion(); now != old {
		log.Infof("Engine %s version changed from %q to %q: registering again with every router", a.engine.Name(), old, now)
		a.reRegisterAll()
	}
}

// reRegisterAll registers again with every router session that is up, with
// its current session token. A session renewing its token concurrently
// (runReAuth) registers with the current version itself.
func (a *Agent) reRegisterAll() {
	a.routers.mu.Lock()
	node := a.routers.node
	var up []*routerSession
	for _, e := range a.routers.entries {
		if e.rs != nil && e.rs.up.Load() {
			up = append(up, e.rs)
		}
	}
	a.routers.mu.Unlock()
	if node == nil {
		return
	}
	for _, rs := range up {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := a.registerWithRouter(ctx, rs.client, node, rs.sessionToken()); err != nil {
			log.Warnf("Router %s: registering again after an engine version change failed: %v (the next session renewal carries the new version)", rs.addr, err)
		}
		cancel()
	}
}

// EngineVersion returns the backend's version as last read, "" when unknown.
func (a *Agent) EngineVersion() string {
	v, _ := a.engineVersion.Load().(string)
	return v
}

// authenticate performs gRPC authentication with the router.
func (a *Agent) authenticate(routerAddr string, peerID peer.ID) (*pb.AuthResponse, error) {
	if a.cfg.SignedAgentTokens() {
		return a.authenticateSigned(routerAddr)
	}
	if a.cfg.JWTSecret == "" {
		return nil, fmt.Errorf("JWT secret is not configured — set --jwt-secret-file or HIVENET_ROUTER_JWT_SECRET")
	}
	if len(a.cfg.JWTSecret) < 32 {
		return nil, fmt.Errorf("JWT secret too short (%d bytes): minimum 32 bytes required for HS256 (RFC 7518 §3.2)", len(a.cfg.JWTSecret))
	}

	_, expectedKey, err := auth.DeriveGRPCCredentials([]byte(a.cfg.JWTSecret))
	if err != nil {
		return nil, fmt.Errorf("derive gRPC TLS credentials: %w", err)
	}

	rpcClient.SetConnectTimeout(a.cfg.RouterConnectTimeout)
	client, err := rpcClient.NewClient(routerAddr, expectedKey)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	jwtToken, err := auth.CreateToken(
		"agent-"+peerID.String(),
		1*time.Hour,
		[]byte(a.cfg.JWTSecret),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create JWT: %w", err)
	}

	return a.sendAuth(client, jwtToken)
}

// authenticateSigned authenticates with the signed agent token, read again
// from its file each time so a renewed token is used without a restart, over
// a connection whose certificate must chain to the CAs of RouterCAFile (also
// read again, for a renewed CA).
func (a *Agent) authenticateSigned(routerAddr string) (*pb.AuthResponse, error) {
	token, err := ReadAgentToken(a.cfg)
	if err != nil {
		return nil, err
	}
	roots, err := ReadRouterCA(a.cfg.RouterCAFile)
	if err != nil {
		return nil, err
	}
	client, err := rpcClient.NewClientCA(routerAddr, roots, a.cfg.RouterTLSServerName)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return a.sendAuth(client, token)
}

// sendAuth sends the credentials and the agent's metadata to a router.
func (a *Agent) sendAuth(client *rpcClient.Client, credentials string) (*pb.AuthResponse, error) {
	authResp, err := client.AuthenticateWithTimeout(credentials, &pb.AgentMetadata{
		Model:         a.cfg.Model,
		Capacity:      int32(a.cfg.Capacity),
		Version:       a.cfg.Version,
		Region:        a.cfg.Region,
		Tags:          a.cfg.Tags,
		Engine:        a.engine.Name(),
		Organization:  a.cfg.Organization,
		Machine:       a.cfg.Machine,
		HideLlm:       a.cfg.HideLLM,
		LlmPrettyName: a.cfg.LLMPrettyName,
		LlmInfo:       a.cfg.LLMInfo,
		Capability:    a.cfg.Capability,
		GpuModel:      a.cfg.GPUModel,
		Country:       a.cfg.Country,
		ReservedFor:   a.cfg.ReservedFor,
	}, 30*time.Second)

	if err != nil {
		return nil, fmt.Errorf("authentication request failed: %v", err)
	}

	if !authResp.Success {
		return nil, fmt.Errorf("authentication rejected: %s", authResp.Message)
	}

	log.Infof("Session token: %s...", authResp.SessionToken[:min(len(authResp.SessionToken), 6)])
	return authResp, nil
}

// reAuthBefore is how long before token expiry to trigger re-authentication.
const reAuthBefore = 5 * time.Minute

// runReAuth renews the session token before it expires so that sendHeartbeat and
// pushRoutingSignals keep working without interruption. It re-authenticates via
// gRPC and re-registers with the router to link the new session token to this
// agent's peer ID. Runs for the duration of the session — exits when done or
// stopCh is closed.
func (a *Agent) runReAuth(rs *routerSession, node host.Host, done <-chan struct{}, sessionTTL time.Duration) {
	timer := time.NewTimer(sessionTTL - reAuthBefore)
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			newAuthResp, err := a.authenticate(rs.addr, node.ID())
			if err != nil {
				log.Warnf("Re-authentication failed: %v — retrying in 30s", err)
				timer.Reset(30 * time.Second)
				continue
			}
			reAuthCtx, reAuthCancel := context.WithTimeout(context.Background(), 30*time.Second)
			reAuthErr := a.registerWithRouter(reAuthCtx, rs.client, node, newAuthResp.SessionToken)
			reAuthCancel()
			if reAuthErr != nil {
				log.Warnf("Re-registration failed: %v — retrying in 30s", reAuthErr)
				timer.Reset(30 * time.Second)
				continue
			}
			rs.token.Store(newAuthResp.SessionToken)
			log.Info("Session token renewed")
			if newTTL := time.Duration(newAuthResp.Config.SessionTtl) * time.Second; newTTL > reAuthBefore {
				sessionTTL = newTTL
			}
			timer.Reset(sessionTTL - reAuthBefore)
		case <-done:
			return
		case <-a.stopCh:
			return
		}
	}
}

// sleepOrStop sleeps for the given duration but exits early if agent is stopped.
func (a *Agent) sleepOrStop(d time.Duration) bool {
	select {
	case <-a.stopCh:
		return true
	case <-time.After(d):
		return false
	}
}

// forwardableHeaders returns a copy of the router's request headers that is
// safe to send to the backend engine. The router already strips client
// credentials; this is a second guard so a client's router key can never
// reach the backend, even from an older router. The backend's own key, when
// configured, is added later by BackendTransport.
func forwardableHeaders(h http.Header) http.Header {
	out := h.Clone()
	domain.StripClientCredentials(out)
	return out
}

// routerRequests are the requests in flight from one router.
type routerRequests struct {
	n       atomic.Int64
	mu      sync.Mutex
	next    uint64
	cancels map[uint64]context.CancelFunc
	dead    bool // cancelFrom ran: the router is lost, nothing more is tracked here
}

// track counts one request in flight for the router it came from, so
// cancelFrom can stop it, and returns the request to serve and the function
// that ends it. The request ends when the router's timeout for it runs out
// (domain.HeaderTimeout): the router has given up on it by then, and libp2p
// does not tell the agent.
func (a *Agent) track(r *http.Request) (*http.Request, func()) {
	ctx, stop := r.Context(), context.CancelFunc(func() {})
	if ms, err := strconv.ParseInt(r.Header.Get(domain.HeaderTimeout), 10, 64); err == nil && ms > 0 {
		ctx, stop = context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
		ctx = context.WithValue(ctx, routerDeadlineKey{}, true)
	}
	r.Header.Del(domain.HeaderTimeout) // not for the backend
	router := p2phttp.ClientPeerID(r)
	if router == "" {
		return r.WithContext(ctx), stop
	}
	ctx, end := a.trackFrom(ctx, router)
	return r.WithContext(ctx), func() { end(); stop() }
}

// trackFrom counts one request in flight from router, under a context that
// cancelFrom cancels if the router is lost. It returns that context and the
// function that ends the request.
func (a *Agent) trackFrom(ctx context.Context, router peer.ID) (context.Context, func()) {
	v, _ := a.inFlightBy.LoadOrStore(router, &routerRequests{cancels: map[uint64]context.CancelFunc{}})
	rr := v.(*routerRequests)
	ctx, cancel := context.WithCancel(ctx)
	rr.mu.Lock()
	if rr.dead {
		// The router was lost between the lookup and the lock: it gave this
		// request up and the others may reclaim its credits, so it does not
		// run.
		rr.mu.Unlock()
		cancel()
		return ctx, func() {}
	}
	id := rr.next
	rr.next++
	rr.cancels[id] = cancel
	rr.n.Add(1)
	rr.mu.Unlock()
	return ctx, func() {
		rr.n.Add(-1)
		rr.mu.Lock()
		delete(rr.cancels, id)
		rr.mu.Unlock()
		cancel()
	}
}

// cancelFrom stops every request in flight from a router the agent lost.
func (a *Agent) cancelFrom(router peer.ID) {
	v, ok := a.inFlightBy.Load(router)
	if !ok {
		return
	}
	rr := v.(*routerRequests)
	rr.mu.Lock()
	rr.dead = true // a request that found rr before this is cancelled in track
	n := len(rr.cancels)
	for id, cancel := range rr.cancels {
		cancel()
		delete(rr.cancels, id)
	}
	// Requests still ending hold rr; a router that comes back starts afresh.
	a.inFlightBy.CompareAndDelete(router, rr)
	rr.mu.Unlock()
	if n > 0 {
		log.Warnf("Router %s lost: stopped %d request(s) in flight from it", router, n)
	}
}

// routerReport lists the routers this agent is connected to right now (a
// registered session and a live libp2p connection), with the requests it is
// serving for each.
func (a *Agent) routerReport() map[string]int64 {
	out := map[string]int64{}
	a.sessionsMu.Lock()
	peers := make([]peer.ID, 0, len(a.sessions))
	for p := range a.sessions {
		peers = append(peers, p)
	}
	a.sessionsMu.Unlock()
	for _, p := range peers {
		if a.node != nil && a.node.Network().Connectedness(p) != network.Connected {
			a.cancelFrom(p) // its requests must be stopped before it leaves the report
			continue
		}
		var n int64
		if v, ok := a.inFlightBy.Load(p); ok {
			n = v.(*routerRequests).n.Load()
		}
		out[p.String()] = n
	}
	return out
}

// holdPrefill counts the request's HeaderPrefillTokens in the agent's prefill
// backlog and returns the function that takes them out (once): when the
// engine starts answering, or when the request ends.
func (a *Agent) holdPrefill(r *http.Request) func() {
	n, err := strconv.ParseInt(r.Header.Get(domain.HeaderPrefillTokens), 10, 64)
	r.Header.Del(domain.HeaderPrefillTokens) // router to agent only
	if err != nil || n <= 0 {
		return func() {}
	}
	n = min(n, 1<<24)
	a.pendingPrefill.Add(n)
	var once sync.Once
	return func() { once.Do(func() { a.pendingPrefill.Add(-n) }) }
}

// detectGPUModel fills an unset --gpu-model from NVML when every GPU the
// agent uses is the same model. Routers group replicas by model, engine and
// GPU to learn their prefill speed and decode step; a replica with no GPU
// model is pooled with every replica of its model and engine.
func (a *Agent) detectGPUModel() {
	if a.cfg.GPUModel != "" {
		return
	}
	if name, why := hardware.DetectGPUModel(a.cfg.GPUDevicesFile); name != "" {
		a.cfg.GPUModel = name
		log.Infof("GPU model %q detected (--gpu-model overrides it)", name)
	} else {
		log.Warnf("GPU model not detected (%s): routers pool this replica's learned speeds with every replica of model %s on %s; on a host with GPUs of several models, set --gpu-model", why, a.cfg.Model, a.engine.Name())
	}
}

// refusalReason is the first line of the router's refusal, bounded and with
// control characters dropped, for the agent's log.
func refusalReason(body io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(body, 200))
	line, _, _ := strings.Cut(string(b), "\n")
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, strings.TrimSpace(line))
}

// warnTokenModel warns when the backend serves another model than the one
// the signed agent token names: the router refuses the agent until the
// token or the backend changes.
func (a *Agent) warnTokenModel() {
	if !a.cfg.SignedAgentTokens() {
		return
	}
	token, err := ReadAgentToken(a.cfg)
	if err != nil {
		return // the authentication reports it
	}
	if c, err := auth.PeekAgentClaims(token); err == nil && c.Model != a.cfg.Model {
		log.Warnf("the backend serves model %q but the agent token is for %q: the router will refuse this agent (set --model, or issue a token for this model)", a.cfg.Model, c.Model)
	}
}
