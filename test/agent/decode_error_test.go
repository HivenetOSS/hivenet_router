// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	p2phttp "github.com/libp2p/go-libp2p/p2p/http"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	pb "hivenet_router/proto"
)

const (
	stubJWTSecret         = "test-secret-that-is-long-enough-for-hs256"
	stubRouterProtocol    = "/hivenet_router/router/1.0.0"
	stubInferenceProtocol = "/hivenet_router/inference/1.0.0"
)

// stubRouter is the least an agent needs of a router: it authenticates any
// agent over gRPC and accepts every call on the router protocol. Unlike the
// real one it forwards a request without checking it, so a test can send the
// agent what the router would have refused.
type stubRouter struct {
	pb.UnimplementedAuthServiceServer
	node host.Host
}

func (s *stubRouter) Authenticate(context.Context, *pb.AuthRequest) (*pb.AuthResponse, error) {
	var addrs []string
	for _, a := range s.node.Addrs() {
		addrs = append(addrs, a.String())
	}
	return &pb.AuthResponse{
		Success: true, SessionToken: "session-token",
		Libp2PInfo: &pb.LibP2PInfo{PeerId: s.node.ID().String(), Addresses: addrs},
		Config:     &pb.RouterConfig{HeartbeatInterval: 5, RequestTimeout: 30},
	}, nil
}

// connectAgent runs an agent against a stub router and returns the client
// the router would forward requests with.
func connectAgent(t *testing.T) http.Client {
	t.Helper()
	node, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Close() }) //nolint:errcheck
	registered := make(chan peer.ID, 16)
	routerHTTP := &p2phttp.Host{StreamHost: node}
	routerHTTP.SetPeerMetadata(node.ID(), p2phttp.PeerMeta{})
	routerHTTP.SetHTTPHandler(stubRouterProtocol, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/register") {
			select {
			case registered <- p2phttp.ClientPeerID(r):
			default:
			}
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "{}") //nolint:errcheck
	}))
	go routerHTTP.Serve()                    //nolint:errcheck
	t.Cleanup(func() { routerHTTP.Close() }) //nolint:errcheck

	cert, _, err := auth.DeriveGRPCCredentials([]byte(stubJWTSecret))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})))
	pb.RegisterAuthServiceServer(gs, &stubRouter{node: node})
	go gs.Serve(ln) //nolint:errcheck
	t.Cleanup(gs.Stop)

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"object":"list","data":[{"id":"m"}]}`) //nolint:errcheck
	}))
	t.Cleanup(backend.Close)
	cfg := config.DefaultAgentConfig()
	cfg.JWTSecret, cfg.Model, cfg.Engine = stubJWTSecret, "m", "custom"
	cfg.BackendURL, cfg.HealthURL = backend.URL, backend.URL+"/health"
	cfg.RouterGRPCAddr = ln.Addr().String()
	cfg.IdentityPath = filepath.Join(t.TempDir(), "agent.key")
	a := agent.NewAgent(cfg, &agent.CustomEngine{HealthURL: cfg.HealthURL})
	go a.Run() //nolint:errcheck
	t.Cleanup(a.Stop)

	select {
	case id := <-registered:
		client, err := routerHTTP.NamespacedClient(stubInferenceProtocol, peer.AddrInfo{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return client
	case <-time.After(20 * time.Second):
		t.Fatal("the agent did not register")
	}
	return http.Client{}
}

// TestChat_DecodeErrorQuotesNothing: a chat body the agent cannot decode gets
// a router-sourced 400 that names the field and the JSON types, and neither
// it nor the span quotes the client's value (encoding/json's own message
// would: "cannot unmarshal number 2718.281828459 into ...").
func TestChat_DecodeErrorQuotesNothing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		tp.Shutdown(context.Background()) //nolint:errcheck
	})
	client := connectAgent(t)
	for body, want := range map[string]string{
		`{"model":"m","max_tokens":2718.281828459,"messages":[{"role":"user","content":"hi"}]}`: "field max_tokens: expected an integer, got a number",
		`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":2718.281828459}`:     "field stream: expected a boolean, got a number",
	} {
		resp, err := client.Post("/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close() //nolint:errcheck
		if got := string(b); resp.StatusCode != http.StatusBadRequest || !strings.Contains(got, want) || strings.Contains(got, "2718") {
			t.Errorf("%s: HTTP %d %s, want 400 with %q and no value", body, resp.StatusCode, got, want)
		}
	}
	// The handler ends its span after the answer is sent.
	chat := 0
	for deadline := time.Now().Add(5 * time.Second); chat < 2 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		chat = 0
		for _, s := range rec.Ended() {
			if s.Name() == "chat_completion" {
				chat++
			}
		}
	}
	if chat < 2 {
		t.Fatalf("%d chat spans, want 2; the check would prove nothing", chat)
	}
	for _, s := range rec.Ended() {
		texts := []string{s.Status().Description}
		for _, ev := range s.Events() {
			for _, kv := range ev.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}
		for _, x := range texts {
			if strings.Contains(x, "2718") {
				t.Errorf("span %q carries the client's value: %s", s.Name(), x)
			}
		}
	}
}
