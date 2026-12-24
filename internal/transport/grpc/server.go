// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package grpc

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/transport/p2p"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p/core/host"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	pb "hivenet_router/proto"
)

var log = logging.Logger("grpc")

// AuthServer implements the gRPC AuthService defined in the protobuf.
// It is responsible for authenticating agents and bootstrapping
// their connection to the router (session + libp2p info).
type AuthServer struct {
	pb.UnimplementedAuthServiceServer // Forward compatibility with proto changes

	cfg            *config.Config       // Global router configuration
	jwtValidator   *auth.JWTValidator   // Validates agent JWT credentials
	sessionManager *auth.SessionManager // Manages short-lived agent sessions
	p2pHost        host.Host            // Router's libp2p host

	siteRouters func() []*pb.SiteRouter // the site's live routers; nil = none

	// agentTokens, when set, verifies signed agent tokens instead of the
	// shared secret's JWTs, which are then refused. onRefused counts each
	// refusal by reason.
	agentTokens *auth.AgentTokenVerifier
	onRefused   func(reason string)
}

// SetAgentTokens makes the server accept only signed agent tokens, verified
// with v; onRefused (may be nil) is called with the reason of each refusal.
// Call before serving.
func (s *AuthServer) SetAgentTokens(v *auth.AgentTokenVerifier, onRefused func(reason string)) {
	s.agentTokens, s.onRefused = v, onRefused
}

// SetSiteRouters sets how the server lists the live routers of the site for
// the agents (see AuthResponse.site_routers). Call before serving.
func (s *AuthServer) SetSiteRouters(fn func() []*pb.SiteRouter) { s.siteRouters = fn }

// NewAuthServer creates a new authentication server
func NewAuthServer(
	cfg *config.Config,
	jwtValidator *auth.JWTValidator,
	sessionManager *auth.SessionManager,
	p2pHost host.Host,
) *AuthServer {
	return &AuthServer{
		cfg:            cfg,
		jwtValidator:   jwtValidator,
		sessionManager: sessionManager,
		p2pHost:        p2pHost,
	}
}

// Authenticate handles agent authentication requests over gRPC
// High-level flow:
// 1. Validate JWT credentials
// 2. Validate agent metadata
// 3. Create a session token
// 4. Return libp2p connection info and router configuration
func (s *AuthServer) Authenticate(ctx context.Context, req *pb.AuthRequest) (*pb.AuthResponse, error) {
	// Metadata is optional on the wire: a request without it must be refused
	// before anything reads its fields.
	if req.GetMetadata() == nil {
		return &pb.AuthResponse{Success: false, Message: "Invalid metadata: metadata is required"}, nil
	}
	log.Debugf("gRPC Auth: Request from agent (model: %s)", req.GetMetadata().GetModel())

	if s.agentTokens != nil {
		return s.authenticateSigned(req)
	}

	// Validate JWT Token (On success, this returns the agent's unique identity)
	agentID, err := s.jwtValidator.ValidateToken(req.Credentials)
	if err != nil {
		log.Errorf("JWT validation failed: %v", err)
		return &pb.AuthResponse{
			Success: false,
			Message: fmt.Sprintf("Authentication failed: %v", err),
		}, nil
	}
	log.Debugf("JWT validated for agent: %s", agentID)

	// Validate Metadata
	if err := s.validateMetadata(req.Metadata); err != nil {
		// Said on the router too: the agent only logs a failed authentication,
		// and an agent that ran before these limits would otherwise leave
		// the site without a word here.
		log.Warnf("gRPC Auth: agent %.80q refused: invalid metadata: %.200v", agentID, err)
		return &pb.AuthResponse{
			Success: false,
			Message: fmt.Sprintf("Invalid metadata: %v", err),
		}, nil
	}

	// Generate Session Token (This token will later be verified over the libp2p connection.)
	sessionToken := s.sessionManager.CreateSession(agentID, req.Metadata)
	log.Debugf("Session token issued to %.80q (to register within %v; the session then lasts %v)", agentID, auth.PendingSessionTTL, s.cfg.SessionTTL)

	return s.successResponse(sessionToken), nil
}

// successResponse is the answer to an authenticated agent:
//   - the session token
//   - the router's libp2p connection details
//   - the router's configuration parameters
func (s *AuthServer) successResponse(sessionToken string) *pb.AuthResponse {
	return &pb.AuthResponse{
		Success:      true,
		Message:      "Authentication successful",
		SessionToken: sessionToken,

		// libp2p bootstrap info used by the agent to connect back to the router
		Libp2PInfo: &pb.LibP2PInfo{
			PeerId:    s.p2pHost.ID().String(),
			Addresses: p2p.GetAddressesWithPeerID(s.p2pHost),
			Protocol:  s.cfg.ProtocolID,
		},

		// The other routers of the site, so the agent connects to every one.
		SiteRouters: s.listSiteRouters(),

		// Router-side configuration hints for the agent
		Config: &pb.RouterConfig{
			HeartbeatInterval: int32(s.cfg.HeartbeatInterval.Seconds()),
			MaxRequestSize:    10 * 1024 * 1024,
			SessionTtl:        int32(s.cfg.SessionTTL.Seconds()),
		},
	}
}

// authenticateSigned authenticates an agent with a signed agent token: the
// token must verify, and the model, reservation and country the agent
// declares must be the token's. The session lasts no longer than the token.
func (s *AuthServer) authenticateSigned(req *pb.AuthRequest) (*pb.AuthResponse, error) {
	fail := func(reason string, err error) (*pb.AuthResponse, error) {
		if s.onRefused != nil {
			s.onRefused(reason)
		}
		log.Warnf("gRPC Auth: agent refused (%s): %v", reason, err)
		return &pb.AuthResponse{Success: false, Message: fmt.Sprintf("Authentication failed: %v", err)}, nil
	}
	claims, err := s.agentTokens.Verify(req.Credentials)
	if err != nil {
		return fail(auth.RefusalReason(err), err)
	}
	if err := s.validateMetadata(req.Metadata); err != nil {
		if s.onRefused != nil {
			s.onRefused(auth.RefusedMetadata)
		}
		log.Warnf("gRPC Auth: replica %s refused (%s): %v", claims.Replica, auth.RefusedMetadata, err)
		return &pb.AuthResponse{Success: false, Message: fmt.Sprintf("Invalid metadata: %v", err)}, nil
	}
	m := req.Metadata
	if err := claims.MatchDeclared(m.Model, m.ReservedFor, m.Country); err != nil {
		return fail(auth.RefusalReason(err), fmt.Errorf("replica %s: %w", claims.Replica, err))
	}
	sessionToken, ttl, err := s.sessionManager.CreateSignedSession(claims.Replica, m, auth.SignedSession{
		Replica: claims.Replica, KeyID: claims.KeyID, Expires: claims.Expires,
	})
	if err != nil {
		return fail(auth.RefusedRevoked, fmt.Errorf("replica %s: %w", claims.Replica, err))
	}
	log.Debugf("gRPC Auth: replica %s authenticated (key %s, session %v)", claims.Replica, claims.KeyID, ttl.Round(time.Second))
	resp := s.successResponse(sessionToken)
	resp.Config.SessionTtl = int32(ttl / time.Second)
	return resp, nil
}

// validateMetadata ensures required fields are present and valid
func (s *AuthServer) validateMetadata(meta *pb.AgentMetadata) error {
	if meta == nil {
		return fmt.Errorf("metadata is required")
	}
	if meta.Model == "" {
		return fmt.Errorf("model is required")
	}
	if meta.Capacity < 0 {
		return fmt.Errorf("capacity must not be negative")
	}
	if meta.Version == "" {
		return fmt.Errorf("version is required")
	}
	if meta.Engine == "" {
		return fmt.Errorf("engine is required")
	}
	if meta.Region == "" {
		return fmt.Errorf("region is required")
	}
	if meta.Organization == "" {
		return fmt.Errorf("organization is required")
	}
	if meta.Country != "" && !domain.ValidCountry(meta.Country) {
		return fmt.Errorf("country %q must be an upper-case ISO 3166-1 alpha-2 code such as FR", meta.Country)
	}
	if meta.ReservedFor != "" && !domain.ValidReservation(meta.ReservedFor) {
		return fmt.Errorf("reserved_for %q must be 1-64 letters, digits, '.', '_' or '-'", meta.ReservedFor)
	}
	for _, f := range []struct {
		name string
		v    string
		max  int
	}{
		{"model", meta.Model, 256}, {"version", meta.Version, 128}, {"engine", meta.Engine, 64},
		{"region", meta.Region, 128}, {"organization", meta.Organization, 128}, {"machine", meta.Machine, 256},
		{"capability", meta.Capability, 32}, {"gpu_model", meta.GpuModel, 64},
	} {
		if len(f.v) > f.max {
			return fmt.Errorf("%s is %d bytes, more than %d", f.name, len(f.v), f.max)
		}
		if strings.ContainsFunc(f.v, isControl) {
			return fmt.Errorf("%s contains a control character", f.name)
		}
	}
	// Display-only fields and tags are cleaned, never refused: an agent
	// that ran with a long or multi-line description before these limits
	// must still join after the router is upgraded.
	meta.LlmPrettyName = cleanDisplay(meta.LlmPrettyName, 128)
	meta.LlmInfo = cleanDisplay(meta.LlmInfo, 1024)
	// Tags are not display-only: routing policies match on them. An agent
	// with too many or too long tags still joins, but a tag that is dropped
	// or changed no longer matches its policy, so say it.
	dropped, changed := 0, 0
	if len(meta.Tags) > maxMetadataTags {
		dropped = len(meta.Tags) - maxMetadataTags
		meta.Tags = meta.Tags[:maxMetadataTags]
	}
	for i, t := range meta.Tags {
		if c := cleanDisplay(t, maxMetadataTagBytes); c != t {
			meta.Tags[i] = c
			changed++
		}
	}
	if dropped > 0 || changed > 0 {
		log.Warnf("agent metadata (model %q): %d tag(s) dropped (more than %d) and %d cut to %d bytes or cleaned of control characters; a routing policy that matches on one of them no longer matches this agent",
			meta.Model, dropped, maxMetadataTags, changed, maxMetadataTagBytes)
	}
	return nil
}

// cleanDisplay replaces control characters with a space and cuts s to at
// most max bytes, on a character boundary.
func cleanDisplay(s string, max int) string {
	if strings.ContainsFunc(s, isControl) {
		s = strings.Map(func(r rune) rune {
			if isControl(r) {
				return ' '
			}
			return r
		}, s)
	}
	if len(s) > max {
		s = s[:max]
		for len(s) > 0 && !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	return s
}

// maxMetadataTags bounds the tags an agent declares, maxMetadataTagBytes
// the length of each.
const (
	maxMetadataTags     = 32
	maxMetadataTagBytes = 64
)

// maxAuthRequestBytes bounds one gRPC message (an authentication request
// with its metadata); a real one is well under a kilobyte.
const maxAuthRequestBytes = 64 << 10

func isControl(r rune) bool { return unicode.IsControl(r) }

// StartServer starts the gRPC server with TLS enabled. getCert returns the
// certificate to serve: one derived from the JWT secret
// (DeriveGRPCCredentials), or one read from files and reloaded when it is
// renewed.
func StartServer(port string, authServer *AuthServer, getCert func(*tls.ClientHelloInfo) (*tls.Certificate, error)) error {
	log.Infof("gRPC Auth server starting on %s (TLS)", port)

	lis, err := net.Listen("tcp", port)
	if err != nil {
		return fmt.Errorf("failed to listen on gRPC port: %w", err)
	}

	tlsCfg := &tls.Config{
		GetCertificate: getCert,
		MinVersion:     tls.VersionTLS13,
	}
	grpcServer := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.MaxRecvMsgSize(maxAuthRequestBytes),
		grpc.UnaryInterceptor(recoverUnary),
	)
	pb.RegisterAuthServiceServer(grpcServer, authServer)

	log.Info("gRPC Auth server ready")
	return grpcServer.Serve(lis)
}

// recoverUnary turns a panic in a unary handler into an Internal error.
// grpc-go does not recover handler panics itself, so without this a single bad
// request would take down the whole router process.
func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if p := recover(); p != nil {
			log.Errorf("gRPC %s: recovered from panic: %v", info.FullMethod, p)
			resp, err = nil, status.Error(codes.Internal, "internal error")
		}
	}()
	return handler(ctx, req)
}

func (s *AuthServer) listSiteRouters() []*pb.SiteRouter {
	if s.siteRouters == nil {
		return nil
	}
	return s.siteRouters()
}
