// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package grpc

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"

	pb "hivenet_router/proto"
)

// connectTimeout bounds one connection attempt to a router, TLS handshake
// included. A router restarted in Kubernetes comes back at another address,
// and the agent may still resolve the old one, where nothing answers: with
// gRPC's default (20 s) it would stay without that router for as long. The
// next attempt resolves the name again.
const defaultConnectTimeout = 3 * time.Second

// connectTimeout is the limit in force, in nanoseconds (SetConnectTimeout).
var connectTimeout atomic.Int64

// SetConnectTimeout changes how long one connection attempt to a router may
// take (the default is 3 s). An agent that reaches its routers over a slow
// link, where TCP and TLS set-up take longer, would never connect with a
// limit below that. A value of 0 or less restores the default. Call it
// before the first connection.
func SetConnectTimeout(d time.Duration) {
	if d <= 0 {
		d = defaultConnectTimeout
	}
	connectTimeout.Store(int64(d))
}

func currentConnectTimeout() time.Duration {
	if d := connectTimeout.Load(); d > 0 {
		return time.Duration(d)
	}
	return defaultConnectTimeout
}

// Client wraps a gRPC connection to the router's AuthService
type Client struct {
	conn *grpc.ClientConn
	auth pb.AuthServiceClient
}

// NewClient creates a new gRPC client connection to the router.
// expectedServerKey is the ED25519 public key the router's TLS certificate must
// present — derived from the shared JWT secret via auth.DeriveGRPCCredentials.
// The connection is encrypted (TLS 1.3) and the server identity is pinned:
// a mismatched key (wrong JWT secret on either side, via env or --jwt-secret-file) causes an immediate error.
func NewClient(addr string, expectedServerKey ed25519.PublicKey) (*Client, error) {
	if len(expectedServerKey) == 0 {
		return nil, fmt.Errorf("expectedServerKey must not be empty — derive it from the shared JWT secret via auth.DeriveGRPCCredentials")
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		// InsecureSkipVerify disables hostname/chain validation only.
		// The actual identity check is performed by VerifyPeerCertificate below,
		// which pins the expected ED25519 public key derived from the shared secret.
		InsecureSkipVerify: true, //nolint:gosec
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return fmt.Errorf("gRPC server presented no certificate")
			}
			cert, err := x509.ParseCertificate(rawCerts[0])
			if err != nil {
				return fmt.Errorf("parse server certificate: %w", err)
			}
			serverKey, ok := cert.PublicKey.(ed25519.PublicKey)
			if !ok {
				return fmt.Errorf("gRPC server certificate has unexpected key type (expected ED25519)")
			}
			if !bytes.Equal(serverKey, expectedServerKey) {
				return fmt.Errorf("gRPC server key mismatch — check that router and agent use the same JWT secret (env or --jwt-secret-file)")
			}
			return nil
		},
	}

	return dial(addr, tlsCfg)
}

// NewClientCA creates a client that verifies the router's certificate
// against roots only (never the system's CAs), for routers serving a
// certificate from files (--grpc-tls-cert-file). serverName, when set, is
// the name the certificate must carry instead of the host of addr (for an
// address that is an IP).
func NewClientCA(addr string, roots *x509.CertPool, serverName string) (*Client, error) {
	if roots == nil {
		return nil, fmt.Errorf("no CA to verify the router's certificate")
	}
	return dial(addr, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    roots,
		ServerName: serverName,
	})
}

func dial(addr string, tlsCfg *tls.Config) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: currentConnectTimeout()}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create gRPC client: %w", err)
	}

	return &Client{
		conn: conn,
		auth: pb.NewAuthServiceClient(conn),
	}, nil
}

// Authenticate sends an authentication request to the router.
func (c *Client) Authenticate(ctx context.Context, credentials string, metadata *pb.AgentMetadata) (*pb.AuthResponse, error) {
	return c.auth.Authenticate(ctx, &pb.AuthRequest{
		Credentials: credentials,
		Metadata:    metadata,
	})
}

// AuthenticateWithTimeout is a convenience method that creates a context with timeout
func (c *Client) AuthenticateWithTimeout(credentials string, metadata *pb.AgentMetadata, timeout time.Duration) (*pb.AuthResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.Authenticate(ctx, credentials, metadata)
}

// Close closes the gRPC connection
func (c *Client) Close() error {
	return c.conn.Close()
}
