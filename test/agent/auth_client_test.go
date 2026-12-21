// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent_test

import (
	"net"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/auth"
	rpc "hivenet_router/internal/transport/grpc"
	pb "hivenet_router/proto"
)

// TestAuthClient_GivesUpOnASilentAddress: an address where nothing answers
// (a restarted router's old one) must not hold the agent for gRPC's default
// 20 s.
func TestAuthClient_GivesUpOnASilentAddress(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0") // accepts, never speaks TLS
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	_, key, err := auth.DeriveGRPCCredentials([]byte(strings.Repeat("s", 40)))
	if err != nil {
		t.Fatal(err)
	}
	c, err := rpc.NewClient(ln.Addr().String(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	start := time.Now()
	if _, err := c.AuthenticateWithTimeout("token", &pb.AgentMetadata{}, 30*time.Second); err == nil {
		t.Fatal("authenticated against a silent address")
	}
	if d := time.Since(start); d > 8*time.Second {
		t.Fatalf("gave up after %v, want about 3 s", d)
	}
}
