// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package grpc

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "hivenet_router/proto"
)

// An auth request without metadata must be refused, not crash the router.
func TestAuthenticateWithoutMetadataIsRefused(t *testing.T) {
	s := NewAuthServer(nil, nil, nil, nil)
	for _, req := range []*pb.AuthRequest{{}, {Credentials: "anything"}} {
		resp, err := s.Authenticate(context.Background(), req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.GetSuccess() {
			t.Fatal("a request without metadata must not succeed")
		}
	}
}

// A panic in a handler must become an Internal error instead of killing the process.
func TestRecoverUnaryTurnsPanicIntoError(t *testing.T) {
	info := &grpc.UnaryServerInfo{FullMethod: "/test/Panic"}
	_, err := recoverUnary(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("boom")
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("got %v, want codes.Internal", err)
	}
}

// An agent's country must be an ISO 3166-1 alpha-2 code; empty is allowed
// (served only to scope "all").
func TestValidateMetadataCountry(t *testing.T) {
	s := NewAuthServer(nil, nil, nil, nil)
	meta := func(cc string) *pb.AgentMetadata {
		return &pb.AgentMetadata{Model: "m", Version: "v", Engine: "vllm", Region: "r", Organization: "o", Country: cc}
	}
	for _, ok := range []string{"", "FR", "US"} {
		if err := s.validateMetadata(meta(ok)); err != nil {
			t.Errorf("country %q: %v", ok, err)
		}
	}
	for _, bad := range []string{"fr", "FRA", "F1"} {
		if err := s.validateMetadata(meta(bad)); err == nil {
			t.Errorf("country %q: accepted", bad)
		}
	}
}

// An agent's reserved_for must be a usable reservation name.
func TestValidateMetadataReservedFor(t *testing.T) {
	s := NewAuthServer(nil, nil, nil, nil)
	meta := func(r string) *pb.AgentMetadata {
		return &pb.AgentMetadata{Model: "m", Version: "v", Engine: "vllm", Region: "r", Organization: "o", ReservedFor: r}
	}
	if err := s.validateMetadata(meta("acme")); err != nil {
		t.Errorf("acme: %v", err)
	}
	if err := s.validateMetadata(meta("a b")); err == nil {
		t.Error("invalid reserved_for accepted")
	}
}

// Every metadata field an agent declares has a length limit: a session keeps
// the metadata for its whole life.
func TestValidateMetadataBoundsFields(t *testing.T) {
	s := NewAuthServer(nil, nil, nil, nil)
	ok := func() *pb.AgentMetadata {
		return &pb.AgentMetadata{Model: "m", Version: "v", Engine: "vllm", Region: "r", Organization: "o", Tags: []string{"production"}}
	}
	if err := s.validateMetadata(ok()); err != nil {
		t.Fatalf("valid metadata refused: %v", err)
	}
	long := strings.Repeat("x", 3<<20)
	for name, edit := range map[string]func(*pb.AgentMetadata){
		"model":        func(m *pb.AgentMetadata) { m.Model = long },
		"organization": func(m *pb.AgentMetadata) { m.Organization = "acme\nINFO forged line" },
	} {
		m := ok()
		edit(m)
		if err := s.validateMetadata(m); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	// Display-only fields and tags are cleaned and cut, never refused: an
	// agent that ran with them before the limits must still join.
	m := ok()
	m.LlmInfo = "line one\nline two\t" + long
	m.LlmPrettyName = strings.Repeat("é", 200)
	m.Tags = make([]string, 40)
	m.Tags[0] = "a\nb"
	if err := s.validateMetadata(m); err != nil {
		t.Fatalf("long display fields refused: %v", err)
	}
	if len(m.LlmInfo) != 1024 || strings.ContainsAny(m.LlmInfo, "\n\t") || !strings.HasPrefix(m.LlmInfo, "line one line two ") {
		t.Errorf("llm_info not cleaned: %d bytes, %q", len(m.LlmInfo), m.LlmInfo[:24])
	}
	if len(m.LlmPrettyName) > 128 || !utf8.ValidString(m.LlmPrettyName) {
		t.Errorf("llm_pretty_name: %d bytes, valid=%v", len(m.LlmPrettyName), utf8.ValidString(m.LlmPrettyName))
	}
	if len(m.Tags) != maxMetadataTags || m.Tags[0] != "a b" {
		t.Errorf("tags: %d, first %q", len(m.Tags), m.Tags[0])
	}
}
