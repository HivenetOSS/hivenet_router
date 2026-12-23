// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/config"
)

// CheckAgentAuth checks the agent's authentication settings at startup and
// returns what to warn about. With a signed agent token: no JWT secret (the
// agent must not hold it), a router CA, one source for the token; the
// replica, reservation and country are taken from the token when not set,
// and must be the token's when set (the router refuses any other value);
// the model must be the token's when set. Without one: a JWT secret.
func CheckAgentAuth(cfg *config.AgentConfig) (warnings []string, err error) {
	if cfg.PrefixHashKey != "" && len(cfg.PrefixHashKey) < 32 {
		return nil, fmt.Errorf("prefix-hash key too short (%d bytes): minimum 32", len(cfg.PrefixHashKey))
	}
	if !cfg.SignedAgentTokens() {
		if cfg.JWTSecret == "" {
			return nil, errors.New("JWT secret is required — set HIVENET_ROUTER_JWT_SECRET or use --jwt-secret-file, or use a signed agent token (--agent-token-file)")
		}
		if cfg.RouterCAFile != "" || cfg.RouterTLSServerName != "" {
			return nil, errors.New("--router-ca-file and --router-tls-server-name need a signed agent token: with the JWT secret the router's certificate is pinned from the secret")
		}
		return nil, nil
	}
	switch {
	case cfg.JWTSecret != "":
		return nil, errors.New("a signed agent token and the JWT secret (--jwt-secret-file or HIVENET_ROUTER_JWT_SECRET) are both set: with a signed token the agent must not hold the JWT secret; remove it")
	case cfg.AgentToken != "" && cfg.AgentTokenFile != "":
		return nil, errors.New("both --agent-token-file and HIVENET_AGENT_TOKEN are set: use one (the file, which can be renewed without a restart)")
	case cfg.RouterCAFile == "":
		return nil, errors.New("a signed agent token needs --router-ca-file (HIVENET_AGENT_ROUTER_CA_FILE): the CA the routers' gRPC certificates chain to")
	}
	if _, err := ReadRouterCA(cfg.RouterCAFile); err != nil {
		return nil, err
	}
	token, err := ReadAgentToken(cfg)
	if err != nil {
		return nil, err
	}
	c, err := auth.PeekAgentClaims(token)
	if err != nil {
		return nil, err
	}
	for _, f := range []struct {
		flag, claim string
		value       *string
		fill        bool
	}{
		{"--replica-id", c.Replica, &cfg.ReplicaID, true},
		{"--reserved-for", c.ReservedFor, &cfg.ReservedFor, true},
		{"--country", c.Country, &cfg.Country, true},
		{"--model", c.Model, &cfg.Model, false},
	} {
		switch {
		case *f.value == "" && f.fill:
			*f.value = f.claim
		case *f.value != "" && *f.value != f.claim:
			return nil, fmt.Errorf("%s %q differs from the agent token's %q: the router would refuse the agent", f.flag, *f.value, f.claim)
		}
	}
	if cfg.AgentTokenFile == "" {
		warnings = append(warnings, "agent token from HIVENET_AGENT_TOKEN: it cannot be renewed without a restart, and the agent stops authenticating when it expires; prefer --agent-token-file")
	}
	if cfg.PrefixHashKey == "" {
		warnings = append(warnings, "signed agent token without --prefix-hash-key-file: the agent reports no prompt prefixes, so prefix-aware routing does not use it")
	}
	return warnings, nil
}

// ReadAgentToken returns the agent's signed token: the content of
// AgentTokenFile when set (read at every call, so a renewed token is used
// without a restart), else AgentToken.
func ReadAgentToken(cfg *config.AgentConfig) (string, error) {
	if cfg.AgentTokenFile == "" {
		if cfg.AgentToken == "" {
			return "", errors.New("no agent token: set --agent-token-file or HIVENET_AGENT_TOKEN")
		}
		return cfg.AgentToken, nil
	}
	b, err := os.ReadFile(cfg.AgentTokenFile)
	if err != nil {
		return "", fmt.Errorf("agent token file: %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("agent token file %s is empty", cfg.AgentTokenFile)
	}
	return t, nil
}

// ReadRouterCA reads the CA certificates (PEM) the routers' gRPC
// certificates must chain to.
func ReadRouterCA(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, errors.New("no router CA: set --router-ca-file or HIVENET_AGENT_ROUTER_CA_FILE")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("router CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("router CA file %s: no PEM certificate", path)
	}
	return pool, nil
}
