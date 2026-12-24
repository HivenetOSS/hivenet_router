// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package tokencmd is the router's "token" command: "token create" signs a
// signed agent token with an Ed25519 private key, for setups that sign
// tokens by hand (Docker, Compose, a plain binary). An orchestrator that
// keeps the key in a secret store signs the same claims itself.
package tokencmd

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"hivenet_router/internal/auth"
)

const usage = `usage: hivenet-router token create --private-key FILE --sub REPLICA --aud POOL --model MODEL [--reserved-for NAME] [--country CC] [--ttl 24h]

Signs a signed agent token and writes it to stdout. The private key is an
Ed25519 key in PEM (openssl genpkey -algorithm ed25519 -out agent-signing.pem);
routers verify the token with its public key
(openssl pkey -in agent-signing.pem -pubout), given with
--agent-token-public-keys-file.
`

// Run runs "token <args>" and returns the exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	return run(args, stdout, stderr, time.Now)
}

func run(args []string, stdout, stderr io.Writer, now func() time.Time) int {
	if len(args) == 0 || args[0] != "create" {
		fmt.Fprint(stderr, usage) //nolint:errcheck
		return 2
	}
	fs := flag.NewFlagSet("token create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	keyFile := fs.String("private-key", "", "Ed25519 private key (PEM, PKCS#8)")
	sub := fs.String("sub", "", "Replica ID the token is issued for: the agent must register with this --replica-id")
	aud := fs.String("aud", "", "Router pool the token is valid on: the routers' --agent-token-audience")
	model := fs.String("model", "", "Model the replica serves")
	reservedFor := fs.String("reserved-for", "", "Reservation of a dedicated replica (empty: shared)")
	country := fs.String("country", "", "ISO 3166-1 alpha-2 country the replica runs in (empty: none)")
	ttl := fs.Duration("ttl", 24*time.Hour, fmt.Sprintf("Lifetime, %v to %v; renew the token before half of it has passed", auth.MinAgentTokenRemaining, auth.MaxAgentTokenLifetime))
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if *keyFile == "" {
		fmt.Fprint(stderr, "token create: --private-key is required\n\n"+usage) //nolint:errcheck
		return 2
	}
	raw, err := os.ReadFile(*keyFile)
	if err != nil {
		fmt.Fprintf(stderr, "token create: %v\n", err) //nolint:errcheck
		return 1
	}
	key, err := auth.ParseAgentPrivateKey(raw)
	if err != nil {
		fmt.Fprintf(stderr, "token create: %s: %v\n", *keyFile, err) //nolint:errcheck
		return 1
	}
	tok, err := auth.CreateAgentToken(auth.AgentTokenRequest{
		Replica:     strings.TrimSpace(*sub),
		Audience:    strings.TrimSpace(*aud),
		Model:       strings.TrimSpace(*model),
		ReservedFor: strings.TrimSpace(*reservedFor),
		Country:     strings.ToUpper(strings.TrimSpace(*country)),
		TTL:         *ttl,
	}, key, now())
	if err != nil {
		fmt.Fprintf(stderr, "token create: %v\n", err) //nolint:errcheck
		return 1
	}
	fmt.Fprintln(stdout, tok) //nolint:errcheck
	return 0
}
