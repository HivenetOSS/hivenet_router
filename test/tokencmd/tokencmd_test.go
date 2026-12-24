// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package tokencmd_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/tokencmd"
	"hivenet_router/test/testutil"
)

// TestTokenCreate: "token create" signs a token the router verifies with the
// public key, with the claims given; it refuses bad input and a public key
// given as the private one.
func TestTokenCreate(t *testing.T) {
	dir := t.TempDir()
	k := testutil.NewAgentSigningKey(t)
	priv := filepath.Join(dir, "signing.pem")
	if err := os.WriteFile(priv, k.PrivatePEM(t), 0o600); err != nil {
		t.Fatal(err)
	}
	keys := filepath.Join(dir, "keys.pem")
	testutil.WritePublicKeys(t, keys, k)
	v, err := auth.NewAgentTokenVerifier(keys, "pool-fr")
	if err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	code := tokencmd.Run([]string{"create", "--private-key", priv, "--sub", "acme-0", "--aud", "pool-fr", "--model", "m", "--reserved-for", "acme", "--country", "fr", "--ttl", "12h"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	c, err := v.Verify(strings.TrimSpace(out.String()))
	if err != nil {
		t.Fatal(err)
	}
	if c.Replica != "acme-0" || c.ReservedFor != "acme" || c.Country != "FR" || c.Model != "m" {
		t.Fatalf("claims %+v", c)
	}

	pub := filepath.Join(dir, "pub.pem")
	if err := os.WriteFile(pub, k.PublicPEM(t), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"no subcommand":    {},
		"unknown":          {"verify"},
		"no key":           {"create", "--sub", "a", "--aud", "p", "--model", "m"},
		"public key":       {"create", "--private-key", pub, "--sub", "a", "--aud", "p", "--model", "m"},
		"no model":         {"create", "--private-key", priv, "--sub", "a", "--aud", "p"},
		"no audience":      {"create", "--private-key", priv, "--sub", "a", "--model", "m"},
		"ttl over 25h":     {"create", "--private-key", priv, "--sub", "a", "--aud", "p", "--model", "m", "--ttl", "48h"},
		"bad country":      {"create", "--private-key", priv, "--sub", "a", "--aud", "p", "--model", "m", "--country", "FRA"},
		"missing key file": {"create", "--private-key", filepath.Join(dir, "none"), "--sub", "a", "--aud", "p", "--model", "m"},
	} {
		out.Reset()
		if code := tokencmd.Run(args, &out, &errOut); code == 0 || out.Len() != 0 {
			t.Errorf("%s: exit %d, output %q", name, code, out.String())
		}
	}
}
