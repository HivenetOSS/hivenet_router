// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package diskkv_test holds black-box tests of the on-disk store.
package diskkv_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"hivenet_router/internal/diskkv"
)

// TestMain lets the test binary serve as the storage helper, as the router
// binary does: OpenRemote re-executes it with diskkv.HelperCommand.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == diskkv.HelperCommand {
		os.Exit(diskkv.RunHelper(os.Args[2:]))
	}
	os.Exit(m.Run())
}

// TestApply_TooLarge: an atomic batch over the engine's transaction limit is
// refused whole with ErrTooLarge, in process and through the helper process,
// and the store keeps working.
func TestApply_TooLarge(t *testing.T) {
	local, err := diskkv.OpenLocal(diskkv.LocalOptions{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	remote, err := diskkv.OpenRemote(diskkv.RemoteConfig{
		Name: "test", Path: t.TempDir(), Command: []string{os.Args[0], diskkv.HelperCommand}, Logf: t.Logf,
	})
	if err != nil {
		local.Close() //nolint:errcheck
		t.Fatal(err)
	}
	half := bytes.Repeat([]byte("x"), 512<<10)
	batch := make([]diskkv.Op, 0, 40)
	for i := range 40 {
		batch = append(batch, diskkv.Op{Key: fmt.Appendf(nil, "large:%02d", i), Value: half})
	}
	for name, s := range map[string]diskkv.Store{"local": local, "remote": remote} {
		t.Run(name, func(t *testing.T) {
			defer s.Close() //nolint:errcheck
			ctx := context.Background()
			if err := s.Apply(ctx, batch, true); !errors.Is(err, diskkv.ErrTooLarge) {
				t.Fatalf("Apply over the transaction limit = %v, want ErrTooLarge", err)
			}
			if n, err := s.Count(ctx, []byte("large:")); err != nil || n != 0 {
				t.Fatalf("a refused batch left %d keys, %v", n, err)
			}
			if err := s.Apply(ctx, batch[:1], true); err != nil {
				t.Fatalf("a small batch after a refused one: %v", err)
			}
		})
	}
}
