// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package auth_test

import (
	"errors"
	"fmt"
	"testing"

	"hivenet_router/internal/auth"
)

func providerWithOwners(t *testing.T, n int) (*auth.DynamicKeyProvider, []string) {
	t.Helper()
	p := perOwnerProvider()
	var owners []string
	for i := 0; i < n; i++ {
		o := fmt.Sprintf("org-%04d", i)
		owners = append(owners, o)
		must(t, p.ReplaceOwner("rev_00000001", o, []auth.DynamicKeyEntry{persistEntry("k-"+o, o)}))
	}
	return p, owners
}

// A list that would remove every owner with keys, or more than 5 of them and
// more than 20%, is refused without force and removes nothing; removing a
// few owners at a time is never refused.
func TestReconcileOwners_RefusesLikelyWrongLists(t *testing.T) {
	cases := []struct {
		owners, keep int
		refused      bool
	}{
		{3, 2, false},       // one org deleted out of 3
		{3, 0, true},        // a wrong name: every owner would go
		{10, 6, false},      // 4 removed: not more than 5
		{10, 4, true},       // 6 removed and 60%
		{2000, 1970, false}, // 30 removed: under 20%
		{2000, 1, true},     // truncated list
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%d_keep_%d", c.owners, c.keep), func(t *testing.T) {
			p, owners := providerWithOwners(t, c.owners)
			list := append([]string(nil), owners[:c.keep]...)
			if c.keep == 0 {
				list = []string{"typo-org"}
			}
			removed, err := p.ReconcileOwners(list, false)
			var refused *auth.OwnerListRefusedError
			if c.refused {
				if !errors.As(err, &refused) || !errors.Is(err, auth.ErrOwnerListTooShort) {
					t.Fatalf("err %v, want a refusal", err)
				}
				if refused.Removing != c.owners-c.keep || refused.OwnersWithKeys != c.owners {
					t.Errorf("refusal says %d of %d", refused.Removing, refused.OwnersWithKeys)
				}
				if n := len(p.TenantIDs()); n != c.owners {
					t.Fatalf("a refused list removed owners: %d left of %d", n, c.owners)
				}
				// force applies it.
				removed, err = p.ReconcileOwners(list, true)
				if err != nil || len(removed) != c.owners-c.keep {
					t.Fatalf("forced: removed %d, err %v", len(removed), err)
				}
				return
			}
			if err != nil || len(removed) != c.owners-c.keep {
				t.Fatalf("removed %d, err %v; want %d removed", len(removed), err, c.owners-c.keep)
			}
		})
	}
}
