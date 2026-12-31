// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package tokenizer

import "testing"

func TestTokensForBytes(t *testing.T) {
	if got := TokensForBytes(19268, ColdStartTokensPerByte); got != 6022 {
		t.Fatalf("TokensForBytes(19268, cold) = %d, want 6022", got)
	}
	for _, n := range []int{0, -5} {
		if got := TokensForBytes(n, 0.5); got != 0 {
			t.Fatalf("TokensForBytes(%d) = %d, want 0", n, got)
		}
	}
}

func TestCompletionRatio(t *testing.T) {
	for _, tc := range []struct{ in, want float64 }{
		{0, ColdStartTokensPerByte},
		{-1, ColdStartTokensPerByte},
		{0.1, 0.25},
		{0.25, 0.25},
		{0.4, 0.4},
	} {
		if got := CompletionRatio(tc.in); got != tc.want {
			t.Fatalf("CompletionRatio(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
