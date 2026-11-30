// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain_test

import (
	"encoding/json"
	"testing"

	"hivenet_router/internal/domain"
)

// Cached prompt tokens are read from the OpenAI shape (vLLM, SGLang) and the
// Anthropic one, and known only when reported; they never change what is
// serialized.
func TestUsageCachedTokens(t *testing.T) {
	for _, tc := range []struct {
		body   string
		cached int
		known  bool
	}{
		{`{"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":64}}`, 64, true},
		{`{"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":0}}`, 0, true},
		{`{"input_tokens":100,"output_tokens":5,"cache_read_input_tokens":80}`, 80, true},
		{`{"prompt_tokens":100,"completion_tokens":5}`, 0, false},
		{`{"prompt_tokens":100,"prompt_tokens_details":null}`, 0, false},
	} {
		var u domain.Usage
		if err := json.Unmarshal([]byte(tc.body), &u); err != nil {
			t.Fatal(err)
		}
		if u.CachedTokens != tc.cached || u.CachedKnown != tc.known {
			t.Errorf("%s: cached %d known %v", tc.body, u.CachedTokens, u.CachedKnown)
		}
		out, _ := json.Marshal(u)
		if string(out) != `{"prompt_tokens":`+jsonInt(u.PromptTokens)+`,"completion_tokens":`+jsonInt(u.CompletionTokens)+`,"total_tokens":`+jsonInt(u.TotalTokens)+`}` {
			t.Errorf("serialized usage changed: %s", out)
		}
	}
}

func jsonInt(n int) string { b, _ := json.Marshal(n); return string(b) }

// TestUsageClampCached: the cached prompt tokens billed are the engine's
// count bounded to the prompt it is part of; an out-of-range count is bounded
// and reported, and an unreported one is 0.
func TestUsageClampCached(t *testing.T) {
	for _, tc := range []struct {
		name          string
		usage         domain.Usage
		cached        int
		known, clamps bool
	}{
		{"within the prompt", domain.Usage{PromptTokens: 100, CachedTokens: 64, CachedKnown: true}, 64, true, false},
		{"the whole prompt", domain.Usage{PromptTokens: 100, CachedTokens: 100, CachedKnown: true}, 100, true, false},
		{"reported zero", domain.Usage{PromptTokens: 100, CachedKnown: true}, 0, true, false},
		{"above the prompt", domain.Usage{PromptTokens: 100, CachedTokens: 150, CachedKnown: true}, 100, true, true},
		{"negative", domain.Usage{PromptTokens: 100, CachedTokens: -3, CachedKnown: true}, 0, true, true},
		{"not reported", domain.Usage{PromptTokens: 100}, 0, false, false},
	} {
		u := tc.usage
		clamped := u.ClampCached()
		if u.CachedTokens != tc.cached || u.CachedKnown != tc.known || clamped != tc.clamps {
			t.Errorf("%s: cached %d known %v clamped %v, want %d %v %v", tc.name, u.CachedTokens, u.CachedKnown, clamped, tc.cached, tc.known, tc.clamps)
		}
		if u.PromptTokens != tc.usage.PromptTokens {
			t.Errorf("%s: prompt tokens changed to %d", tc.name, u.PromptTokens)
		}
	}
}
