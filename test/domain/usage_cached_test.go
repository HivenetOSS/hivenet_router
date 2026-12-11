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
		{`{"input_tokens":20,"output_tokens":5,"cache_read_input_tokens":80}`, 80, true},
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

// TestUsageAnthropicPrompt: in the Anthropic shape (Anthropic API, vLLM
// /v1/messages since v0.24/v0.26) input_tokens excludes the prompt tokens read
// from or written to the cache, so the prompt is the sum of the three fields.
func TestUsageAnthropicPrompt(t *testing.T) {
	for _, tc := range []struct {
		name           string
		body           string
		prompt, cached int
	}{
		{"hit: 9,000 read, 992 written", `{"input_tokens":8,"output_tokens":50,"cache_read_input_tokens":9000,"cache_creation_input_tokens":992}`, 10000, 9000},
		{"fresh prompt fully written (input_tokens 0)", `{"input_tokens":0,"output_tokens":50,"cache_read_input_tokens":0,"cache_creation_input_tokens":10000}`, 10000, 0},
		{"no cache fields", `{"input_tokens":120,"output_tokens":5}`, 120, 0},
		{"OpenAI shape untouched", `{"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":64}}`, 100, 64},
	} {
		var u domain.Usage
		if err := json.Unmarshal([]byte(tc.body), &u); err != nil {
			t.Fatal(err)
		}
		if u.PromptTokens != tc.prompt || u.CachedTokens != tc.cached {
			t.Errorf("%s: prompt %d cached %d, want %d / %d", tc.name, u.PromptTokens, u.CachedTokens, tc.prompt, tc.cached)
		}
		if clamped := u.ClampCached(); clamped {
			t.Errorf("%s: cached count clamped, the Anthropic sum must contain it", tc.name)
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
