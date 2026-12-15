// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// startCacheReportBackend serves the stub model on both dialects and reports,
// for each request, the usage named by the "case:<name>" marker in its
// prompt: the prompt tokens (always 100), and the cached prompt tokens in the
// dialect's own field, or none.
func startCacheReportBackend(t *testing.T) *httptest.Server {
	t.Helper()
	// The cached-token fragment of each case, OpenAI and Anthropic shape.
	openaiDetails := map[string]string{
		"cached": `,"prompt_tokens_details":{"cached_tokens":64}`,
		"none":   ``,
		"over":   `,"prompt_tokens_details":{"cached_tokens":150}`,
		"fresh":  `,"prompt_tokens_details":{"cached_tokens":0}`,
	}
	// The /v1/messages usage as vLLM (v0.24+) and Anthropic report it:
	// input_tokens EXCLUDES the prompt tokens read from or written to the
	// cache, so the whole prompt (100) = input + cache_read + cache_creation.
	anthropicUsage := map[string]string{
		"cached": `"input_tokens":12,"cache_read_input_tokens":80,"cache_creation_input_tokens":8`,
		"none":   `"input_tokens":100`,
		"fresh":  `"input_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":100`,
	}
	caseOf := func(body []byte) string {
		s := string(body)
		for name := range openaiDetails {
			if strings.Contains(s, "case:"+name) {
				return name
			}
		}
		return "none"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"object":"list","data":[{"id":%q,"object":"model"}]}`, stubModel)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		usage := `{"prompt_tokens":100,"completion_tokens":5,"total_tokens":105` + openaiDetails[caseOf(body)] + `}`
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\n", stubModel)
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n", stubModel)
			// The final usage chunk (stream_options.include_usage): no choices.
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[],\"usage\":%s}\n\n", stubModel, usage)
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"c","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":%s}`, stubModel, usage)
	})
	mux.HandleFunc("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		usage := anthropicUsage[caseOf(body)]
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"type\":\"message\",\"role\":\"assistant\",\"model\":%q,\"usage\":{%s,\"output_tokens\":1}}}\n\n", stubModel, usage)
			fmt.Fprint(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n")
			// vLLM repeats the input fields on message_delta (continuous usage).
			fmt.Fprintf(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{%s,\"output_tokens\":5}}\n\n", usage)
			fmt.Fprint(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"m","type":"message","role":"assistant","model":%q,"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{%s,"output_tokens":5}}`, stubModel, usage)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// TestCachedInput_AuditAndMetric: the audit line of each request carries the
// prompt tokens the engine reported serving from its prefix cache
// (cached_input_tokens, cached_source "exact"), streamed or not, on both
// dialects; a response without a cache report bills its whole input (0,
// "unknown"); a cached count above the prompt is bounded to it and counted.
// hivenet_tenant_cached_input_tokens_total adds up the same counts.
func TestCachedInput_AuditAndMetric(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const key = "sk-cached-input"
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: writeAuthYAML(testKey{Token: key, Owner: "tenant-cache", Name: "c"}), AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startCacheReportBackend(t).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, key, stubModel) })
	metricsURL := "http://127.0.0.1" + rcfg.MetricsPort + "/metrics"

	cases := []struct {
		name, path, kase string
		stream           bool
		cached           float64
		source           string
	}{
		{"openai non-stream, cached_tokens", "/v1/chat/completions", "cached", false, 64, "exact"},
		{"openai stream, final usage chunk", "/v1/chat/completions", "cached", true, 64, "exact"},
		{"openai non-stream, no cache report", "/v1/chat/completions", "none", false, 0, "unknown"},
		{"openai stream, no cache report", "/v1/chat/completions", "none", true, 0, "unknown"},
		{"openai non-stream, cached above the prompt", "/v1/chat/completions", "over", false, 100, "exact"},
		{"anthropic non-stream, cache read and write excluded from input_tokens", "/v1/messages", "cached", false, 80, "exact"},
		{"anthropic stream, cache read and write excluded from input_tokens", "/v1/messages", "cached", true, 80, "exact"},
		{"anthropic non-stream, fresh prompt written to the cache (input_tokens 0)", "/v1/messages", "fresh", false, 0, "exact"},
		{"anthropic stream, fresh prompt written to the cache (input_tokens 0)", "/v1/messages", "fresh", true, 0, "exact"},
		{"anthropic non-stream, no cache report", "/v1/messages", "none", false, 0, "unknown"},
		{"anthropic stream, no cache report", "/v1/messages", "none", true, 0, "unknown"},
	}
	ids := make([]string, len(cases))
	var wantSum float64
	for i, tc := range cases {
		body := fmt.Sprintf(`{"model":%q,"max_tokens":16,"stream":%t,"messages":[{"role":"user","content":"case:%s"}]}`, stubModel, tc.stream, tc.kase)
		code, id := postFull(t, base, key, tc.path, body)
		if code != http.StatusOK || id == "" {
			t.Fatalf("%s: status %d request ID %q", tc.name, code, id)
		}
		ids[i] = id
		wantSum += tc.cached
	}
	waitFor(t, 5*time.Second, "audit lines written", func() bool {
		lines := auditLines(t)
		for _, id := range ids {
			if lines[id] == nil {
				return false
			}
		}
		return true
	})
	lines := auditLines(t)
	for i, tc := range cases {
		line := lines[ids[i]]
		if line["input_tokens"] != float64(100) {
			t.Errorf("%s: input_tokens %v, want the engine's 100", tc.name, line["input_tokens"])
		}
		if line["cached_input_tokens"] != tc.cached {
			t.Errorf("%s: cached_input_tokens %v, want %v", tc.name, line["cached_input_tokens"], tc.cached)
		}
		if line["cached_source"] != tc.source {
			t.Errorf("%s: cached_source %v, want %q", tc.name, line["cached_source"], tc.source)
		}
	}

	// The metric is recorded after the stream drains: wait for the total.
	var sum map[string]float64
	waitFor(t, 5*time.Second, "the cached input counter to add up", func() bool {
		sum, _ = tenantSeries(t, metricsURL, "hivenet_tenant_cached_input_tokens_total")
		return sum["tenant-cache"] >= wantSum
	})
	if sum["tenant-cache"] != wantSum {
		t.Errorf("hivenet_tenant_cached_input_tokens_total for tenant-cache = %v, want %v", sum["tenant-cache"], wantSum)
	}
	clamped, _ := tenantSeries(t, metricsURL, "hivenet_cached_input_clamped_total")
	if clamped[""] != 1 {
		t.Errorf("hivenet_cached_input_clamped_total = %v, want 1 (the one OpenAI count above the prompt)", clamped[""])
	}
}

// TestCachedInput_MessagesSettleDailyBudgetOnWholePrompt: a /v1/messages
// request whose prompt was read from or written to the cache settles the
// key's daily budget at the whole prompt (input_tokens + cache_read +
// cache_creation = 100) plus its output (5), as a chat completion does with
// prompt_tokens. Before, the router took input_tokens alone as the prompt and
// settled 12 + 5 for a cache hit and 0 + 5 for a fresh prompt.
func TestCachedInput_MessagesSettleDailyBudgetOnWholePrompt(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const key = "sk-cached-daily"
	auth := writeAuthYAML(testKey{Token: key, Owner: "tenant-cache-daily", Name: "d", RPM: 100, TPD: 100_000})
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey})
	startAgentWith(t, rcfg, startCacheReportBackend(t).URL, filepath.Join(t.TempDir(), "agent.key"), nil)
	waitFor(t, 30*time.Second, "agent registered and healthy", func() bool { return modelHealthyAs(base, key, stubModel) })

	for i, tc := range []struct {
		kase string
		want int
	}{
		{"cached", 100_000 - 105},
		{"fresh", 100_000 - 210},
	} {
		body := fmt.Sprintf(`{"model":%q,"max_tokens":16,"messages":[{"role":"user","content":"case:%s"}]}`, stubModel, tc.kase)
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/messages", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		got, _ := strconv.Atoi(resp.Header.Get("X-RateLimit-Remaining-Tokens"))
		if resp.StatusCode != http.StatusOK || got != tc.want {
			t.Errorf("request %d (%s): status %d, %d tokens left, want 200 and %d", i+1, tc.kase, resp.StatusCode, got, tc.want)
		}
	}
}
