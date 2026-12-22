// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/config"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/router"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// errCanary is the prompt the error tests send; the echo backend puts it in
// its error bodies, as engines often do.
const errCanary = "canary-echoed-prompt-3b7e1d"

// startEchoErrorBackend answers like an engine that echoes the input in its
// error bodies: a prompt containing "status-NNN" gets HTTP NNN with the
// prompt in the body, as JSON for a 400 and a 500, as plain text for a 502.
// "shape-anthropic" answers in vLLM's Anthropic-shaped error
// ({"type":"error","error":{...}}), and "shape-code" in an OpenAI-shaped
// error with a string code the router knows (context_length_exceeded): both
// nest the message where the router's own error envelope has it.
// "midstream" answers 200 with a stream that carries the prompt in a delta,
// then fails with an error event that echoes it (OpenAI: a data line with
// an error object; Anthropic: event: error). Every request body it gets is
// kept in seen.
func startEchoErrorBackend(t *testing.T, seen *echoLog, models ...string) *httptest.Server {
	t.Helper()
	status := regexp.MustCompile(`status-(\d{3})`)
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		data := make([]string, len(models))
		for i, m := range models {
			data[i] = fmt.Sprintf(`{"id":%q,"object":"model"}`, m)
		}
		fmt.Fprintf(w, `{"object":"list","data":[%s]}`, strings.Join(data, ","))
	})
	fail := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen.add(string(body))
		m := status.FindSubmatch(body)
		if m == nil {
			w.WriteHeader(http.StatusTeapot)
			return
		}
		code := 0
		fmt.Sscan(string(m[1]), &code) //nolint:errcheck
		prompt := string(body)
		quoted, _ := json.Marshal("bad input: " + prompt)
		if strings.Contains(prompt, "midstream") {
			w.Header().Set("Content-Type", "text/event-stream")
			if r.URL.Path == "/v1/messages" {
				fmt.Fprintf(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":%s}}\n\n", quoted)
				fmt.Fprintf(w, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":%s}}\n\n", quoted)
				return
			}
			fmt.Fprintf(w, "data: {\"id\":\"x\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":%s},\"finish_reason\":null}]}\n\n", quoted)
			fmt.Fprintf(w, "data: {\"error\":{\"message\":%s,\"type\":\"BadRequestError\"}}\n\n", quoted)
			return
		}
		if code == http.StatusBadGateway {
			w.WriteHeader(code)
			fmt.Fprintf(w, "upstream failed on input: %s", prompt)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		switch {
		case strings.Contains(prompt, "shape-anthropic"):
			fmt.Fprintf(w, `{"type":"error","error":{"type":"api_error","message":%s}}`, quoted)
		case strings.Contains(prompt, "shape-code"):
			fmt.Fprintf(w, `{"error":{"code":"context_length_exceeded","message":%s}}`, quoted)
		default:
			fmt.Fprintf(w, `{"object":"error","message":%s,"type":"BadRequestError"}`, quoted)
		}
	}
	for _, p := range []string{"/v1/chat/completions", "/v1/messages", "/v1/messages/count_tokens", "/v1/embeddings", "/v1/rerank"} {
		mux.HandleFunc(p, fail)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// echoLog is what the echo backend received.
type echoLog struct {
	mu     sync.Mutex
	bodies []string
}

func (l *echoLog) add(b string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bodies = append(l.bodies, b)
}

func (l *echoLog) received(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, b := range l.bodies {
		if strings.Contains(b, s) {
			return true
		}
	}
	return false
}

// sendEchoedErrors sends, as tenant-a, requests the echo backend answers with
// the prompt in an error body: retried 5xx (500 and 502) on chat, streaming
// chat and /v1/messages, a 500 on embeddings and rerank, a 400 on chat,
// rerank and count_tokens, and a stream on chat and /v1/messages that fails
// midway with an error event. Each request reached the backend (its prompt is
// tagged, and seen must have the tag), and each 4xx brought the client the
// backend's message. It returns the bodies the client got.
func sendEchoedErrors(t *testing.T, base string, seen *echoLog) []string {
	t.Helper()
	chat := func(code int, stream bool) string {
		return fmt.Sprintf(`{"model":"chat-echo","stream":%v,"messages":[{"role":"user","content":"%s status-%d"}],"max_tokens":5}`, stream, errCanary, code)
	}
	calls := []struct{ path, body string }{
		{"/v1/chat/completions", chat(500, false)},
		{"/v1/chat/completions", chat(502, false)},
		{"/v1/chat/completions", chat(500, true)},
		{"/v1/chat/completions", chat(502, true)},
		{"/v1/chat/completions", chat(400, false)},
		{"/v1/messages", fmt.Sprintf(`{"model":"chat-echo","max_tokens":5,"messages":[{"role":"user","content":"%s status-500"}]}`, errCanary)},
		{"/v1/messages", fmt.Sprintf(`{"model":"chat-echo","max_tokens":5,"messages":[{"role":"user","content":"%s status-502"}]}`, errCanary)},
		{"/v1/embeddings", fmt.Sprintf(`{"model":"embed-echo","input":"%s status-500"}`, errCanary)},
		{"/v1/rerank", fmt.Sprintf(`{"model":"rerank-echo","query":"%s status-500","documents":["d"]}`, errCanary)},
		{"/v1/rerank", fmt.Sprintf(`{"model":"rerank-echo","query":"%s status-400","documents":["d"]}`, errCanary)},
		{"/v1/messages/count_tokens", fmt.Sprintf(`{"model":"chat-echo","messages":[{"role":"user","content":"%s status-400"}]}`, errCanary)},
		// Error bodies nesting the message as the router's envelope does:
		// retried (500) and not (a known code), on messages and embeddings.
		{"/v1/messages", fmt.Sprintf(`{"model":"chat-echo","max_tokens":5,"messages":[{"role":"user","content":"%s status-500 shape-anthropic"}]}`, errCanary)},
		{"/v1/messages", fmt.Sprintf(`{"model":"chat-echo","max_tokens":5,"messages":[{"role":"user","content":"%s status-400 shape-code"}]}`, errCanary)},
		{"/v1/embeddings", fmt.Sprintf(`{"model":"embed-echo","input":"%s status-500 shape-code"}`, errCanary)},
		{"/v1/chat/completions", fmt.Sprintf(`{"model":"chat-echo","messages":[{"role":"user","content":"%s status-400 shape-code"}],"max_tokens":5}`, errCanary)},
		// A stream that fails after it started: the prompt in a delta and
		// in the error event, on chat and on /v1/messages.
		{"/v1/chat/completions", fmt.Sprintf(`{"model":"chat-echo","stream":true,"messages":[{"role":"user","content":"%s status-200 midstream"}],"max_tokens":5}`, errCanary)},
		{"/v1/messages", fmt.Sprintf(`{"model":"chat-echo","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"%s status-200 midstream"}]}`, errCanary)},
	}
	var got []string
	for i, c := range calls {
		tag := fmt.Sprintf("case-%02d", i)
		c.body = strings.Replace(c.body, errCanary, errCanary+" "+tag, 1)
		req, _ := http.NewRequest(http.MethodPost, base+c.path, strings.NewReader(c.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+isoKeyA)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode < 400 && !strings.Contains(string(body), "error") {
			t.Fatalf("%s %s: status %d, want an error", c.path, c.body, resp.StatusCode)
		}
		if !seen.received(tag) {
			t.Errorf("%s %s: the backend never got the request; the case proves nothing", c.path, c.body)
		}
		if resp.StatusCode >= 400 && resp.StatusCode < 500 && !strings.Contains(string(body), errCanary+" "+tag) {
			t.Errorf("%s %s: status %d without the backend's message: %s", c.path, c.body, resp.StatusCode, body)
		}
		// Every error reaches the client with a code and a source the
		// router knows: the backend's, or the router's own once retries
		// ran out. Never a backend body passed off as the router's error.
		var env domain.RouterErrorResponse
		if json.Unmarshal(body, &env) == nil && env.Error != nil &&
			(!domain.KnownErrorCode(env.Error.Code) || (env.Error.Source != domain.SourceBackend && env.Error.Source != domain.SourceRouter)) {
			t.Errorf("%s %s: client got code %q source %q, want a known code and source", c.path, c.body, env.Error.Code, env.Error.Source)
		}
		got = append(got, string(body))
	}
	time.Sleep(200 * time.Millisecond) // let the last log lines and spans land
	return got
}

// startEchoErrorStack starts a router with one chat, one embedding and one
// rerank agent on the echo backend.
func startEchoErrorStack(t *testing.T) (string, *echoLog) {
	t.Helper()
	base, rcfg := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey})
	seen := &echoLog{}
	backend := startEchoErrorBackend(t, seen, "chat-echo", "embed-echo", "rerank-echo")
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "chat-echo", domain.CapabilityLLM)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "embed-echo", domain.CapabilityEmbedding)
	startEngineAgent(t, rcfg, backend.URL, &agent.VLLMEngine{}, "rerank-echo", domain.CapabilityReranker)
	for _, m := range []string{"chat-echo", "embed-echo", "rerank-echo"} {
		waitFor(t, 30*time.Second, m+" registered and healthy", func() bool { return modelHealthyAs(base, isoKeyA, m) })
	}
	return base, seen
}

// TestIsolation_BackendErrorsContentFree: a backend error whose body echoes
// the prompt (4xx or 5xx, retried or not, streaming or not, chat, messages or
// embeddings) never puts the prompt in a router or agent log: the audit log,
// the application log at debug level, or the access log. The client still
// gets the backend's explanation.
func TestIsolation_BackendErrorsContentFree(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, seen := startEchoErrorStack(t)
	sendEchoedErrors(t, base, seen)
	flushLogQueues() // drain the async access/audit queues before scanning
	for _, path := range []string{auditLogPath(), appLogPath(), accessLogPath()} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 {
			t.Errorf("%s is empty; the check would prove nothing", filepath.Base(path))
		}
		if i := strings.Index(string(b), errCanary); i >= 0 {
			start := max(0, strings.LastIndex(string(b[:i]), "\n"))
			end := i + strings.Index(string(b[i:])+"\n", "\n")
			t.Errorf("%s contains the echoed prompt: %s", filepath.Base(path), b[start:end])
		}
	}
}

// TestIsolation_SpansContentFree: the router's and the agent's spans carry the
// tenant (tenant.id), and no span status or span event carries the prompt a
// backend echoed in its error body, so nothing reaches the trace backend.
func TestIsolation_SpansContentFree(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		tp.Shutdown(context.Background()) //nolint:errcheck
	})

	base, seen := startEchoErrorStack(t)
	sendEchoedErrors(t, base, seen)

	spans := rec.Ended()
	if len(spans) == 0 {
		t.Fatal("no span recorded; the check would prove nothing")
	}
	tenantTagged, errored := false, 0
	for _, s := range spans {
		for _, kv := range s.Attributes() {
			if kv.Key == attribute.Key("tenant.id") && kv.Value.AsString() == "tenant-a" {
				tenantTagged = true
			}
			if strings.Contains(kv.Value.String(), errCanary) {
				t.Errorf("span %q attribute %s carries the echoed prompt", s.Name(), kv.Key)
			}
		}
		if s.Status().Description != "" {
			errored++
		}
		if strings.Contains(s.Status().Description, errCanary) {
			t.Errorf("span %q status carries the echoed prompt: %s", s.Name(), s.Status().Description)
		}
		for _, ev := range s.Events() {
			for _, kv := range ev.Attributes {
				if strings.Contains(kv.Value.String(), errCanary) {
					t.Errorf("span %q event %q attribute %s carries the echoed prompt", s.Name(), ev.Name, kv.Key)
				}
			}
		}
	}
	if !tenantTagged {
		t.Error("no span carries tenant.id = tenant-a")
	}
	if errored == 0 {
		t.Error("no span has an error status; the check would prove nothing")
	}
}

// TestAudit_RouterIDOnEveryLine: with --router-id set, every audit line names
// the router that wrote it, so the lines of the routers of a site, written to
// one shared log, can be told apart (a retried or redirected request appears
// on more than one).
func TestAudit_RouterIDOnEveryLine(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	base, _ := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey, Mutate: func(c *config.Config) {
		c.RouterID = "router-e2e-audit"
	}})
	_, rid := postFull(t, base, isoKeyA, "/v1/chat/completions", `{"model":"none","messages":[]}`)
	time.Sleep(100 * time.Millisecond)
	line, ok := auditLines(t)[rid]
	if !ok {
		t.Fatalf("no audit line for request %s", rid)
	}
	if line["router_id"] != "router-e2e-audit" {
		t.Errorf("audit line router_id %v, want router-e2e-audit", line["router_id"])
	}
}

// TestIsolation_DecodeErrorsContentFree: a request the router cannot decode
// (a value of the wrong JSON type) gets a router-sourced 400 that names the
// field and the types, useful to the client, without the value it sent:
// router messages are shown in logs and spans, and encoding/json's own
// message quotes it. No log holds the value either.
func TestIsolation_DecodeErrorsContentFree(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const value = "1618.033988749"
	base, _ := startRouterWith(t, routerOpts{AuthYAML: isoAuthYAML, AdminKey: isoAdminKey})
	cases := map[string]string{
		"/v1/chat/completions": `{"model":"m","max_tokens":` + value + `,"messages":[{"role":"user","content":"hi"}]}`,
		"/v1/messages":         `{"model":"m","max_tokens":5,"temperature":"` + value + `","messages":[{"role":"user","content":"hi"}]}`,
	}
	wants := map[string]string{
		"/v1/chat/completions": "field max_tokens: expected an integer, got a number",
		"/v1/messages":         "field temperature: expected a number, got a string",
	}
	for path, body := range cases {
		req, _ := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+isoKeyA)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var env domain.RouterErrorResponse
		if resp.StatusCode != http.StatusBadRequest || json.Unmarshal(got, &env) != nil || env.Error == nil ||
			env.Error.Source != domain.SourceRouter || !strings.Contains(env.Error.Message.Reveal(), wants[path]) {
			t.Errorf("%s: HTTP %d %s, want 400 from the router with %q", path, resp.StatusCode, got, wants[path])
		}
		if strings.Contains(string(got), value) {
			t.Errorf("%s: the client's value is quoted back: %s", path, got)
		}
	}
	time.Sleep(100 * time.Millisecond)
	flushLogQueues()
	for _, path := range []string{auditLogPath(), appLogPath(), accessLogPath()} {
		if b, _ := os.ReadFile(path); strings.Contains(string(b), value) {
			t.Errorf("%s contains the client's value", filepath.Base(path))
		}
	}
}

// TestIsolation_HeldErrorFramesContentFree: a streaming request held while
// its model is at zero (the client already has a 200 and keepalives) whose
// backend then fails with a 400 echoing the prompt gets the backend's
// message in an error frame (OpenAI: a data line; Anthropic: event: error),
// and no log holds the prompt.
func TestIsolation_HeldErrorFramesContentFree(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	seen := &echoLog{}
	backend := startEchoErrorBackend(t, seen, stubModel)

	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	cfg := config.DefaultConfig()
	cfg.HTTPPort = fmt.Sprintf(":%d", freePort(t))
	cfg.GRPCPort = fmt.Sprintf(":%d", freePort(t))
	cfg.MetricsPort = fmt.Sprintf(":%d", freePort(t))
	cfg.P2PPort = fmt.Sprintf("%d", freePort(t))
	cfg.P2PListenAddr = "127.0.0.1"
	cfg.JWTSecret = jwtSecret
	cfg.DiskDBPath = filepath.Join(t.TempDir(), "badger")
	cfg.SiteID = "site-a"
	cfg.RedirectSecrets = "k1:0123456789abcdef0123456789abcdef"
	cfg.RedirectAllowedDomains = ".example.com"
	cfg.WakeKeepAlive = 200 * time.Millisecond
	r, err := router.New(cfg)
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}
	go r.Start()                    //nolint:errcheck
	t.Cleanup(func() { r.Close() }) //nolint:errcheck
	base := "http://127.0.0.1" + cfg.HTTPPort
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	waitFor(t, 15*time.Second, "router HTTP API ready", func() bool {
		resp, err := http.Get(base + "/v1/models")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	siblingMap := fmt.Sprintf(`{"schema":3,"version":1,"region":"eu",
		"sites":[{"id":"site-a","url":"https://site-a.example.com","country":"FR","eu":true}],
		"placements":[{"model":%q,"kind":"chat","site":"site-a","scale_from_zero":true,"hold_budget":"60s"}]}`, stubModel)
	resp, err := http.Post(base+"/admin/sibling-map", "application/json", strings.NewReader(siblingMap))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sibling map push: status %d", resp.StatusCode)
	}

	const prompt = errCanary + " held status-400"
	calls := map[string]string{
		"/v1/chat/completions": fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":%q}],"max_tokens":5}`, stubModel, prompt+" chat"),
		"/v1/messages":         fmt.Sprintf(`{"model":%q,"stream":true,"max_tokens":5,"messages":[{"role":"user","content":%q}]}`, stubModel, prompt+" messages"),
	}
	type result struct {
		path, body string
		status     int
		err        error
	}
	done := make(chan result, len(calls))
	for path, body := range calls {
		go func() {
			resp, err := http.Post(base+path, "application/json", strings.NewReader(body))
			if err != nil {
				done <- result{path: path, err: err}
				return
			}
			defer resp.Body.Close()
			b, err := io.ReadAll(resp.Body)
			done <- result{path, string(b), resp.StatusCode, err}
		}()
	}
	demand := fmt.Sprintf(`hivenet_pending_demand{model=%q,pool=""} `, stubModel)
	waitFor(t, 5*time.Second, "both requests held", func() bool { return metricLine(metricsURL, demand) == demand+"2" })
	time.Sleep(300 * time.Millisecond) // a keepalive: the client has its 200

	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	for range calls {
		var res result
		select {
		case res = <-done:
		case <-time.After(30 * time.Second):
			t.Fatal("a held request was not answered after the agent registered")
		}
		if res.err != nil {
			t.Fatal(res.err)
		}
		frame := "data: {"
		if res.path == "/v1/messages" {
			frame = "event: error\ndata: "
		}
		if res.status != http.StatusOK || !strings.HasPrefix(res.body, ": keep-alive") || !strings.Contains(res.body, frame) || !strings.Contains(res.body, errCanary) {
			t.Errorf("%s: status %d body %q, want keepalives then an error frame with the backend's message", res.path, res.status, res.body)
		}
	}
	if !seen.received("held status-400 chat") || !seen.received("held status-400 messages") {
		t.Fatal("the backend did not get both requests; the check would prove nothing")
	}
	time.Sleep(200 * time.Millisecond)
	flushLogQueues()
	for _, path := range []string{auditLogPath(), appLogPath(), accessLogPath()} {
		b, _ := os.ReadFile(path)
		if i := strings.Index(string(b), "held status-400"); i >= 0 {
			t.Errorf("%s contains the held request's prompt: %s", filepath.Base(path), b[max(0, i-200):min(len(b), i+100)])
		}
	}
}

// TestIsolation_RouterMessagesEchoNothing: the router's own refusals say
// where and why, never repeat text the client chose (a field name, a model
// name of any length, a header value): the message is shown in logs and
// span status. Nothing of that text reaches the answer or the logs.
func TestIsolation_RouterMessagesEchoNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	const text = "zzechoedzzclientzztext"
	auth := writeAuthYAML(testKey{Token: isoKeyA, Owner: "tenant-a", Name: "a", Models: []string{"allowed-model"}})
	base, _ := startRouterWith(t, routerOpts{AuthYAML: auth, AdminKey: isoAdminKey})
	chat := func(model string) string {
		return `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]}`
	}
	cases := []struct {
		name, body string
		headers    map[string]string
		status     int
		want       string
	}{
		{"duplicate field", `{"model":"allowed-model","` + text + `":1,"` + text + `":2,"messages":[]}`, nil, 400, "a field appears more than once"},
		{"refused model", chat(text), nil, 403, "does not have access to this model"},
		{"model of 300 kB", chat(strings.Repeat("m", 300<<10) + text), nil, 400, "model name exceeds maximum length"},
		{"model with a newline", chat(`allowed-model\nINFO forged line ` + text), nil, 400, "model name contains a control character"},
		{"scope header", chat("allowed-model"), map[string]string{"X-Hivenet-Scope": text}, 400, "invalid X-Hivenet-Scope header"},
		{"routing strategy header", chat("allowed-model"), map[string]string{"X-Hivenet-Routing-Strategy": text}, 403, "the requested routing strategy is not allowed"},
	}
	for _, tc := range cases {
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+isoKeyA)
		for k, v := range tc.headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || !strings.Contains(string(got), tc.want) {
			t.Errorf("%s: HTTP %d %.200s, want %d with %q", tc.name, resp.StatusCode, got, tc.status, tc.want)
		}
		if strings.Contains(string(got), text) || len(got) > 2048 {
			t.Errorf("%s: the answer repeats the client's text (%d bytes): %.200s", tc.name, len(got), got)
		}
	}
	time.Sleep(100 * time.Millisecond)
	flushLogQueues()
	for _, path := range []string{appLogPath(), accessLogPath()} {
		if b, _ := os.ReadFile(path); strings.Contains(string(b), text) {
			t.Errorf("%s contains the client's text", filepath.Base(path))
		}
	}
}
