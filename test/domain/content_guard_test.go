// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain_test

import (
	"regexp"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// notContent lists struct fields that hold no customer content but match a
// content name and a plain type, or are plain fields of a carrier read on
// their own: "<package path>.<Type>.<Field>": reason. The log-call check
// (TestContentGuard_LogArgs) honours it too.
var notContent = map[string]string{
	"internal/config.AgentConfig.BackendURL":         "the operator's backend endpoint (--backend-url)",
	"internal/config.AgentConfig.HealthURL":          "the operator's backend health endpoint (--health-url)",
	"internal/agent.CustomEngine.HealthURL":          "the operator's backend health endpoint",
	"internal/provider.Config.BaseURL":               "the operator's provider endpoint",
	"internal/provider.anthropicProvider.baseURL":    "the operator's provider endpoint",
	"internal/provider.openAIProvider.baseURL":       "the operator's provider endpoint",
	"internal/redirect.Site.URL":                     "a sibling site's base URL, from the operator's sibling map",
	"internal/logging.logLine.data":                  "a log line already formatted, queued for the log writer: what reaches it is what the guards protect",
	"internal/domain.ChatRequest.Model":              "the model name: routing metadata, in every log line and span of a request",
	"internal/provider.anthropicResponse.StopReason": "the provider's stop reason, an enum (end_turn, max_tokens...)",
	"internal/diskkv.response.Msg":                   "the storage helper's error text: the on-disk stores hold counters, metrics and key records, never requests",
}

// notContentArgs lists log-call arguments that match a content name but
// hold no customer content: "<package path>.<func>: <expr>": reason.
var notContentArgs = map[string]string{
	"internal/agent.Agent.sendAuth: authResp.Message":     "the router's reason for refusing the agent's registration",
	"internal/auth.refused: args":                         "the reason an agent token is refused: claim names and the token's own claims, no customer content",
	"internal/agent.readVersionField: url":                "the engine's version endpoint, built from the operator's backend URL",
	"internal/agent.forwardOpenAIChatCompletion: baseURL": "the operator's backend endpoint",
	"internal/agent.forwardStreamingResponse: baseURL":    "the operator's backend endpoint",
	"internal/billing.ValidateURLs: raw":                  "the operator's billing service URL",
	"cmd/router.runKeygen: key":                           "the API key the keygen command creates and prints once to its operator's terminal",
	"cmd/router.runKeygen: keyHash":                       "the hash of that key, for the operator's auth config",
	"cmd/router.runKeygen: preview":                       "the masked preview of that key",
	"internal/logger.boundedGoLog: paths":                 "the log output paths from the operator's configuration",
}

func loadModuleT(t *testing.T) {
	t.Helper()
	pkgs, err := loadModule()
	if err != nil {
		t.Fatal(err)
	}
	// The guards prove nothing if the walk misses the module.
	seen := map[string]bool{}
	for _, p := range pkgs {
		seen[relPath(p)] = true
	}
	for _, want := range []string{"cmd/router", "cmd/agent", "internal/api", "internal/agent", "internal/router", "internal/domain"} {
		if !seen[want] {
			t.Fatalf("package %s not loaded; the guards would prove nothing", want)
		}
	}
}

// TestContentGuard is the G7 guard (content-free logging enforced by type):
// in every package of the module (internal/, cmd/, not tests nor generated
// code), a struct field that holds customer content (by its name) is a
// Content or a Text, or its struct prints nothing of its fields (it has a
// redacting Format method on a value receiver, as the domain carriers do).
// A new plain content field fails here until it is typed, or listed in
// notContent with the reason it holds no content. An unexported field that
// would let fmt print a carrier's content raw fails too.
func TestContentGuard(t *testing.T) {
	loadModuleT(t)
	pkgs, _ := loadModule()
	for _, f := range checkFields(pkgs, notContent) {
		t.Errorf("%s: make it a domain.Content or domain.Text, give its struct a redacting Format method on a value receiver, or list it in notContent with the reason it holds no content", f)
	}
}

// TestContentGuard_PrintfLogsOnly: no package logs with structured fields
// (zap.Any / zap.Reflect / ..., under any import name; the SugaredLogger
// key-value calls on any variable) or imports log/slog: those encode values
// as JSON, which keeps customer content.
func TestContentGuard_PrintfLogsOnly(t *testing.T) {
	loadModuleT(t)
	pkgs, _ := loadModule()
	for _, f := range checkStructuredLogs(pkgs) {
		t.Errorf("%s: structured logging encodes values as JSON, which keeps customer content; log printf-style (Debugf, Infof, ...)", f)
	}
}

// TestContentGuard_LogArgs: no argument of a log call, an error, a span or a
// panic is customer content in a plain variable or field, a carrier's plain
// field, Content.Bytes / Text.Reveal, or a JSON encoding (checkLogArgs).
func TestContentGuard_LogArgs(t *testing.T) {
	loadModuleT(t)
	pkgs, _ := loadModule()
	for _, f := range checkLogArgs(pkgs, notContentArgs, notContent) {
		t.Errorf("%s: log its size or a description instead, or list it in notContentArgs with the reason it holds no content", f)
	}
}

// wantMarker is a fixture's expected finding: `want <checker> "<text>"`.
var wantMarker = regexp.MustCompile(`want (fields|logs|args) "([^"]+)"`)

// TestContentGuard_Fixture runs the three checkers on testdata/guardfixture,
// which holds every way around the guards a review found (names and types
// the old checks missed, embedded and nested fields, a Format of the wrong
// signature or on a pointer receiver, carriers in unexported fields, an
// import alias, a logger under another name, a JSON encoding logged...).
// Each must be reported on its line, and nothing else.
func TestContentGuard_Fixture(t *testing.T) {
	pkgs, err := loadPackages(".", "./testdata/guardfixture")
	if err != nil {
		t.Fatal(err)
	}
	type mark struct {
		file string
		line int
	}
	want := map[string]map[mark][]string{"fields": {}, "logs": {}, "args": {}}
	packages.Visit(pkgs, nil, func(p *packages.Package) {
		for _, f := range p.Syntax {
			for _, cg := range f.Comments {
				for _, c := range cg.List {
					for _, m := range wantMarker.FindAllStringSubmatch(c.Text, -1) {
						pos := p.Fset.Position(c.Pos())
						k := mark{pos.Filename, pos.Line}
						want[m[1]][k] = append(want[m[1]][k], m[2])
					}
				}
			}
		}
	})
	got := map[string][]finding{
		"fields": checkFields(pkgs, nil),
		"logs":   checkStructuredLogs(pkgs),
		"args":   checkLogArgs(pkgs, nil, notContent),
	}
	for checker, findings := range got {
		matched := map[mark]int{}
		for _, f := range findings {
			k := mark{f.pos.Filename, f.pos.Line}
			ok := false
			for _, w := range want[checker][k] {
				if strings.Contains(f.String(), w) {
					ok = true
				}
			}
			if !ok {
				t.Errorf("%s: unexpected finding %s", checker, f)
				continue
			}
			matched[k]++
		}
		for k, ws := range want[checker] {
			if matched[k] == 0 {
				t.Errorf("%s: %s:%d: not reported, want %q", checker, k.file, k.line, ws)
			}
		}
	}
	if n := len(want["fields"]) + len(want["logs"]) + len(want["args"]); n < 40 {
		t.Fatalf("only %d want markers in the fixture", n)
	}
}
