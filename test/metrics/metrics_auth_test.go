// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/metrics"
)

// TestMetricsHandler_BearerToken: without a token /metrics is open (as
// before); with one, a request without it, or with a wrong one, gets 401 and
// no series, and the right one gets the metrics. The tenant series (which
// name every tenant and key) are what the token protects.
func TestMetricsHandler_BearerToken(t *testing.T) {
	m := metrics.NewRouterMetrics()
	m.TenantSetQuotaLimit("tenant-secret-name", 10)
	get := func(h http.Handler, auth string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		h.ServeHTTP(w, r)
		return w
	}

	if w := get(m.MetricsHandler(""), ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "tenant-secret-name") {
		t.Fatalf("no token: status %d, want 200 with the tenant series", w.Code)
	}
	h := m.MetricsHandler("s3cret-token")
	for name, auth := range map[string]string{
		"missing": "", "wrong": "Bearer nope", "no scheme": "s3cret-token", "prefix": "Bearer s3cret", "basic": "Basic czNjcmV0LXRva2Vu",
	} {
		w := get(h, auth)
		if w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "tenant-secret-name") || w.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s credential: status %d, want 401 with WWW-Authenticate and no series", name, w.Code)
		}
	}
	if w := get(h, "Bearer s3cret-token"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "tenant-secret-name") {
		t.Errorf("right token: status %d, want 200 with the series", w.Code)
	}
}

// TestIsPrivateBindAddr: only a loopback or private address keeps /metrics
// off the public network without a token. Every interface, a public IP, a
// public hostname (DNS can change) and an unparsable address are public.
func TestIsPrivateBindAddr(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:2112": true, "[::1]:2112": true, "localhost:2112": true, "LOCALHOST:2112": true,
		"10.0.0.5:2112": true, "172.16.3.4:2112": true, "192.168.1.10:2112": true, "[fd00::1]:2112": true,
		":2112": false, "0.0.0.0:2112": false, "[::]:2112": false,
		"203.0.113.7:2112": false, "[2001:db8::1]:2112": false, "8.8.8.8:2112": false,
		"metrics.example.com:2112": false, "router-0.routers.svc:2112": false,
		"2112": false, "": false,
	} {
		if got := metrics.IsPrivateBindAddr(addr); got != want {
			t.Errorf("IsPrivateBindAddr(%q) = %v, want %v", addr, got, want)
		}
	}
}

// TestMetricsHandler_TwoTokensDuringAChange: while the /metrics token is
// being changed two tokens are accepted, so no scrape is refused; then the
// old one is dropped. An empty list never opens the endpoint: the tokens in
// use stay.
func TestMetricsHandler_TwoTokensDuringAChange(t *testing.T) {
	m := metrics.NewRouterMetrics()
	h := m.MetricsHandler("old-token\nnew-token\n")
	code := func(token string) int {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		h.ServeHTTP(w, r)
		return w.Code
	}
	want := func(when string, codes map[string]int) {
		t.Helper()
		for token, c := range codes {
			if got := code(token); got != c {
				t.Errorf("%s: token %q got %d, want %d", when, token, got, c)
			}
		}
	}
	want("both listed", map[string]int{"old-token": 200, "new-token": 200, "other": 401, "": 401, "old-token\nnew-token": 401})
	if n := m.MetricsTokens(); n != 2 {
		t.Fatalf("MetricsTokens = %d, want 2", n)
	}
	if err := m.SetMetricsTokens([]string{"new-token"}); err != nil {
		t.Fatal(err)
	}
	want("old one removed", map[string]int{"old-token": 401, "new-token": 200})
	for _, bad := range [][]string{nil, {}, {""}, {"a", "b", "c"}} {
		if err := m.SetMetricsTokens(bad); err == nil {
			t.Errorf("SetMetricsTokens(%q) accepted", bad)
		}
	}
	want("after refused changes", map[string]int{"old-token": 401, "new-token": 200, "": 401})
}

func TestParseMetricsTokens(t *testing.T) {
	for raw, want := range map[string]int{
		"one":              1,
		" one \n":          1,
		"one\ntwo":         2,
		"one\r\n\ntwo\n":   2,
		"":                 -1,
		" \n ":             -1,
		"a\nb\nc":          -1,
		"tok-xyz\ntok-xyz": -1,
	} {
		got, err := metrics.ParseMetricsTokens(raw)
		if want < 0 {
			if err == nil {
				t.Errorf("%q accepted: %v", raw, got)
			} else if strings.Contains(err.Error(), "tok-xyz") {
				t.Errorf("%q: the error quotes a token: %v", raw, err)
			}
			continue
		}
		if err != nil || len(got) != want {
			t.Errorf("%q: %v, %v; want %d token(s)", raw, got, err, want)
		}
	}
}

// TestCredentialFileMetrics: the state of a credential file is exported under
// its name, with a digest only when one is given, and nothing at all for a
// file the router does not use.
func TestCredentialFileMetrics(t *testing.T) {
	m := metrics.NewRouterMetrics()
	read := time.Unix(1_800_000_000, 0)
	m.RegisterCredentialFile("admin_tokens", func() metrics.CredentialFileSample {
		return metrics.CredentialFileSample{Loaded: true, Entries: 3, Digest: "0123456789ab", LastRead: read, Failures: 2}
	})
	m.RegisterCredentialFile("metrics_token", func() metrics.CredentialFileSample {
		return metrics.CredentialFileSample{Loaded: true, Entries: 2, LastRead: read}
	})
	m.RegisterCredentialFile("unused", func() metrics.CredentialFileSample { return metrics.CredentialFileSample{} })
	w := httptest.NewRecorder()
	m.MetricsHandler("").ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := w.Body.String()
	for _, line := range []string{
		`hivenet_credential_file_entries{file="admin_tokens"} 3`,
		`hivenet_credential_file_read_failures_total{file="admin_tokens"} 2`,
		`hivenet_credential_file_last_read_timestamp_seconds{file="admin_tokens"} 1.8e+09`,
		`hivenet_credential_file_info{digest="0123456789ab",file="admin_tokens"} 1`,
		`hivenet_credential_file_entries{file="metrics_token"} 2`,
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("missing series: %s", line)
		}
	}
	for _, absent := range []string{`file="unused"`, `hivenet_credential_file_info{digest="",file="metrics_token"}`, `file="metrics_token",digest`} {
		if strings.Contains(body, absent) {
			t.Errorf("unexpected series with %s", absent)
		}
	}
	if strings.Contains(body, `hivenet_credential_file_info{`) && strings.Count(body, "hivenet_credential_file_info{") != 1 {
		t.Errorf("want exactly one info series (the admin tokens file)")
	}
}
