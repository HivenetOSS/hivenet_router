// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"
)

func startOn(t *testing.T, s *api.Server) chan error {
	t.Helper()
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	})
	return done
}

// TestHTTPAPI_ServesHTTPS: with SetHTTPTLS the HTTP API port speaks HTTPS
// (HTTP/1.1, as without TLS) and refuses plain HTTP, so keys and prompts do
// not cross the network in clear; /health and /ready stay reachable in plain
// HTTP through HealthHandler, which serves nothing else.
func TestHTTPAPI_ServesHTTPS(t *testing.T) {
	certFile, keyFile, cert := writeCert(t, t.TempDir(), 31)
	certs, err := api.NewLabeledCertReloader("HTTP API", certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	s := newIsoServerOn(t, "127.0.0.1:0")
	s.SetHTTPTLS(certs)
	startOn(t, s)
	addr := s.HTTPAddr().String()

	pool := x509.NewCertPool()
	pool.AddCert(cert)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
	var resp *http.Response
	for i := 0; i < 100; i++ {
		if resp, err = client.Get("https://" + addr + "/health"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("GET https /health: %v", err)
	}
	resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK || resp.Proto != "HTTP/1.1" {
		t.Errorf("https /health: %d over %s, want 200 over HTTP/1.1", resp.StatusCode, resp.Proto)
	}
	if r, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + addr + "/health"); err == nil {
		r.Body.Close() //nolint:errcheck
		if r.StatusCode == http.StatusOK {
			t.Error("plain HTTP is still served on the HTTP API port")
		}
	}

	h := s.HealthHandler()
	for path, want := range map[string]int{"/health": 200, "/ready": 200, "/v1/models": 404, "/admin/health": 404} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Errorf("health handler %s: %d, want %d", path, w.Code, want)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/health", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("health handler POST /health: %d, want 404", w.Code)
	}
}

// TestMetricMethodLabel: a request with a made-up method name is counted
// under "OTHER": a caller without a key cannot create metric series.
func TestMetricMethodLabel(t *testing.T) {
	healthy := func(string) int { return 1 }
	lim := &fakeLimiter{}
	h := api.NewHandlers(identityStorage{}, nil, make(chan *domain.PendingRequest, 1), time.Second,
		nil, nil, lim, nil, nil, nil, nil, nil, nil, healthy, nil, nil, nil, nil, nil, nil, nil)
	apiProv, _ := auth.NewStaticKeyProvider([]auth.APIKeyEntry{{KeyHash: sha256Hex(isoKeyA), Metadata: auth.KeyMetadata{Name: "a", Owner: "tenant-a"}}})
	adminProv, _ := auth.NewStaticAdminKeyProvider([]string{isoAdminKey})
	m := metrics.NewRouterMetrics()
	s := api.NewServer(h, ":0", apiProv, adminProv, lim, m, healthy, 1<<20)

	for i := 0; i < 200; i++ {
		r := httptest.NewRequest(http.MethodGet, "/x", nil)
		r.Method = fmt.Sprintf("MADEUP%d", i)
		s.ServeHTTP(httptest.NewRecorder(), r)
	}
	s.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	families, err := m.Gather()
	if err != nil {
		t.Fatal(err)
	}
	methods := map[string]bool{}
	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "http_server_") {
			continue
		}
		for _, mm := range f.GetMetric() {
			for _, l := range mm.GetLabel() {
				if strings.Contains(l.GetName(), "method") {
					methods[l.GetValue()] = true
				}
			}
		}
	}
	if len(methods) != 2 || !methods["OTHER"] || !methods["GET"] {
		t.Fatalf("method label values after 200 made-up methods: %d (%v...), want GET and OTHER", len(methods), firstKeys(methods, 4))
	}
}

func firstKeys(m map[string]bool, n int) []string {
	var out []string
	for k := range m {
		if len(out) == n {
			break
		}
		out = append(out, k)
	}
	return out
}

// TestUnreadBody_DoesNotHoldTheConnection: a request refused before its body
// (no key) that declares a body and never sends it gets its answer and the
// connection is closed, on both listeners. Without the bound net/http waits
// for the body for ever before it answers.
func TestUnreadBody_DoesNotHoldTheConnection(t *testing.T) {
	s := newIsoServerOn(t, "127.0.0.1:0")
	s.SetAdminListener("127.0.0.1:0", nil)
	startOn(t, s)
	for name, tc := range map[string]struct{ addr, path, want string }{
		"HTTP API": {s.HTTPAddr().String(), "/v1/chat/completions", "HTTP/1.1 401"},
		"admin":    {s.AdminAddr().String(), "/admin/api-keys/replace", "HTTP/1.1 401"},
	} {
		c, err := net.Dial("tcp", tc.addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = c.SetDeadline(time.Now().Add(8 * time.Second))
		begin := time.Now()
		fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n", tc.path) //nolint:errcheck
		b, err := io.ReadAll(c)                                                                                                 // returns when the server closes the connection
		c.Close()                                                                                                               //nolint:errcheck
		if err != nil || !strings.HasPrefix(string(b), tc.want) {
			t.Errorf("%s: got %q, %v after %s; want %s and the connection closed", name, firstLine(b), err, time.Since(begin).Round(time.Millisecond), tc.want)
		}
		if d := time.Since(begin); d > 5*time.Second {
			t.Errorf("%s: answered and closed after %s, want about 1s", name, d)
		}
	}
}

func firstLine(b []byte) string {
	s, _, _ := strings.Cut(string(b), "\r\n")
	return s
}

// TestAdminListener_FailureStopsTheServer: when the admin listener stops
// while the router runs, Start returns the error (the router then exits and
// is restarted) instead of leaving a router that is not ready for ever.
func TestAdminListener_FailureStopsTheServer(t *testing.T) {
	s := newIsoServerOn(t, "127.0.0.1:0")
	s.SetAdminListener("127.0.0.1:0", nil)
	done := startOn(t, s)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go s.ServeAdmin(ln)
	if resp, err := http.Get("http://" + ln.Addr().String() + "/admin/health"); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close() //nolint:errcheck
	}
	_ = ln.Close() // the listener fails
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "admin API server stopped") {
			t.Fatalf("Start returned %v, want the admin listener's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after the admin listener stopped")
	}
}

// TestAdminListener_ConnectionCap: the admin listener serves at most 256
// connections at once; one more waits until one closes.
func TestAdminListener_ConnectionCap(t *testing.T) {
	s := newIsoServerOn(t, "127.0.0.1:0")
	s.SetAdminListener("127.0.0.1:0", nil)
	startOn(t, s)
	addr := s.AdminAddr().String()
	var held []net.Conn
	defer func() {
		for _, c := range held {
			c.Close() //nolint:errcheck
		}
	}()
	for i := 0; i < 256; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	time.Sleep(200 * time.Millisecond) // let the server accept them
	extra, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()                                                                     //nolint:errcheck
	fmt.Fprint(extra, "GET /admin/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n") //nolint:errcheck
	_ = extra.SetReadDeadline(time.Now().Add(700 * time.Millisecond))
	buf := make([]byte, 16)
	if n, _ := extra.Read(buf); n > 0 {
		t.Fatalf("connection 257 was served while 256 are open: %q", buf[:n])
	}
	held[0].Close() //nolint:errcheck
	_ = extra.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := extra.Read(buf); n == 0 || !strings.HasPrefix(string(buf[:n]), "HTTP/1.1 ") {
		t.Fatalf("connection 257 after one closed: %q, %v; want an answer", buf[:n], err)
	}
}
