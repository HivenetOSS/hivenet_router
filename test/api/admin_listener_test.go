// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/auth"
	"hivenet_router/internal/metrics"
)

// writeCert writes a self-signed certificate for 127.0.0.1 and its key to
// dir, with the given serial, valid for serial hours, and returns the file
// paths and the certificate.
func writeCert(t *testing.T, dir string, serial int64) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	return writeCertUntil(t, dir, serial, time.Now().Add(time.Duration(serial)*time.Hour))
}

// writeCertUntil is writeCert for a certificate that expires at notAfter.
func writeCertUntil(t *testing.T, dir string, serial int64, notAfter time.Time) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	return writeCertValid(t, dir, serial, notAfter.Add(-48*time.Hour), notAfter)
}

// writeCertValid is writeCert for a certificate valid from notBefore to
// notAfter.
func writeCertValid(t *testing.T, dir string, serial int64, notBefore, notAfter time.Time) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "router-admin"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	cert, _ = x509.ParseCertificate(der)
	return certFile, keyFile, cert
}

// freeAddr is a loopback address with a port nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() //nolint:errcheck
	return addr
}

// TestAdminListener_SplitsRoutes: with an admin listener, every /admin route
// is served there and answers 404 on the HTTP API port, and every other route
// answers 404 on the admin listener. A trailing slash or a dot segment does
// not reach an admin route through the HTTP API port. An admin route answers
// on the admin listener exactly as it does on a server without one.
func TestAdminListener_SplitsRoutes(t *testing.T) {
	unsplit := newIsoServer(t).srv
	s := newIsoServer(t)
	s.srv.SetAdminListener(":0", nil)
	admin := s.srv.AdminHandler()
	if admin == nil {
		t.Fatal("no admin handler after SetAdminListener")
	}
	call := func(h http.Handler, method, target string) int {
		r := httptest.NewRequest(method, target, nil)
		r.Header.Set("Authorization", "Bearer "+isoAdminKey)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	adminRoutes, otherRoutes := 0, 0
	for _, rt := range s.srv.Routes() {
		path := strings.NewReplacer(":id", "key-1", "*model", "m", "*name", "p").Replace(rt.Path)
		if strings.HasPrefix(rt.Path, "/admin/") {
			adminRoutes++
			if code := call(s.srv, rt.Method, path); code != http.StatusNotFound {
				t.Errorf("%s %s on the HTTP API port: %d, want 404", rt.Method, rt.Path, code)
			}
			if code, want := call(admin, rt.Method, path), call(unsplit, rt.Method, path); code != want {
				t.Errorf("%s %s on the admin listener: %d, want %d as without an admin listener", rt.Method, rt.Path, code, want)
			}
			continue
		}
		otherRoutes++
		if code := call(admin, rt.Method, path); code != http.StatusNotFound {
			t.Errorf("%s %s on the admin listener: %d, want 404", rt.Method, rt.Path, code)
		}
	}
	if adminRoutes == 0 || otherRoutes == 0 {
		t.Fatalf("routes seen: %d admin, %d other", adminRoutes, otherRoutes)
	}
	for _, p := range []string{"/admin", "/admin/", "/admin/health/", "/./admin/health", "/v1/../admin/health", "//admin/health"} {
		if code := call(s.srv, http.MethodGet, p); code != http.StatusNotFound {
			t.Errorf("GET %s on the HTTP API port: %d, want 404", p, code)
		}
	}
	if code := call(s.srv, http.MethodGet, "/health"); code != http.StatusOK {
		t.Errorf("GET /health on the HTTP API port: %d, want 200", code)
	}
}

// TestAdminListener_ServesHTTPS: Start serves the admin API over HTTPS on its
// own port (TLS 1.2 minimum, plain HTTP refused) and the HTTP API port keeps
// plain HTTP without /admin; Shutdown stops both.
func TestAdminListener_ServesHTTPS(t *testing.T) {
	certFile, keyFile, cert := writeCert(t, t.TempDir(), 24)
	certs, err := api.NewCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	apiAddr, adminAddr := freeAddr(t), freeAddr(t)
	s2 := newIsoServerOn(t, apiAddr)
	s2.SetAdminListener(adminAddr, certs)
	done := make(chan error, 1)
	go func() { done <- s2.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s2.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("Start returned %v", err)
		}
	})

	pool := x509.NewCertPool()
	pool.AddCert(cert)
	httpsClient := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
	plain := &http.Client{Timeout: 2 * time.Second}
	get := func(c *http.Client, url string) (*http.Response, error) {
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		req.Header.Set("Authorization", "Bearer "+isoAdminKey)
		return c.Do(req)
	}
	waitUp := func(c *http.Client, url string) *http.Response {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			resp, err := get(c, url)
			if err == nil {
				return resp
			}
			if time.Now().After(deadline) {
				t.Fatalf("GET %s: %v", url, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	resp := waitUp(httpsClient, "https://"+adminAddr+"/admin/api-keys/version")
	resp.Body.Close() //nolint:errcheck
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusUnauthorized {
		t.Errorf("HTTPS admin: %d, want the admin handler reached", resp.StatusCode)
	}
	if resp.TLS == nil || resp.TLS.PeerCertificates[0].SerialNumber.Cmp(cert.SerialNumber) != 0 {
		t.Error("the admin listener must serve the configured certificate")
	}
	if resp, err := get(plain, "http://"+adminAddr+"/admin/api-keys/version"); err == nil {
		resp.Body.Close() //nolint:errcheck
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("plain HTTP to the admin listener: %d, want refused", resp.StatusCode)
		}
	}
	tls11 := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11}}} //nolint:gosec // checks that the server refuses it
	if resp, err := get(tls11, "https://"+adminAddr+"/admin/api-keys/version"); err == nil {
		resp.Body.Close() //nolint:errcheck
		t.Error("TLS 1.1 must be refused")
	}

	resp = waitUp(plain, "http://"+apiAddr+"/admin/api-keys/version")
	resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("admin path on the HTTP API port: %d, want 404", resp.StatusCode)
	}
	resp = waitUp(plain, "http://"+apiAddr+"/health")
	resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET /health on the HTTP API port: %d, want 200", resp.StatusCode)
	}
}

// busyAddr is a loopback address something already listens on.
func busyAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() }) //nolint:errcheck
	return ln.Addr().String()
}

// assertFree fails when addr cannot be bound: a listener was left open.
func assertFree(t *testing.T, addr, what string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Errorf("%s %s still bound after a refused start: %v", what, addr, err)
		return
	}
	ln.Close() //nolint:errcheck
}

// TestAdminListener_BindFailureIsAnError: a port that cannot be bound makes
// Listen (and Start) return an error at once, naming the listener, and
// leaves the other port unbound: an admin address in use does not leave the
// HTTP API serving without its admin API, and an HTTP API port in use does
// not leave the admin API serving alone.
func TestAdminListener_BindFailureIsAnError(t *testing.T) {
	t.Run("admin address in use", func(t *testing.T) {
		apiAddr := freeAddr(t)
		srv := newIsoServerOn(t, apiAddr)
		srv.SetAdminListener(busyAddr(t), nil)
		if err := srv.Start(); err == nil || !strings.Contains(err.Error(), "admin listener") {
			t.Fatalf("Start with a busy admin address: %v, want an admin listener error", err)
		}
		assertFree(t, apiAddr, "HTTP API port")
	})
	t.Run("HTTP API port in use", func(t *testing.T) {
		adminAddr := freeAddr(t)
		srv := newIsoServerOn(t, busyAddr(t))
		srv.SetAdminListener(adminAddr, nil)
		if err := srv.Listen(); err == nil || !strings.Contains(err.Error(), "HTTP API listener") {
			t.Fatalf("Listen with a busy HTTP API port: %v, want an HTTP API listener error", err)
		}
		assertFree(t, adminAddr, "admin listener")
	})
	t.Run("bound but never served", func(t *testing.T) {
		apiAddr, adminAddr := freeAddr(t), freeAddr(t)
		srv := newIsoServerOn(t, apiAddr)
		srv.SetAdminListener(adminAddr, nil)
		if err := srv.Listen(); err != nil {
			t.Fatal(err)
		}
		if srv.HTTPAddr() == nil || srv.AdminAddr() == nil {
			t.Fatal("Listen must bind both listeners")
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		assertFree(t, apiAddr, "HTTP API port")
		assertFree(t, adminAddr, "admin listener")
	})
}

// TestAdminListener_RefusesPathTraversal: gin routes on the request path as
// sent, so a path with a dot segment, plain or percent-encoded, must not
// reach an admin route through the HTTP API port, nor a client route through
// the admin listener. Both listeners refuse a path that is not canonical.
func TestAdminListener_RefusesPathTraversal(t *testing.T) {
	s := newIsoServer(t)
	s.srv.SetAdminListener(":0", nil)
	admin := s.srv.AdminHandler()
	serve := func(h http.Handler, method, target string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, target, nil)
		r.Header.Set("Authorization", "Bearer "+isoAdminKey)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for _, tc := range []struct {
		name, method, target string
		h                    http.Handler
	}{
		{"delete a policy from the HTTP API port", http.MethodDelete, "/admin/policy/models/../../../x", s.srv},
		{"delete a policy from the HTTP API port, encoded", http.MethodDelete, "/admin/policy/models/%2e%2e/%2e%2e/%2e%2e/x", s.srv},
		{"delete a policy from the HTTP API port, encoded slashes", http.MethodDelete, "/admin/policy/models/..%2F..%2F..%2Fx", s.srv},
		{"admin model from the HTTP API port", http.MethodGet, "/admin/models/../../x", s.srv},
		{"admin model from the HTTP API port, encoded", http.MethodGet, "/admin/models/%2e%2e/%2e%2e/x", s.srv},
		{"admin route behind a client prefix", http.MethodGet, "/v1/../admin/health", s.srv},
		{"admin route behind a client prefix, encoded", http.MethodGet, "/v1/%2e%2e/admin/health", s.srv},
		{"client route from the admin listener", http.MethodGet, "/v1/models/../../admin", admin},
		{"client route from the admin listener, encoded", http.MethodGet, "/v1/models/%2e%2e/%2e%2e/admin", admin},
		{"client route under an admin prefix", http.MethodGet, "/admin/../v1/models", admin},
		{"client route under an admin prefix, encoded", http.MethodGet, "/admin/%2e%2e/v1/models", admin},
		{"empty segment", http.MethodGet, "/admin//health", admin},
		{"dot segment", http.MethodGet, "/admin/./health", admin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(tc.h, tc.method, tc.target)
			if w.Code != http.StatusNotFound {
				t.Errorf("%s %s: %d %s, want 404", tc.method, tc.target, w.Code, w.Body.String())
			}
		})
	}
	// An encoded letter decodes to an admin path: the listener is chosen on
	// the path gin routes on, so it is an admin path on both.
	if w := serve(s.srv, http.MethodGet, "/%61dmin/health"); w.Code != http.StatusNotFound {
		t.Errorf("GET /%%61dmin/health on the HTTP API port: %d, want 404", w.Code)
	}
	if w := serve(admin, http.MethodGet, "/%61dmin/health"); w.Code == http.StatusNotFound {
		t.Error("GET /%61dmin/health on the admin listener: 404, want the admin route")
	}
}

// TestAdminPolicyName_RefusesDotSegments: a named policy cannot be given a
// name with an empty, "." or ".." segment, whichever port serves /admin.
func TestAdminPolicyName_RefusesDotSegments(t *testing.T) {
	s := newIsoServer(t) // no admin listener: gin routes the raw path
	for _, target := range []string{
		"/admin/policy/models/../../../x",
		"/admin/policy/models/%2e%2e/x",
		"/admin/policy/models/a/./b",
		"/admin/policy/models/a//b",
	} {
		for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
			r := httptest.NewRequest(method, target, strings.NewReader("models: [m]\n"))
			r.Header.Set("Authorization", "Bearer "+isoAdminKey)
			w := httptest.NewRecorder()
			s.srv.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest {
				t.Errorf("%s %s: %d %s, want 400", method, target, w.Code, w.Body.String())
			}
		}
	}
}

// TestAdminListener_RefusalIsRecorded: a request a listener refuses goes
// through the request middleware like any other: it gets a request ID, so it
// is audited, access-logged and counted.
func TestAdminListener_RefusalIsRecorded(t *testing.T) {
	s := newIsoServer(t)
	s.srv.SetAdminListener(":0", nil)
	for _, tc := range []struct {
		h      http.Handler
		target string
	}{
		{s.srv, "/admin/health"},
		{s.srv, "/v1/../admin/health"},
		{s.srv.AdminHandler(), "/v1/models"},
		{s.srv.AdminHandler(), "/health"},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.target, nil)
		w := httptest.NewRecorder()
		tc.h.ServeHTTP(w, r)
		if w.Code != http.StatusNotFound || w.Header().Get("X-Request-ID") == "" {
			t.Errorf("GET %s: %d, request ID %q; want 404 through the request middleware", tc.target, w.Code, w.Header().Get("X-Request-ID"))
		}
	}
}

// TestAdminListener_ShutdownEndsSSE: an open /admin/registration-stream on
// the admin listener does not hold Shutdown past its context: the stream is
// force-closed and Shutdown returns soon after.
func TestAdminListener_ShutdownEndsSSE(t *testing.T) {
	adminProv, err := auth.NewStaticAdminKeyProvider([]string{isoAdminKey})
	if err != nil {
		t.Fatal(err)
	}
	h := api.NewHandlers(
		nil, nil, nil, time.Second,
		nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, newFakeFeed(),
		nil, nil, nil, nil,
		nil, nil,
	)
	srv := api.NewServer(h, "127.0.0.1:0", adminProv, adminProv, nil, metrics.NewRouterMetrics(), nil, 1<<20)
	t.Cleanup(srv.Close)
	srv.SetAdminListener("127.0.0.1:0", nil)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Start() }()

	req, _ := http.NewRequest(http.MethodGet, "http://"+srv.AdminAddr().String()+"/admin/registration-stream", nil)
	req.Header.Set("Authorization", "Bearer "+isoAdminKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("registration stream: %d", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	if err := srv.Shutdown(ctx); err == nil {
		t.Error("Shutdown with an open stream: nil, want the context error")
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("Shutdown took %v with an open stream", took)
	}
	io.Copy(io.Discard, resp.Body) //nolint:errcheck // force-closed: returns at once
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Start returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("Start did not return after Shutdown")
	}
}

// TestCertReloader_PicksUpRenewal: an unchanged pair is not reloaded, a
// renewed pair is, and a broken or mismatched pair keeps the certificate in
// use; Run picks a renewal up on its own.
func TestCertReloader_PicksUpRenewal(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, first := writeCert(t, dir, 10)
	r, err := api.NewCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	serving := func() *big.Int {
		c, _ := r.GetCertificate(nil)
		return c.Leaf.SerialNumber
	}
	if changed, err := r.Reload(); changed || err != nil {
		t.Fatalf("unchanged files: changed=%v err=%v", changed, err)
	}

	_, _, second := writeCert(t, dir, 20)
	if changed, err := r.Reload(); !changed || err != nil {
		t.Fatalf("renewed files: changed=%v err=%v", changed, err)
	}
	if serving().Cmp(second.SerialNumber) != 0 || !r.NotAfter().Equal(second.NotAfter) {
		t.Fatal("the renewed certificate must be served")
	}

	// A key that does not match the certificate (a renewal caught between
	// its two writes), then a corrupt certificate: both keep the one in use.
	key, _ := os.ReadFile(keyFile)
	_, otherKey, _ := writeCert(t, t.TempDir(), 31) // an unrelated pair's key
	wrongKey, _ := os.ReadFile(otherKey)
	if err := os.WriteFile(keyFile, wrongKey, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reload(); err == nil {
		t.Fatal("a mismatched pair must fail to load")
	}
	if err := os.WriteFile(keyFile, key, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reload(); err == nil {
		t.Fatal("a corrupt certificate must fail to load")
	}
	if serving().Cmp(second.SerialNumber) != 0 {
		t.Fatal("a failed reload must keep the certificate in use")
	}
	if first.SerialNumber.Cmp(second.SerialNumber) == 0 {
		t.Fatal("test certificates must differ")
	}

	// Run reloads on its own.
	stop := make(chan struct{})
	defer close(stop)
	go r.Run(5*time.Millisecond, stop)
	_, _, third := writeCert(t, dir, 40)
	deadline := time.Now().Add(5 * time.Second)
	for serving().Cmp(third.SerialNumber) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("Run did not pick up the renewed certificate")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestCertReloader_RefusesBrokenPairAtStart: a pair that does not load is an
// error up front, so the router refuses to start.
func TestCertReloader_RefusesBrokenPairAtStart(t *testing.T) {
	dir := t.TempDir()
	if _, err := api.NewCertReloader(filepath.Join(dir, "missing.crt"), filepath.Join(dir, "missing.key")); err == nil {
		t.Fatal("missing files must be refused")
	}
	certFile, keyFile, _ := writeCert(t, dir, 5)
	if err := os.WriteFile(keyFile, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := api.NewCertReloader(certFile, keyFile); err == nil {
		t.Fatal("a broken key must be refused")
	}
}

// TestCertReloader_RefusesExpiredOrOlder: an expired pair refuses the start;
// on a reload an expired pair, or one issued before the certificate in use (an
// older certificate put back), is refused at every read and the certificate in
// use is kept; a newer pair after it is picked up, also when it expires sooner.
func TestCertReloader_RefusesExpiredOrOlder(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, _ := writeCertUntil(t, dir, 1, time.Now().Add(-time.Minute))
	if _, err := api.NewCertReloader(certFile, keyFile); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("an expired pair at start: %v, want refused as expired", err)
	}

	_, _, current := writeCert(t, dir, 10)
	r, err := api.NewCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	serving := func() *big.Int {
		c, _ := r.GetCertificate(nil)
		return c.Leaf.SerialNumber
	}
	for _, tc := range []struct {
		name     string
		notAfter time.Time
		want     string
	}{
		{"expired", time.Now().Add(-time.Minute), "expired"},
		{"older than the one in use", time.Now().Add(5 * time.Hour), "before the certificate in use"},
	} {
		writeCertUntil(t, dir, 7, tc.notAfter)
		if changed, err := r.Reload(); changed || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: changed=%v err=%v, want refused (%q)", tc.name, changed, err, tc.want)
		}
		if serving().Cmp(current.SerialNumber) != 0 || !r.NotAfter().Equal(current.NotAfter) {
			t.Fatalf("%s: the certificate in use must be kept", tc.name)
		}
		if changed, err := r.Reload(); changed || err == nil {
			t.Fatalf("%s, read again unchanged: changed=%v err=%v, want refused again", tc.name, changed, err)
		}
	}
	_, _, newer := writeCert(t, dir, 20)
	if changed, err := r.Reload(); !changed || err != nil || serving().Cmp(newer.SerialNumber) != 0 {
		t.Fatalf("a newer pair after a refused one: changed=%v err=%v", changed, err)
	}

	// Issued later but expiring sooner: a rotation to a shorter-lived one.
	_, _, shorter := writeCertValid(t, dir, 30, time.Now().Add(-time.Minute), time.Now().Add(time.Hour))
	if !shorter.NotBefore.After(newer.NotBefore) || !shorter.NotAfter.Before(newer.NotAfter) {
		t.Fatal("the test certificate must be issued later and expire sooner")
	}
	if changed, err := r.Reload(); !changed || err != nil || serving().Cmp(shorter.SerialNumber) != 0 {
		t.Fatalf("a shorter-lived certificate issued later: changed=%v err=%v, want served", changed, err)
	}
}

// TestCertReloader_ExpiryGauge: the expiry of the certificate in use is
// exported as hivenet_admin_tls_cert_expiry_timestamp_seconds and follows a
// renewal.
func TestCertReloader_ExpiryGauge(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, first := writeCert(t, dir, 10)
	r, err := api.NewCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.NewRouterMetrics()
	m.RegisterAdminTLSCertExpiry(r.NotAfter)
	gauge := func() float64 {
		t.Helper()
		families, err := m.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range families {
			if f.GetName() == "hivenet_admin_tls_cert_expiry_timestamp_seconds" {
				return f.GetMetric()[0].GetGauge().GetValue()
			}
		}
		t.Fatal("hivenet_admin_tls_cert_expiry_timestamp_seconds not exported")
		return 0
	}
	if got := gauge(); got != float64(first.NotAfter.Unix()) {
		t.Fatalf("gauge %v, want %d", got, first.NotAfter.Unix())
	}
	_, _, second := writeCert(t, dir, 20)
	if _, err := r.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := gauge(); got != float64(second.NotAfter.Unix()) {
		t.Fatalf("gauge after renewal %v, want %d", got, second.NotAfter.Unix())
	}
}
