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
)

// writeCert writes a self-signed certificate for 127.0.0.1 and its key to
// dir, with the given serial, and returns the file paths and the certificate.
func writeCert(t *testing.T, dir string, serial int64) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "router-admin"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Duration(serial) * time.Hour),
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

// TestAdminListener_BindFailureIsAnError: an admin address that cannot be
// bound makes Start return an error at once, before the HTTP API serves.
func TestAdminListener_BindFailureIsAnError(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close() //nolint:errcheck
	srv := newIsoServerOn(t, freeAddr(t))
	srv.SetAdminListener(busy.Addr().String(), nil)
	if err := srv.Start(); err == nil || !strings.Contains(err.Error(), "admin listener") {
		t.Fatalf("Start with a busy admin address: %v, want an admin listener error", err)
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
