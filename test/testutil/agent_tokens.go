// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package testutil

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"hivenet_router/internal/auth"
)

// AgentSigningKey is an Ed25519 key pair for signed agent tokens.
type AgentSigningKey struct {
	Private ed25519.PrivateKey
	Public  ed25519.PublicKey
}

// NewAgentSigningKey generates a signing key pair.
func NewAgentSigningKey(t testing.TB) AgentSigningKey {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return AgentSigningKey{Private: priv, Public: pub}
}

// PublicPEM is the public key as openssl writes it.
func (k AgentSigningKey) PublicPEM(t testing.TB) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(k.Public)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

// PrivatePEM is the private key as openssl writes it (PKCS#8).
func (k AgentSigningKey) PrivatePEM(t testing.TB) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(k.Private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

// WritePublicKeys writes the public keys of keys to path (PEM, one block
// each), atomically (a temporary file renamed over path).
func WritePublicKeys(t testing.TB, path string, keys ...AgentSigningKey) {
	t.Helper()
	var b []byte
	for _, k := range keys {
		b = append(b, k.PublicPEM(t)...)
	}
	WriteFileAtomic(t, path, b)
}

// WriteFileAtomic writes b to path through a temporary file renamed over it.
func WriteFileAtomic(t testing.TB, path string, b []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// Sign signs an agent token; TTL 0 means 24 h.
func (k AgentSigningKey) Sign(t testing.TB, req auth.AgentTokenRequest) string {
	t.Helper()
	if req.TTL == 0 {
		req.TTL = 24 * time.Hour
	}
	tok, err := auth.CreateAgentToken(req, k.Private, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// TLSFiles are a CA and a server certificate signed by it, written to files.
type TLSFiles struct {
	CAFile, CertFile, KeyFile string
	caCert                    *x509.Certificate
	caKey                     *ecdsa.PrivateKey
}

// NewTLSFiles writes a CA and a server certificate for names (DNS names or
// IP addresses) into dir.
func NewTLSFiles(t testing.TB, dir string, names ...string) *TLSFiles {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(der)
	f := &TLSFiles{CAFile: filepath.Join(dir, "ca.pem"), caCert: caCert, caKey: caKey}
	if err := os.WriteFile(f.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	f.CertFile, f.KeyFile = f.Issue(t, dir, "server", names...)
	return f
}

// Issue writes a server certificate for names signed by the CA, as
// <base>.pem and <base>-key.pem in dir.
func (f *TLSFiles) Issue(t testing.TB, dir, base string, names ...string) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: base},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, n := range names {
		if ip := net.ParseIP(n); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, n)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, f.caCert, &key.PublicKey, f.caKey)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, base+".pem"), filepath.Join(dir, base+"-key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}
