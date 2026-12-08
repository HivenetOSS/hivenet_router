// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"sync"
	"time"
)

// CertReloadInterval is how often a CertReloader re-reads its files. A
// certificate issuer renews well before expiry and Kubernetes refreshes a
// mounted Secret about once a minute, so polling at that pace never serves an
// expired certificate and needs no file-system notifications (which a Secret
// volume's symlink swap makes unreliable).
const CertReloadInterval = time.Minute

// CertReloader serves a TLS certificate from a PEM certificate and key file
// and picks up a renewed pair without a restart. A pair that fails to load is
// logged and the certificate in use is kept.
type CertReloader struct {
	certFile, keyFile string

	mu       sync.RWMutex
	cert     *tls.Certificate
	certPEM  []byte
	keyPEM   []byte
	notAfter time.Time
}

// NewCertReloader loads the pair once: an unreadable or invalid pair is an
// error, so a router started with a broken certificate refuses to start.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{certFile: certFile, keyFile: keyFile}
	if _, err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// Reload re-reads both files and swaps the certificate when they changed.
// It reports whether a new certificate was loaded. On error the certificate
// in use (if any) is kept.
func (r *CertReloader) Reload() (bool, error) {
	certPEM, err := os.ReadFile(r.certFile)
	if err != nil {
		return false, fmt.Errorf("admin TLS certificate: %w", err)
	}
	keyPEM, err := os.ReadFile(r.keyFile)
	if err != nil {
		return false, fmt.Errorf("admin TLS key: %w", err)
	}
	r.mu.RLock()
	same := bytes.Equal(certPEM, r.certPEM) && bytes.Equal(keyPEM, r.keyPEM)
	r.mu.RUnlock()
	if same {
		return false, nil
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		// A renewal writes the two files one after the other: a pair caught
		// in between does not match, and the next read sees both.
		return false, fmt.Errorf("admin TLS certificate %s and key %s: %w", r.certFile, r.keyFile, err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return false, fmt.Errorf("admin TLS certificate %s: %w", r.certFile, err)
	}
	cert.Leaf = leaf
	r.mu.Lock()
	r.cert, r.certPEM, r.keyPEM, r.notAfter = &cert, certPEM, keyPEM, leaf.NotAfter
	r.mu.Unlock()
	return true, nil
}

// GetCertificate is the tls.Config hook: the certificate in use.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cert, nil
}

// NotAfter is the expiry of the certificate in use.
func (r *CertReloader) NotAfter() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.notAfter
}

// Run re-reads the files every interval until stop is closed, logging a
// renewal and every failed reload (the certificate in use stays).
func (r *CertReloader) Run(interval time.Duration, stop <-chan struct{}) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			changed, err := r.Reload()
			switch {
			case err != nil:
				log.Warnf("%v; keeping the certificate in use (expires %s)", err, r.NotAfter().UTC().Format(time.RFC3339))
			case changed:
				log.Infof("admin TLS certificate reloaded from %s (expires %s)", r.certFile, r.NotAfter().UTC().Format(time.RFC3339))
			}
		}
	}
}

// TLSConfig returns the server TLS configuration (TLS 1.2 minimum) serving
// the reloader's certificate.
func (r *CertReloader) TLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: r.GetCertificate}
}
