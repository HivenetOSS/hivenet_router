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
// and picks up a renewed pair without a restart. A pair that fails to load,
// has expired, or expires before the certificate in use is logged and the
// certificate in use is kept.
type CertReloader struct {
	certFile, keyFile string

	mu       sync.RWMutex
	cert     *tls.Certificate
	certPEM  []byte
	keyPEM   []byte
	notAfter time.Time
	// refusedCert and refusedKey are the last pair refused for its expiry,
	// so an unchanged refused pair is not parsed and reported every minute.
	refusedCert, refusedKey []byte
}

// NewCertReloader loads the pair once: an unreadable, invalid or expired
// pair is an error, so a router started with a broken certificate refuses to
// start.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{certFile: certFile, keyFile: keyFile}
	if _, err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// readPair reads both files. A renewal replaces them one after the other (a
// Secret volume swaps a symlink, other tools write in place): a read caught
// in between sees a certificate and a key that do not match, so a mismatch is
// read once more before it is reported.
func (r *CertReloader) readPair() (certPEM, keyPEM []byte, cert tls.Certificate, err error) {
	for attempt := 0; ; attempt++ {
		if certPEM, err = os.ReadFile(r.certFile); err != nil {
			return nil, nil, cert, err
		}
		if keyPEM, err = os.ReadFile(r.keyFile); err != nil {
			return nil, nil, cert, err
		}
		if r.unchanged(certPEM, keyPEM) {
			return certPEM, keyPEM, cert, nil
		}
		cert, err = tls.X509KeyPair(certPEM, keyPEM)
		if err == nil || attempt > 0 {
			return certPEM, keyPEM, cert, err
		}
	}
}

// unchanged reports whether the pair is the one in use or the last one
// refused for its expiry.
func (r *CertReloader) unchanged(certPEM, keyPEM []byte) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return (bytes.Equal(certPEM, r.certPEM) && bytes.Equal(keyPEM, r.keyPEM)) ||
		(bytes.Equal(certPEM, r.refusedCert) && bytes.Equal(keyPEM, r.refusedKey))
}

// Reload re-reads both files and swaps the certificate when they changed.
// It reports whether a new certificate was loaded. On error the certificate
// in use (if any) is kept: a pair that does not load, one that has expired,
// and one that expires before the certificate in use (an older certificate
// put back by mistake) are refused.
func (r *CertReloader) Reload() (bool, error) {
	certPEM, keyPEM, cert, err := r.readPair()
	if err != nil {
		return false, fmt.Errorf("admin TLS certificate %s and key %s: %w", r.certFile, r.keyFile, err)
	}
	if cert.Certificate == nil {
		return false, nil // unchanged
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return false, fmt.Errorf("admin TLS certificate %s: %w", r.certFile, err)
	}
	cert.Leaf = leaf
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	refuse := func(format string, args ...any) (bool, error) {
		r.refusedCert, r.refusedKey = certPEM, keyPEM
		return false, fmt.Errorf("admin TLS certificate %s: "+format, append([]any{r.certFile}, args...)...)
	}
	if !now.Before(leaf.NotAfter) {
		return refuse("expired at %s", leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	if r.cert != nil && leaf.NotAfter.Before(r.notAfter) {
		return refuse("expires at %s, before the certificate in use (%s)", leaf.NotAfter.UTC().Format(time.RFC3339), r.notAfter.UTC().Format(time.RFC3339))
	}
	r.cert, r.certPEM, r.keyPEM, r.notAfter = &cert, certPEM, keyPEM, leaf.NotAfter
	r.refusedCert, r.refusedKey = nil, nil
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
