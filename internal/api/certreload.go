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
	"sync/atomic"
	"time"
)

// CertReloadInterval is how often a CertReloader re-reads its files. A
// certificate issuer renews well before expiry and Kubernetes refreshes a
// mounted Secret about once a minute, so polling at that pace never serves an
// expired certificate and needs no file-system notifications (which a Secret
// volume's symlink swap makes unreliable).
const CertReloadInterval = time.Minute

// CertReloader serves a TLS certificate from a PEM certificate and key file
// and picks up a changed pair without a restart. The files are the source of
// truth: any pair that loads and is valid now replaces the one in use, an
// older one put back included, so running and restarted routers serve the
// same certificate. A pair that fails to load, has expired or is not valid
// yet is logged and counted at every read until it is replaced, and the
// certificate in use is kept.
type CertReloader struct {
	certFile, keyFile string
	label             string // "admin", "HTTP API" or "gRPC", in errors and logs
	failures          atomic.Uint64

	mu       sync.RWMutex
	cert     *tls.Certificate
	certPEM  []byte
	keyPEM   []byte
	notAfter time.Time
}

// NewCertReloader loads the pair once: an unreadable, invalid or expired
// pair is an error, so a router started with a broken certificate refuses to
// start.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	return NewLabeledCertReloader("admin", certFile, keyFile)
}

// NewLabeledCertReloader is NewCertReloader for another listener: label
// names it in errors and logs.
func NewLabeledCertReloader(label, certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{certFile: certFile, keyFile: keyFile, label: label}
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

// unchanged reports whether the pair is the one in use.
func (r *CertReloader) unchanged(certPEM, keyPEM []byte) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return bytes.Equal(certPEM, r.certPEM) && bytes.Equal(keyPEM, r.keyPEM)
}

// Reload re-reads both files and swaps the certificate when they changed.
// It reports whether a new certificate was loaded. On error the certificate
// in use (if any) is kept: a pair that does not load, one that has expired,
// and one that is not valid yet are refused. Nothing else is: a certificate
// issued before the one in use (a rollback, an issuer that backdates) is
// taken, as a restart would take it.
func (r *CertReloader) Reload() (bool, error) {
	certPEM, keyPEM, cert, err := r.readPair()
	if err != nil {
		return false, fmt.Errorf("%s TLS certificate %s and key %s: %w", r.label, r.certFile, r.keyFile, err)
	}
	if cert.Certificate == nil {
		return false, nil // unchanged
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return false, fmt.Errorf("%s TLS certificate %s: %w", r.label, r.certFile, err)
	}
	cert.Leaf = leaf
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !now.Before(leaf.NotAfter) {
		return false, fmt.Errorf("%s TLS certificate %s: expired at %s", r.label, r.certFile, leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	if now.Before(leaf.NotBefore) {
		return false, fmt.Errorf("%s TLS certificate %s: not valid before %s", r.label, r.certFile, leaf.NotBefore.UTC().Format(time.RFC3339))
	}
	r.cert, r.certPEM, r.keyPEM, r.notAfter = &cert, certPEM, keyPEM, leaf.NotAfter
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

// Failures counts the reads that did not give a usable certificate, and the
// reads that found the certificate in use expired with nothing to replace it.
func (r *CertReloader) Failures() uint64 { return r.failures.Load() }

// Run re-reads the files every interval until stop is closed (see ReloadAndLog).
func (r *CertReloader) Run(interval time.Duration, stop <-chan struct{}) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			r.ReloadAndLog()
		}
	}
}

// ReloadAndLog is Reload, logging a renewal or a failed reload (the
// certificate in use stays), and, at every call, a certificate in use that
// has expired: clients that verify it are refused until the files change.
func (r *CertReloader) ReloadAndLog() {
	changed, err := r.Reload()
	switch {
	case err != nil:
		r.failures.Add(1)
		log.Warnf("%v; keeping the certificate in use (expires %s)", err, r.NotAfter().UTC().Format(time.RFC3339))
	case changed:
		log.Infof("%s TLS certificate reloaded from %s (expires %s)", r.label, r.certFile, r.NotAfter().UTC().Format(time.RFC3339))
	}
	if na := r.NotAfter(); !changed && !time.Now().Before(na) {
		if err == nil {
			r.failures.Add(1)
		}
		log.Errorf("%s TLS certificate %s expired at %s and is still served: clients that verify it are refused; replace the files", r.label, r.certFile, na.UTC().Format(time.RFC3339))
	}
}

// TLSConfig returns the server TLS configuration (TLS 1.2 minimum) serving
// the reloader's certificate.
func (r *CertReloader) TLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: r.GetCertificate}
}
