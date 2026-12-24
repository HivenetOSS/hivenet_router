// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"hivenet_router/internal/api"
	"hivenet_router/internal/config"
)

// ValidateAdminListener checks the admin listener settings: the certificate
// and key come together and need --admin-addr, and --admin-addr is not the
// HTTP API port.
func ValidateAdminListener(cfg *config.Config) error {
	if (cfg.HTTPTLSCertFile == "") != (cfg.HTTPTLSKeyFile == "") {
		return fmt.Errorf("--http-tls-cert-file and --http-tls-key-file (HIVENET_ROUTER_HTTP_TLS_CERT_FILE, HIVENET_ROUTER_HTTP_TLS_KEY_FILE) go together: set both or neither")
	}
	if (cfg.AdminTLSCertFile == "") != (cfg.AdminTLSKeyFile == "") {
		return fmt.Errorf("--admin-tls-cert-file and --admin-tls-key-file (HIVENET_ROUTER_ADMIN_TLS_CERT_FILE, HIVENET_ROUTER_ADMIN_TLS_KEY_FILE) go together: set both or neither")
	}
	if cfg.AdminAddr == "" {
		if cfg.AdminTLSCertFile != "" {
			return fmt.Errorf("--admin-tls-cert-file needs --admin-addr (HIVENET_ROUTER_ADMIN_ADDR); for HTTPS on the HTTP API port use --http-tls-cert-file")
		}
		return nil
	}
	if sameListenAddr(cfg.AdminAddr, cfg.HTTPPort) {
		return fmt.Errorf("--admin-addr %q is the HTTP API port (--http-port %q): the admin listener needs its own port", cfg.AdminAddr, cfg.HTTPPort)
	}
	return nil
}

// sameListenAddr reports whether two listen addresses would bind one port on
// a shared interface: the same port (":0" asks for a free port, so it never
// clashes), and hosts that overlap: an all-interfaces host ("", 0.0.0.0, ::)
// on either side, two loopback hosts (localhost, 127.0.0.1, ::1), or the same
// IP address (an IPv4-mapped IPv6 address is its IPv4 address) or host name.
func sameListenAddr(a, b string) bool {
	ha, pa, errA := net.SplitHostPort(a)
	hb, pb, errB := net.SplitHostPort(b)
	if errA != nil || errB != nil {
		return a == b
	}
	pa, pb = canonicalPort(pa), canonicalPort(pb)
	if pa != pb || pa == "0" {
		return false
	}
	ipA, ipB := net.ParseIP(ha), net.ParseIP(hb)
	allIfaces := func(h string, ip net.IP) bool { return h == "" || (ip != nil && ip.IsUnspecified()) }
	switch {
	case allIfaces(ha, ipA) || allIfaces(hb, ipB):
		return true
	case isLoopbackAddr(ha) && isLoopbackAddr(hb):
		return true
	case ipA != nil && ipB != nil:
		return ipA.Equal(ipB)
	default:
		return strings.EqualFold(ha, hb)
	}
}

// canonicalPort is a port number in decimal ("08080" and "http" name 8080
// and 80); a port that does not resolve is kept as written.
func canonicalPort(p string) string {
	if n, err := net.LookupPort("tcp", p); err == nil {
		return strconv.Itoa(n)
	}
	return p
}

// loadAdminCerts loads the admin listener's certificate, nil without TLS. A
// certificate that does not load refuses the start.
func loadAdminCerts(cfg *config.Config) (*api.CertReloader, error) {
	if cfg.AdminTLSCertFile == "" {
		return nil, nil
	}
	return api.NewCertReloader(cfg.AdminTLSCertFile, cfg.AdminTLSKeyFile)
}

// loadHTTPCerts loads the HTTP API port's certificate, nil without TLS. A
// certificate that does not load refuses the start.
func loadHTTPCerts(cfg *config.Config) (*api.CertReloader, error) {
	if cfg.HTTPTLSCertFile == "" {
		return nil, nil
	}
	return api.NewLabeledCertReloader("HTTP API", cfg.HTTPTLSCertFile, cfg.HTTPTLSKeyFile)
}

// adminTLSWarning is what a multi-tenant router logs when the admin token
// (which reaches every tenant's keys) can cross the network in clear: the
// admin API served without TLS (on the HTTP API port, or on an admin listener
// without a certificate) on an address that is not loopback.
func adminTLSWarning(cfg *config.Config) string {
	if !cfg.MultiTenant || cfg.AdminTLSCertFile != "" {
		return ""
	}
	if cfg.AdminAddr == "" {
		if isLoopbackAddr(cfg.HTTPPort) || cfg.HTTPTLSCertFile != "" {
			return ""
		}
		return fmt.Sprintf("--multi-tenant with the admin API on the HTTP API port %s without TLS: the admin token, which reaches every tenant's keys, crosses the network in clear; set --admin-addr with --admin-tls-cert-file and --admin-tls-key-file", cfg.HTTPPort)
	}
	if isLoopbackAddr(cfg.AdminAddr) {
		return ""
	}
	return fmt.Sprintf("--multi-tenant with the admin listener %s without TLS: the admin token, which reaches every tenant's keys, crosses the network in clear; set --admin-tls-cert-file and --admin-tls-key-file", cfg.AdminAddr)
}

// AdminKeyFileWarning is what the router logs, without refusing to start,
// when the admin TLS private key file is readable by others (a Kubernetes
// Secret volume's default mode, 0644, is): anyone who can read it can
// impersonate the admin listener. Group read is accepted: a pod that does
// not run as root reads a Secret volume through fsGroup, and the kubelet then
// adds group read (0440) whatever defaultMode says. Empty when others cannot
// read it, without TLS, or when the file cannot be read (loading it reports
// that).
func AdminKeyFileWarning(cfg *config.Config) string {
	return keyFileWarning("--admin-tls-key-file", cfg.AdminTLSKeyFile)
}

// HTTPKeyFileWarning is AdminKeyFileWarning for --http-tls-key-file.
func HTTPKeyFileWarning(cfg *config.Config) string {
	return keyFileWarning("--http-tls-key-file", cfg.HTTPTLSKeyFile)
}

func keyFileWarning(flag, file string) string {
	if file == "" {
		return ""
	}
	fi, err := os.Stat(file)
	if err != nil || fi.Mode().Perm()&0o004 == 0 {
		return ""
	}
	return fmt.Sprintf("%s %s is readable by every user (mode %04o): make it readable by the router's user or group only (0400, 0600 or 0440; for a Kubernetes Secret volume, defaultMode 0400, which fsGroup turns into 0440)", flag, file, fi.Mode().Perm())
}
