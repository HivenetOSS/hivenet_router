// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"fmt"
	"net"

	"hivenet_router/internal/api"
	"hivenet_router/internal/config"
)

// ValidateAdminListener checks the admin listener settings: the certificate
// and key come together and need --admin-addr, and --admin-addr is not the
// HTTP API port.
func ValidateAdminListener(cfg *config.Config) error {
	if (cfg.AdminTLSCertFile == "") != (cfg.AdminTLSKeyFile == "") {
		return fmt.Errorf("--admin-tls-cert-file and --admin-tls-key-file (HIVENET_ROUTER_ADMIN_TLS_CERT_FILE, HIVENET_ROUTER_ADMIN_TLS_KEY_FILE) go together: set both or neither")
	}
	if cfg.AdminAddr == "" {
		if cfg.AdminTLSCertFile != "" {
			return fmt.Errorf("--admin-tls-cert-file needs --admin-addr (HIVENET_ROUTER_ADMIN_ADDR): TLS applies to the admin listener only")
		}
		return nil
	}
	if sameListenAddr(cfg.AdminAddr, cfg.HTTPPort) {
		return fmt.Errorf("--admin-addr %q is the HTTP API port (--http-port %q): the admin listener needs its own port", cfg.AdminAddr, cfg.HTTPPort)
	}
	return nil
}

// sameListenAddr reports whether two listen addresses would bind one port on
// a shared interface: the same port, and the same host or an all-interfaces
// one ("" / 0.0.0.0 / ::) on either side.
func sameListenAddr(a, b string) bool {
	ha, pa, errA := net.SplitHostPort(a)
	hb, pb, errB := net.SplitHostPort(b)
	if errA != nil || errB != nil {
		return a == b
	}
	if pa != pb {
		return false
	}
	allIfaces := func(h string) bool { return h == "" || h == "0.0.0.0" || h == "::" }
	return ha == hb || allIfaces(ha) || allIfaces(hb)
}

// loadAdminCerts loads the admin listener's certificate, nil without TLS. A
// certificate that does not load refuses the start.
func loadAdminCerts(cfg *config.Config) (*api.CertReloader, error) {
	if cfg.AdminTLSCertFile == "" {
		return nil, nil
	}
	return api.NewCertReloader(cfg.AdminTLSCertFile, cfg.AdminTLSKeyFile)
}

// adminTLSWarning is what a multi-tenant router logs when the admin token
// (which reaches every tenant's keys) can cross the network in clear: the
// admin API on the HTTP API port, or an admin listener without TLS, on an
// address that is not loopback.
func adminTLSWarning(cfg *config.Config) string {
	if !cfg.MultiTenant || cfg.AdminTLSCertFile != "" {
		return ""
	}
	if cfg.AdminAddr == "" {
		return fmt.Sprintf("--multi-tenant with the admin API on the HTTP API port %s without TLS: the admin token, which reaches every tenant's keys, crosses the network in clear; set --admin-addr with --admin-tls-cert-file and --admin-tls-key-file", cfg.HTTPPort)
	}
	if isLoopbackAddr(cfg.AdminAddr) {
		return ""
	}
	return fmt.Sprintf("--multi-tenant with the admin listener %s without TLS: the admin token, which reaches every tenant's keys, crosses the network in clear; set --admin-tls-cert-file and --admin-tls-key-file", cfg.AdminAddr)
}
