// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package config_test

import (
	"slices"
	"testing"

	"hivenet_router/internal/config"
)

// TestValidateTrustedProxies_Forms: IPv4 and IPv6 addresses and CIDRs are
// accepted; an IPv4 address written as IPv6 is refused, since it would not
// match the proxy it means.
func TestValidateTrustedProxies_Forms(t *testing.T) {
	for _, ok := range [][]string{nil, {"10.0.7.21"}, {"10.0.0.0/8", "fd00::/8"}, {"::1"}, {"2001:db8::1", "192.168.1.0/24"}} {
		if err := config.ValidateTrustedProxies(ok); err != nil {
			t.Errorf("%v refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"::ffff:127.0.0.1", "::ffff:10.0.0.0/104", "proxy.example.com", "10.0.0.1:8080", "10.0.0.0/33", "0.0.0.0/00", ""} {
		if err := config.ValidateTrustedProxies([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// TestWideTrustedProxies: a range that is no list of proxies is reported
// however it is written, also as the two halves of every address.
func TestWideTrustedProxies(t *testing.T) {
	for _, c := range []struct {
		proxies, wide []string
	}{
		{[]string{"10.0.7.21", "10.42.0.0/16", "fd00::/16"}, nil},
		{[]string{"0.0.0.0/0"}, []string{"0.0.0.0/0"}},
		{[]string{"::/0", "0::/0"}, []string{"::/0", "0::/0"}},
		{[]string{"10.0.0.1/0"}, []string{"10.0.0.1/0"}}, // every address, written with a host part
		{[]string{"0.0.0.0/1", "128.0.0.0/1"}, []string{"0.0.0.0/1", "128.0.0.0/1"}},
		{[]string{"10.0.0.0/7", "10.0.0.0/8"}, []string{"10.0.0.0/7"}},
	} {
		if got := config.WideTrustedProxies(c.proxies); !slices.Equal(got, c.wide) {
			t.Errorf("WideTrustedProxies(%v) = %v, want %v", c.proxies, got, c.wide)
		}
	}
}
