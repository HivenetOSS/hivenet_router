// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package metrics_test

import (
	"testing"

	"hivenet_router/internal/metrics"
)

// TestRegisterLoad checks that every load gauge reads its source at scrape
// time.
func TestRegisterLoad(t *testing.T) {
	m := metrics.NewRouterMetrics()
	inFlight, draining := int64(7), true
	m.RegisterLoad(metrics.LoadSources{
		InFlight: func() int64 { return inFlight },
		Held:     func() int { return 4 },
		Draining: func() bool { return draining },
		Slots:    func() (int, int, int, int) { return 12, 3, 50, 2 },
	})
	want := map[string]float64{
		"hivenet_requests_in_flight":            7,
		"hivenet_requests_held":                 4,
		"hivenet_draining":                      1,
		"hivenet_forward_slots_in_use":          12,
		"hivenet_forward_slots_overflow_in_use": 3,
		"hivenet_forward_slots_overflow_limit":  50,
		"hivenet_forward_slots_waiting":         2,
	}
	check := func(when string) {
		t.Helper()
		fams, err := m.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]float64{}
		for _, f := range fams {
			if _, ok := want[f.GetName()]; ok {
				got[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
			}
		}
		for name, v := range want {
			if got[name] != v {
				t.Errorf("%s: %s = %v, want %v", when, name, got[name], v)
			}
		}
	}
	check("first scrape")
	inFlight, draining = 0, false
	want["hivenet_requests_in_flight"], want["hivenet_draining"] = 0, 0
	check("after a change")
}
