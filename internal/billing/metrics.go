// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import "github.com/prometheus/client_golang/prometheus"

type gateMetrics struct {
	lookups        *prometheus.CounterVec
	denials        *prometheus.CounterVec
	cuts           *prometheus.CounterVec
	finals         *prometheus.CounterVec
	pushEvents     *prometheus.CounterVec
	pushUp         prometheus.Gauge
	pushSilent     prometheus.Counter
	pushBad        prometheus.Counter
	staleSnapshots prometheus.Counter
	priced         prometheus.Gauge
	resynced       prometheus.Counter
	cached         prometheus.Gauge
	drainUp        prometheus.Gauge
	drained        prometheus.Counter
	drainFailed    prometheus.Counter
	drainLag       prometheus.Gauge
	buffered       prometheus.Gauge
	replayed       prometheus.Counter
	spoolErrors    prometheus.Counter
	unpriced       prometheus.Counter
	noPrices       prometheus.Counter
	discarded      prometheus.Counter
	bufferDropped  prometheus.Counter
}

func newGateMetrics() *gateMetrics {
	const ns = "hivenet_billing"
	m := &gateMetrics{
		lookups: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "lookups_total",
			Help: "Lookups to the billing service, by result (ok, refresh, unknown, failed)."}, []string{"result"}),
		denials: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "denials_total",
			Help: "Requests refused by billing, by reason. billing_unavailable is a fail-closed refusal: alert on it."}, []string{"reason"}),
		cuts: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "stream_cuts_total",
			Help: "Running requests stopped by billing, by reason."}, []string{"reason"}),
		finals: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "requests_finished_total",
			Help: "Final usage records, by outcome."}, []string{"outcome"}),
		pushEvents: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "push_events_total",
			Help: "State changes pushed by the billing service, by event."}, []string{"event"}),
		pushUp: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "push_stream_up",
			Help: "1 while the push stream is connected."}),
		pushSilent: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "push_stream_silent_total",
			Help: "Push streams dropped by the watchdog after a silence."}),
		pushBad: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "push_events_invalid_total",
			Help: "Push lines that could not be parsed."}),
		priced: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "price_table_entries",
			Help: "Entries in the price table the billing service sent (0: none yet; local spend is counted at the unpriced token cost)."}),
		staleSnapshots: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "stale_snapshots_total",
			Help: "States ignored because a newer version was cached."}),
		resynced: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "resynced_users_total",
			Help: "Users re-sent to the billing service after a push reconnect."}),
		cached: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "cached_users",
			Help: "Users in the authorization cache."}),
		drainUp: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "usage_drain_up",
			Help: "1 while the last usage drain was acknowledged."}),
		drained: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "usage_records_drained_total",
			Help: "Usage records acknowledged by the billing service."}),
		drainFailed: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "usage_drain_failures_total",
			Help: "Usage drains that failed."}),
		drainLag: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "usage_drain_lag_seconds",
			Help: "Age of the oldest usage record not yet acknowledged, at the last drain (0 once all are acked)."}),
		buffered: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "usage_buffered_records",
			Help: "Usage records held while the billing service is unreachable (compacted)."}),
		replayed: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "usage_spool_replayed_total",
			Help: "Records read back from the usage spool at start."}),
		spoolErrors: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "usage_spool_errors_total",
			Help: "Failed writes to the usage spool."}),
		unpriced: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "unpriced_charges_total",
			Help: "Charges counted at the unpriced token cost because the service sent no price for the model. Alert on it: the contract requires prices."}),
		noPrices: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "states_without_prices_total",
			Help: "States from the billing service that carried no price table (the contract requires one)."}),
		discarded: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "requests_discarded_total",
			Help: "Admitted requests ended without billing: never sent to a backend, or answered by the customer's own provider (BYOK)."}),
		bufferDropped: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "usage_buffer_dropped_total",
			Help: "Records dropped from the outage buffer at its cap (oldest running counts first)."}),
	}
	m.drainUp.Set(1)
	return m
}

// Collectors returns the gate's metrics, to register on the router's registry.
func (g *Gate) Collectors() []prometheus.Collector {
	m := g.m
	return []prometheus.Collector{m.lookups, m.denials, m.cuts, m.finals, m.pushEvents, m.pushUp,
		m.pushSilent, m.pushBad, m.staleSnapshots, m.priced, m.resynced, m.cached, m.drainUp, m.drained,
		m.drainFailed, m.drainLag, m.buffered, m.replayed, m.spoolErrors, m.unpriced, m.noPrices, m.discarded,
		m.bufferDropped}
}
