// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logging

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// WriterStat is a point-in-time view of one named BoundedWriter, read on
// every scrape by Collector.
type WriterStat struct {
	Name         string
	DroppedLines int64
	DroppedBytes int64
	WriteErrors  int64
	QueuedLines  int
	Capacity     int
	Ready        bool
}

var (
	registryMu sync.RWMutex
	registry   = map[string]*BoundedWriter{}
)

// Register records w under name ("audit", "access", "stdlib", "golog") so
// Collector can export its drop/write-error counts. Registering a name again
// replaces the previous writer (tests and a re-created HTTP server).
func Register(name string, w *BoundedWriter) {
	registryMu.Lock()
	registry[name] = w
	registryMu.Unlock()
}

// Stats returns one WriterStat per registered writer.
func Stats() []WriterStat {
	registryMu.RLock()
	defer registryMu.RUnlock()
	out := make([]WriterStat, 0, len(registry))
	for name, w := range registry {
		if w == nil {
			continue
		}
		out = append(out, WriterStat{
			Name:         name,
			DroppedLines: w.DroppedLines(),
			DroppedBytes: w.DroppedBytes(),
			WriteErrors:  w.WriteErrors(),
			QueuedLines:  w.QueuedLines(),
			Capacity:     w.Capacity(),
			Ready:        w.Ready(),
		})
	}
	return out
}

// Collector exports every registered log writer's health:
//
//	hivenet_log_dropped_lines_total{log}   lines dropped (full queue/closed/error)
//	hivenet_log_dropped_bytes_total{log}   bytes dropped
//	hivenet_log_write_errors_total{log}    underlying write failures
//	hivenet_log_queued_lines{log}          lines waiting for the drain
//	hivenet_log_capacity_lines{log}        queue size
//	hivenet_log_ready{log}                 1 when the writer can take lines
//
// A non-zero dropped/error counter means the drain is stalled or the sink is
// failing; hivenet_log_ready{log="audit"} == 0 means the router is rejecting
// requests (503) to avoid serving ones it cannot record.
type Collector struct {
	droppedLines *prometheus.Desc
	droppedBytes *prometheus.Desc
	writeErrors  *prometheus.Desc
	queued       *prometheus.Desc
	capacity     *prometheus.Desc
	ready        *prometheus.Desc
}

// NewCollector returns a Collector over the writers registered with Register.
func NewCollector() *Collector {
	return &Collector{
		droppedLines: prometheus.NewDesc("hivenet_log_dropped_lines_total",
			"Log lines dropped because the bounded queue was full, the writer was closed, or the sink write failed.", []string{"log"}, nil),
		droppedBytes: prometheus.NewDesc("hivenet_log_dropped_bytes_total",
			"Bytes of log lines dropped by the bounded writer.", []string{"log"}, nil),
		writeErrors: prometheus.NewDesc("hivenet_log_write_errors_total",
			"Underlying sink write failures; the writer keeps trying the next line.", []string{"log"}, nil),
		queued: prometheus.NewDesc("hivenet_log_queued_lines",
			"Log lines waiting for the drain goroutine.", []string{"log"}, nil),
		capacity: prometheus.NewDesc("hivenet_log_capacity_lines",
			"Queue size of the bounded log writer.", []string{"log"}, nil),
		ready: prometheus.NewDesc("hivenet_log_ready",
			"1 when the bounded log writer can accept lines without dropping (audit uses it as an admission gate).", []string{"log"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.droppedLines
	ch <- c.droppedBytes
	ch <- c.writeErrors
	ch <- c.queued
	ch <- c.capacity
	ch <- c.ready
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	for _, s := range Stats() {
		ch <- prometheus.MustNewConstMetric(c.droppedLines, prometheus.CounterValue, float64(s.DroppedLines), s.Name)
		ch <- prometheus.MustNewConstMetric(c.droppedBytes, prometheus.CounterValue, float64(s.DroppedBytes), s.Name)
		ch <- prometheus.MustNewConstMetric(c.writeErrors, prometheus.CounterValue, float64(s.WriteErrors), s.Name)
		ch <- prometheus.MustNewConstMetric(c.queued, prometheus.GaugeValue, float64(s.QueuedLines), s.Name)
		ch <- prometheus.MustNewConstMetric(c.capacity, prometheus.GaugeValue, float64(s.Capacity), s.Name)
		ready := 0.0
		if s.Ready {
			ready = 1
		}
		ch <- prometheus.MustNewConstMetric(c.ready, prometheus.GaugeValue, ready, s.Name)
	}
}
