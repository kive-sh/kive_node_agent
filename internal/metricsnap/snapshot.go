// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package metricsnap stages Prometheus collector output so /metrics can serve
// a recent sample without running discovery or procfs I/O on the request path.
package metricsnap

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Snapshot wraps a collector, samples it on a ticker, and serves the last
// successful gather from Collect.
type Snapshot struct {
	inner prometheus.Collector

	mu      sync.RWMutex
	metrics []prometheus.Metric

	sampling atomic.Bool
}

// New builds a snapshot holder around inner. Register the returned value with
// a Prometheus registry, not inner.
func New(inner prometheus.Collector) *Snapshot {
	return &Snapshot{inner: inner}
}

// Describe forwards descriptor registration to the inner collector.
func (s *Snapshot) Describe(ch chan<- *prometheus.Desc) {
	if d, ok := s.inner.(interface{ Describe(chan<- *prometheus.Desc) }); ok {
		d.Describe(ch)
		return
	}
	prometheus.DescribeByCollect(s.inner, ch)
}

// Collect emits the last staged sample. It never calls the inner collector.
func (s *Snapshot) Collect(ch chan<- prometheus.Metric) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, m := range s.metrics {
		ch <- m
	}
}

// Sample gathers a fresh snapshot from the inner collector. Overlapping calls
// are skipped so a slow sample does not pile up behind the ticker.
func (s *Snapshot) Sample() {
	if !s.sampling.CompareAndSwap(false, true) {
		return
	}
	defer s.sampling.Store(false)

	metrics := gather(s.inner)

	s.mu.Lock()
	s.metrics = metrics
	s.mu.Unlock()
}

// Run samples on interval until ctx is cancelled.
func (s *Snapshot) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Sample()
		}
	}
}

func gather(c prometheus.Collector) []prometheus.Metric {
	ch := make(chan prometheus.Metric)
	done := make(chan struct{})
	var metrics []prometheus.Metric
	go func() {
		for m := range ch {
			metrics = append(metrics, m)
		}
		close(done)
	}()
	c.Collect(ch)
	close(ch)
	<-done
	return metrics
}
