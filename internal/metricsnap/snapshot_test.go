// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package metricsnap

import (
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type mockCollector struct {
	collects atomic.Int64
	up       prometheus.Desc
}

func newMockCollector() *mockCollector {
	return &mockCollector{
		up: *prometheus.NewDesc("mock_up", "mock up gauge", nil, nil),
	}
}

func (m *mockCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- &m.up
}

func (m *mockCollector) Collect(ch chan<- prometheus.Metric) {
	m.collects.Add(1)
	ch <- prometheus.MustNewConstMetric(&m.up, prometheus.GaugeValue, 1)
}

func TestCollectDoesNotCallInner(t *testing.T) {
	inner := newMockCollector()
	snap := New(inner)
	snap.Sample()

	if inner.collects.Load() != 1 {
		t.Fatalf("sample collects = %d, want 1", inner.collects.Load())
	}

	ch := make(chan prometheus.Metric, 8)
	snap.Collect(ch)
	close(ch)
	for range ch {
	}

	if inner.collects.Load() != 1 {
		t.Fatalf("after Collect, inner collects = %d, want still 1", inner.collects.Load())
	}
}

func TestOverlappingSampleIsSkipped(t *testing.T) {
	inner := newSlowCollector()
	snap := New(inner)

	done := make(chan struct{})
	go func() {
		defer close(done)
		snap.Sample()
	}()
	<-inner.entered

	snap.Sample()

	if got := inner.collects.Load(); got != 1 {
		t.Fatalf("collects = %d, want 1 (second sample skipped)", got)
	}
	close(inner.release)
	<-done
}

type slowCollector struct {
	mockCollector
	entered chan struct{}
	release chan struct{}
}

func newSlowCollector() *slowCollector {
	return &slowCollector{
		mockCollector: *newMockCollector(),
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}
}

func (m *slowCollector) Collect(ch chan<- prometheus.Metric) {
	m.collects.Add(1)
	close(m.entered)
	<-m.release
	ch <- prometheus.MustNewConstMetric(&m.up, prometheus.GaugeValue, 1)
}

func TestFailedSampleReplacesSnapshot(t *testing.T) {
	ok := newMockCollector()
	snap := New(ok)
	snap.Sample()

	fail := newFailCollector()
	snap = New(fail)
	snap.Sample()

	if got := gaugeValue(t, snap); got != 0 {
		t.Fatalf("gauge value = %v, want 0 after failed sample", got)
	}
}

func gaugeValue(t *testing.T, c prometheus.Collector) float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 8)
	c.Collect(ch)
	close(ch)
	m, ok := <-ch
	if !ok {
		t.Fatal("no metrics emitted")
	}
	var dm dto.Metric
	if err := m.Write(&dm); err != nil {
		t.Fatal(err)
	}
	return dm.GetGauge().GetValue()
}

type failCollector struct {
	up prometheus.Desc
}

func newFailCollector() *failCollector {
	return &failCollector{up: *prometheus.NewDesc("mock_up", "mock up gauge", nil, nil)}
}

func (f *failCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- &f.up
}

func (f *failCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(&f.up, prometheus.GaugeValue, 0)
}
