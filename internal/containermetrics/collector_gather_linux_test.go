// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

const testContainerID = "/docker/cafebabe"

func testDiskMounts() []diskMount {
	return []diskMount{{
		MajorMinor: "8:0",
		MountPoint: "/",
		Device:     "sda1",
		Volume:     "",
		SizeBytes:  1024,
		UsedBytes:  512,
	}}
}

func testCollector(t *testing.T, pid int, cgroupSubdir string) *Collector {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := NewCollector(nil, nil,
		filepath.Join("testdata", "proc"),
		filepath.Join("testdata", cgroupSubdir),
		log,
	)
	c.list = func(context.Context, *client.Client, *regexp.Regexp, string) ([]containerTarget, error) {
		return []containerTarget{{
			ResourceID: testContainerID,
			PID:        pid,
			Image:      "alpine:3.20",
			StartedAt:  "2026-01-01T00:00:00.000000000Z",
		}}, nil
	}
	c.delays = func([]int) delayTotals {
		return delayTotals{CPUDelaySeconds: 1.5, BlkDelaySeconds: 0.25}
	}
	c.readMounts = func(string, int) ([]diskMount, error) {
		return testDiskMounts(), nil
	}
	return c
}

func gatherCollector(t *testing.T, c *Collector) []*dto.MetricFamily {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatal(err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	return families
}

func TestCollectorGatherV1EmitsEveryMetric(t *testing.T) {
	c := testCollector(t, 12345, "cgroup-v1")
	names := metrics.ParseGatheredMetricNames(gatherCollector(t, c))

	required := append([]string{}, metrics.ContainerMetricNames()...)
	if absent := metrics.Missing(names, required); len(absent) > 0 {
		t.Fatalf("missing v1 metrics: %v", absent)
	}
}

func TestCollectorGatherV2EmitsEveryMetricIncludingPSI(t *testing.T) {
	c := testCollector(t, 54321, "cgroup-v2")
	names := metrics.ParseGatheredMetricNames(gatherCollector(t, c))

	required := append([]string{}, metrics.ContainerMetricNames()...)
	required = append(required, metrics.ContainerPSIMetricNames()...)
	if absent := metrics.Missing(names, required); len(absent) > 0 {
		t.Fatalf("missing v2 metrics: %v", absent)
	}
}

func TestCollectorGatherV1FixtureValues(t *testing.T) {
	c := testCollector(t, 12345, "cgroup-v1")
	families := gatherCollector(t, c)
	byName := mapFamilies(families)

	assertGauge(t, byName, "container_resources_memory_rss_bytes", 9216)
	assertGauge(t, byName, "container_resources_memory_cache_bytes", 4096)
	assertGauge(t, byName, "container_resources_memory_limit_bytes", 268435456)
	assertCounter(t, byName, "container_resources_cpu_usage_seconds_total", 12)
	assertCounter(t, byName, "container_resources_cpu_throttled_seconds_total", 5)
	assertGauge(t, byName, "container_resources_cpu_limit_cores", 2)
	assertCounter(t, byName, "container_oom_kills_total", 3)
	assertCounter(t, byName, "container_resources_cpu_delay_seconds_total", 1.5)
	assertCounter(t, byName, "container_resources_disk_delay_seconds_total", 0.25)
	assertGauge(t, byName, "kive_node_agent_container_metrics_up", 1)
}

func TestCollectorGatherV2FixtureValues(t *testing.T) {
	c := testCollector(t, 54321, "cgroup-v2")
	families := gatherCollector(t, c)
	byName := mapFamilies(families)

	assertGauge(t, byName, "container_resources_memory_rss_bytes", 18432)
	assertGauge(t, byName, "container_resources_memory_limit_bytes", 134217728)
	assertCounter(t, byName, "container_resources_cpu_usage_seconds_total", 8)
	assertGauge(t, byName, "container_resources_cpu_limit_cores", 4)
	assertCounter(t, byName, "container_oom_kills_total", 7)
	assertCounter(t, byName, "container_resources_cpu_pressure_waiting_seconds_total", 3, "kind", "some")
	assertCounter(t, byName, "container_resources_cpu_pressure_waiting_seconds_total", 1, "kind", "full")
	assertCounter(t, byName, "container_resources_io_pressure_waiting_seconds_total", 9, "kind", "some")
}

func TestCollectorRestartCountIncrementsOnStartedAtChange(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := NewCollector(nil, nil, filepath.Join("testdata", "proc"), filepath.Join("testdata", "cgroup-v1"), log)
	started := "2026-01-01T00:00:00.000000000Z"
	c.list = func(context.Context, *client.Client, *regexp.Regexp, string) ([]containerTarget, error) {
		return []containerTarget{{
			ResourceID: testContainerID,
			PID:        12345,
			Image:      "alpine:3.20",
			StartedAt:  started,
		}}, nil
	}
	c.delays = func([]int) delayTotals { return delayTotals{} }
	c.readMounts = func(string, int) ([]diskMount, error) { return testDiskMounts(), nil }

	gather := func() float64 {
		for _, mf := range gatherCollector(t, c) {
			if mf.GetName() != "container_restarts_total" {
				continue
			}
			return mf.GetMetric()[0].GetCounter().GetValue()
		}
		t.Fatal("container_restarts_total missing")
		return 0
	}

	if got := gather(); got != 0 {
		t.Fatalf("initial restarts = %v, want 0", got)
	}
	started = "2026-01-02T00:00:00.000000000Z"
	if got := gather(); got != 1 {
		t.Fatalf("after restart restarts = %v, want 1", got)
	}
}

func mapFamilies(families []*dto.MetricFamily) map[string]*dto.MetricFamily {
	out := make(map[string]*dto.MetricFamily, len(families))
	for _, mf := range families {
		out[mf.GetName()] = mf
	}
	return out
}

func assertGauge(t *testing.T, byName map[string]*dto.MetricFamily, name string, want float64, labelPairs ...string) {
	t.Helper()
	mf, ok := byName[name]
	if !ok {
		t.Fatalf("metric %s missing", name)
	}
	for _, m := range mf.GetMetric() {
		if !labelsMatch(m, labelPairs...) {
			continue
		}
		if got := m.GetGauge().GetValue(); got != want {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
		return
	}
	t.Fatalf("%s: no series matching labels %v", name, labelPairs)
}

func assertCounter(t *testing.T, byName map[string]*dto.MetricFamily, name string, want float64, labelPairs ...string) {
	t.Helper()
	mf, ok := byName[name]
	if !ok {
		t.Fatalf("metric %s missing", name)
	}
	for _, m := range mf.GetMetric() {
		if !labelsMatch(m, labelPairs...) {
			continue
		}
		if got := m.GetCounter().GetValue(); got != want {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
		return
	}
	t.Fatalf("%s: no series matching labels %v", name, labelPairs)
}

func labelsMatch(m *dto.Metric, labelPairs ...string) bool {
	if len(labelPairs) == 0 {
		return true
	}
	if len(labelPairs)%2 != 0 {
		panic("labelsMatch: odd number of label args")
	}
	have := map[string]string{}
	for _, lp := range m.GetLabel() {
		have[lp.GetName()] = lp.GetValue()
	}
	for i := 0; i < len(labelPairs); i += 2 {
		if have[labelPairs[i]] != labelPairs[i+1] {
			return false
		}
	}
	return true
}
