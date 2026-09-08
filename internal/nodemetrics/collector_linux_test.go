// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/procfs/blockdevice"
)

func TestReadHostSampleFromFixtures(t *testing.T) {
	root := filepath.Join("testdata", "proc")
	sample, err := readHostSample(root)
	if err != nil {
		t.Fatal(err)
	}

	if sample.logicalCPUs != 4 {
		t.Fatalf("logical CPUs = %d, want 4", sample.logicalCPUs)
	}
	if sample.cpu.User != 47.05 {
		t.Fatalf("cpu user seconds = %v, want 47.05", sample.cpu.User)
	}
	if got := memBytes(sample.mem.MemTotalBytes); got != 16384000*1024 {
		t.Fatalf("mem total = %v, want %d", got, 16384000*1024)
	}
	if got := memBytes(sample.mem.MemAvailableBytes); got != 8192000*1024 {
		t.Fatalf("mem available = %v, want %d", got, 8192000*1024)
	}

	names := deviceNames(sample.disks)
	if len(names) != 2 {
		t.Fatalf("block devices = %v, want [sda nvme0n1]", names)
	}
	if names[0] != "sda" || names[1] != "nvme0n1" {
		t.Fatalf("block devices = %v, want sda and nvme0n1 only", names)
	}
}

func TestCollectorEmitsNodeResourceMetrics(t *testing.T) {
	root := filepath.Join("testdata", "proc")
	reg := prometheus.NewRegistry()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := reg.Register(NewCollector(root, log)); err != nil {
		t.Fatal(err)
	}

	metrics, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	names := metricNames(metrics)
	for _, want := range []string{
		"kive_node_agent_node_metrics_up",
		"node_resources_cpu_usage_seconds_total",
		"node_resources_cpu_logical_cores",
		"node_resources_memory_total_bytes",
		"node_resources_memory_available_bytes",
		"node_resources_disk_reads_total",
	} {
		if !names[want] {
			t.Errorf("/metrics missing %s", want)
		}
	}

	var cpuModes int
	for _, mf := range metrics {
		if mf.GetName() != "node_resources_cpu_usage_seconds_total" {
			continue
		}
		cpuModes = len(mf.GetMetric())
	}
	if cpuModes != 8 {
		t.Fatalf("cpu mode series = %d, want 8", cpuModes)
	}

	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP kive_node_agent_node_metrics_up 1 when host procfs was read successfully on the last scrape, 0 otherwise
		# TYPE kive_node_agent_node_metrics_up gauge
		kive_node_agent_node_metrics_up 1
	`), "kive_node_agent_node_metrics_up"); err != nil {
		t.Fatalf("node_metrics_up diff:\n%s", err)
	}
}

func TestCollectorReportsZeroWhenProcMissing(t *testing.T) {
	reg := prometheus.NewRegistry()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := reg.Register(NewCollector("/nonexistent/proc/root", log)); err != nil {
		t.Fatal(err)
	}

	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP kive_node_agent_node_metrics_up 1 when host procfs was read successfully on the last scrape, 0 otherwise
		# TYPE kive_node_agent_node_metrics_up gauge
		kive_node_agent_node_metrics_up 0
	`), "kive_node_agent_node_metrics_up"); err != nil {
		t.Fatalf("node_metrics_up diff:\n%s", err)
	}
}

func deviceNames(disks []blockdevice.Diskstats) []string {
	names := make([]string, len(disks))
	for i, d := range disks {
		names[i] = d.DeviceName
	}
	return names
}

func metricNames(families []*dto.MetricFamily) map[string]bool {
	out := make(map[string]bool)
	for _, mf := range families {
		out[mf.GetName()] = true
	}
	return out
}
