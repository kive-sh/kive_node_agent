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

	"github.com/kive-sh/kive_node_agent/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/procfs/blockdevice"
)

func TestReadNodeInfoFromFixtures(t *testing.T) {
	root := filepath.Join("testdata", "proc")
	info := readNodeInfo(root)

	if info.Hostname != "kive-worker-test" {
		t.Fatalf("hostname = %q, want kive-worker-test", info.Hostname)
	}
	if info.KernelVersion != "6.12.0-55.fc44.x86_64" {
		t.Fatalf("kernel_version = %q, want 6.12.0-55.fc44.x86_64", info.KernelVersion)
	}
	if info.MachineID != "aabbccddeeff00112233445566778899" {
		t.Fatalf("machine_id = %q, want aabbccddeeff00112233445566778899", info.MachineID)
	}
	if info.AgentVersion == "" {
		t.Fatal("agent_version must not be empty")
	}
}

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
	c := NewCollector(root, log)
	c.interfaceAddrs = func(name string) ([]string, error) {
		if name == "eth0" {
			return []string{"192.168.1.10"}, nil
		}
		return nil, nil
	}
	if err := reg.Register(c); err != nil {
		t.Fatal(err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	names := metrics.ParseGatheredMetricNames(families)
	for _, want := range metrics.NodeMetricNames() {
		if !names[want] {
			t.Errorf("/metrics missing %s", want)
		}
	}

	var cpuModes int
	for _, mf := range families {
		if mf.GetName() != "node_resources_cpu_usage_seconds_total" {
			continue
		}
		cpuModes = len(mf.GetMetric())
	}
	if cpuModes != 8 {
		t.Fatalf("cpu mode series = %d, want 8", cpuModes)
	}

	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP node_info Meta information about the node
		# TYPE node_info gauge
		node_info{agent_version="dev",hostname="kive-worker-test",kernel_version="6.12.0-55.fc44.x86_64",machine_id="aabbccddeeff00112233445566778899"} 1
	`), "node_info"); err != nil {
		t.Fatalf("node_info diff:\n%s", err)
	}

	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP kive_node_agent_node_metrics_up 1 when host procfs was read successfully on the last scrape, 0 otherwise
		# TYPE kive_node_agent_node_metrics_up gauge
		kive_node_agent_node_metrics_up 1
	`), "kive_node_agent_node_metrics_up"); err != nil {
		t.Fatalf("node_metrics_up diff:\n%s", err)
	}

	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP node_net_received_bytes_total The total number of bytes received
		# TYPE node_net_received_bytes_total counter
		node_net_received_bytes_total{interface="eth0"} 1e+09
		node_net_received_bytes_total{interface="ens1"} 0
		# HELP node_net_transmitted_bytes_total The total number of bytes transmitted
		# TYPE node_net_transmitted_bytes_total counter
		node_net_transmitted_bytes_total{interface="eth0"} 2e+09
		node_net_transmitted_bytes_total{interface="ens1"} 0
		# HELP node_net_received_packets_total The total number of packets received
		# TYPE node_net_received_packets_total counter
		node_net_received_packets_total{interface="eth0"} 5e+06
		node_net_received_packets_total{interface="ens1"} 0
		# HELP node_net_transmitted_packets_total The total number of packets transmitted
		# TYPE node_net_transmitted_packets_total counter
		node_net_transmitted_packets_total{interface="eth0"} 3e+06
		node_net_transmitted_packets_total{interface="ens1"} 0
		# HELP node_net_interface_up Status of the interface (0:down, 1:up)
		# TYPE node_net_interface_up gauge
		node_net_interface_up{interface="eth0"} 1
		node_net_interface_up{interface="ens1"} 0
		# HELP node_net_interface_ip IP address assigned to the interface
		# TYPE node_net_interface_ip gauge
		node_net_interface_ip{interface="eth0",ip="192.168.1.10"} 1
	`), "node_net_received_bytes_total", "node_net_transmitted_bytes_total",
		"node_net_received_packets_total", "node_net_transmitted_packets_total",
		"node_net_interface_up", "node_net_interface_ip"); err != nil {
		t.Fatalf("node_net_* diff:\n%s", err)
	}
}

func TestCollectorReportsZeroWhenProcMissing(t *testing.T) {
	reg := prometheus.NewRegistry()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := reg.Register(NewCollector("/nonexistent/proc/root", log)); err != nil {
		t.Fatal(err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	var nodeInfoFound bool
	for _, mf := range families {
		if mf.GetName() != "node_info" {
			continue
		}
		nodeInfoFound = true
		if len(mf.GetMetric()) != 1 {
			t.Fatalf("node_info series = %d, want 1", len(mf.GetMetric()))
		}
		labels := mf.GetMetric()[0].GetLabel()
		got := map[string]string{}
		for _, l := range labels {
			got[l.GetName()] = l.GetValue()
		}
		if got["agent_version"] != "dev" {
			t.Fatalf("agent_version = %q, want dev", got["agent_version"])
		}
		if got["kernel_version"] != "" {
			t.Fatalf("kernel_version = %q, want empty", got["kernel_version"])
		}
		if got["machine_id"] != "" {
			t.Fatalf("machine_id = %q, want empty", got["machine_id"])
		}
		if got["hostname"] == "" {
			t.Fatal("hostname must fall back to os.Hostname() when proc files are missing")
		}
	}
	if !nodeInfoFound {
		t.Fatal("node_info missing when proc root is absent")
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
