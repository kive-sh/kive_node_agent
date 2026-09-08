// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestParseCgroupFileV1(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "proc", "12345", "cgroup"))
	if err != nil {
		t.Fatal(err)
	}
	cg := parseCgroupFile(data)
	if cg == nil {
		t.Fatal("nil cgroup")
	}
	if cg.unified() {
		t.Fatal("expected v1 mode")
	}
	if cg.v1["cpu"] != "/docker/cafebabe" {
		t.Fatalf("cpu path = %q", cg.v1["cpu"])
	}
}

func TestParseCgroupFileV2(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "proc", "54321", "cgroup"))
	if err != nil {
		t.Fatal(err)
	}
	cg := parseCgroupFile(data)
	if cg == nil {
		t.Fatal("nil cgroup")
	}
	if !cg.unified() {
		t.Fatal("expected v2 mode")
	}
	if cg.v2 != "/system.slice/docker-cafebabe.scope" {
		t.Fatalf("v2 path = %q", cg.v2)
	}
}

func TestResolveCgroupRelPath(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	got := resolveCgroupRelPath(root, "/../docker-cafebabe.scope")
	want := "/system.slice/docker-cafebabe.scope"
	if got != want {
		t.Fatalf("resolve = %q, want %q", got, want)
	}
}

func TestReadCPUStatV1Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v1")
	cg := &cgroupPaths{v1: map[string]string{
		"cpu":     "/docker/cafebabe",
		"cpuacct": "/docker/cafebabe",
	}}
	cpu, err := readCPUStatV1(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if cpu.UsageSeconds != 12 {
		t.Fatalf("usage = %v, want 12", cpu.UsageSeconds)
	}
	if cpu.ThrottledTimeSeconds != 5 {
		t.Fatalf("throttled = %v, want 5", cpu.ThrottledTimeSeconds)
	}
	if cpu.LimitCores != 2 {
		t.Fatalf("limit = %v, want 2", cpu.LimitCores)
	}
}

func TestReadMemoryStatV1Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v1")
	cg := &cgroupPaths{v1: map[string]string{"memory": "/docker/cafebabe"}}
	mem, err := readMemoryStatV1(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if mem.RSS != 9216 {
		t.Fatalf("rss = %d, want 9216", mem.RSS)
	}
	if mem.Cache != 4096 {
		t.Fatalf("cache = %d, want 4096", mem.Cache)
	}
	if mem.Limit != 268435456 {
		t.Fatalf("limit = %d", mem.Limit)
	}
}

func TestReadOOMKillsV1Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v1")
	cg := &cgroupPaths{v1: map[string]string{"memory": "/docker/cafebabe"}}
	oom, err := readOOMKillsV1(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if oom != 3 {
		t.Fatalf("oom_kill = %d, want 3", oom)
	}
}

func TestReadIOStatV1Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v1")
	cg := &cgroupPaths{v1: map[string]string{"blkio": "/docker/cafebabe"}}
	io, err := readIOStatV1(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	s := io["8:0"]
	if s.ReadOps != 100 || s.WriteOps != 50 || s.ReadBytes != 1048576 || s.WrittenBytes != 524288 {
		t.Fatalf("8:0 io = %+v", s)
	}
}

func TestReadCPUStatV2Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	cg := &cgroupPaths{v2: "/system.slice/docker-cafebabe.scope"}
	cpu, err := readCPUStatV2(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if cpu.UsageSeconds != 8 {
		t.Fatalf("usage = %v, want 8", cpu.UsageSeconds)
	}
	if cpu.LimitCores != 4 {
		t.Fatalf("limit = %v, want 4", cpu.LimitCores)
	}
}

func TestReadMemoryStatV2Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	cg := &cgroupPaths{v2: "/system.slice/docker-cafebabe.scope"}
	mem, err := readMemoryStatV2(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if mem.RSS != 18432 {
		t.Fatalf("rss = %d, want 18432", mem.RSS)
	}
	if mem.Limit != 134217728 {
		t.Fatalf("limit = %d", mem.Limit)
	}
}

func TestReadOOMKillsV2Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	cg := &cgroupPaths{v2: "/system.slice/docker-cafebabe.scope"}
	oom, err := readOOMKillsV2(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if oom != 7 {
		t.Fatalf("oom_kill = %d, want 7", oom)
	}
}

func TestReadIOStatV2Fixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	cg := &cgroupPaths{v2: "/system.slice/docker-cafebabe.scope"}
	io, err := readIOStatV2(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	s := io["8:0"]
	if s.ReadOps != 10 || s.WriteOps != 5 || s.ReadBytes != 2048 || s.WrittenBytes != 1024 {
		t.Fatalf("8:0 io = %+v", s)
	}
}

func TestReadPSIFixture(t *testing.T) {
	root := filepath.Join("testdata", "cgroup-v2")
	cg := &cgroupPaths{v2: "/system.slice/docker-cafebabe.scope"}
	psi, err := readPSI(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if psi.CPUSome != 3 || psi.CPUFull != 1 {
		t.Fatalf("cpu psi = %+v", psi)
	}
	if psi.MemorySome != 6 || psi.MemoryFull != 2 {
		t.Fatalf("memory psi = %+v", psi)
	}
	if psi.IOSome != 9 || psi.IOFull != 3 {
		t.Fatalf("io psi = %+v", psi)
	}
}

func TestParseMountinfoLine(t *testing.T) {
	line := "36 35 8:1 / / rw,relatime - ext4 /dev/sda1 rw"
	m, ok := parseMountinfoLine(line)
	if !ok {
		t.Fatal("parse failed")
	}
	if m.majorMinor != "8:1" || m.mountPoint != "/" || m.device != "sda1" || m.fsType != "ext4" {
		t.Fatalf("mount = %+v", m)
	}
}

func TestCollectorDescribe(t *testing.T) {
	c := &Collector{}
	ch := make(chan *prometheus.Desc, 32)
	go func() {
		c.Describe(ch)
		close(ch)
	}()
	names := map[string]bool{}
	for d := range ch {
		names[d.String()] = true
	}
	for _, want := range []string{
		"container_resources_cpu_usage_seconds_total",
		"container_resources_io_pressure_waiting_seconds_total",
		"container_info",
		"container_restarts_total",
		"kive_node_agent_container_metrics_up",
	} {
		found := false
		for k := range names {
			if strings.Contains(k, want) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Describe missing %s", want)
		}
	}
}
