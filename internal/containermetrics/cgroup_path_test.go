// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import "testing"

func TestCgroupPathJoin(t *testing.T) {
	got := cgroupPath("/host/sys/fs/cgroup", "/system.slice/docker.scope", "cpu.stat")
	want := "/host/sys/fs/cgroup/system.slice/docker.scope/cpu.stat"
	if got != want {
		t.Fatalf("cgroupPath = %q, want %q", got, want)
	}
	got = cgroupPath("/sys/fs/cgroup", "cpu", "/docker/abc", "cpu.stat")
	want = "/sys/fs/cgroup/cpu/docker/abc/cpu.stat"
	if got != want {
		t.Fatalf("v1 cgroupPath = %q, want %q", got, want)
	}
}
