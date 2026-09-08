// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
	"path/filepath"
	"testing"
)

// TestReadCPUStatV2Host verifies cgroup path joining against the live cgroupfs
// mount when available (skipped in CI without cgroup access).
func TestReadCPUStatV2Host(t *testing.T) {
	root := "/sys/fs/cgroup"
	if _, err := os.Stat(root); err != nil {
		t.Skip("host cgroupfs not available")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Skip(err)
	}
	var scope string
	for _, e := range entries {
		if e.IsDir() && e.Name() == "system.slice" {
			slice, err := os.ReadDir(filepath.Join(root, "system.slice"))
			if err != nil {
				t.Skip(err)
			}
			for _, c := range slice {
				if c.IsDir() {
					scope = filepath.Join("system.slice", c.Name())
					break
				}
			}
			break
		}
	}
	if scope == "" {
		t.Skip("no docker scope cgroup found")
	}
	cg := &cgroupPaths{v2: "/" + scope}
	cpu, err := readCPUStatV2(root, cg)
	if err != nil {
		t.Fatal(err)
	}
	if cpu.UsageSeconds <= 0 {
		t.Fatalf("expected positive cpu usage, got %v", cpu.UsageSeconds)
	}
}
