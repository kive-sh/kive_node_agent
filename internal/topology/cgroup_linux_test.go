// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package topology

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadProcIdentity(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "15")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "comm"), []byte("postgres\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stat := "15 (postgres) S 1 15 15 0 -1 4194560 0 0 0 0 0 0 0 0 20 0 1 0 1 0 0 18446744073709551615 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0 0 0 0 0 0 0 0 0\n"
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := readComm(root, 15); got != "postgres" {
		t.Fatalf("comm = %q", got)
	}
	if got := readPPID(root, 15); got != 1 {
		t.Fatalf("ppid = %d", got)
	}
}

func TestCgroupIDOfRootIsStable(t *testing.T) {
	id, err := cgroupID("/sys/fs/cgroup")
	if err != nil {
		t.Skip(err)
	}
	if id == 0 {
		t.Fatal("cgroup id is 0")
	}
	again, err := cgroupID("/sys/fs/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	if again != id {
		t.Fatalf("cgroup id changed %d -> %d", id, again)
	}
}
