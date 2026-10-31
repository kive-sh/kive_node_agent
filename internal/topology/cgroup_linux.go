// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package topology

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// cgroupID returns the kernel cgroup id bpf_get_current_cgroup_id reports.
// The id is the first 8 bytes of the cgroupfs file handle.
func cgroupID(path string) (uint64, error) {
	fh, _, err := unix.NameToHandleAt(unix.AT_FDCWD, path, 0)
	if err != nil {
		return 0, fmt.Errorf("cgroup id %s: %w", path, err)
	}
	raw := fh.Bytes()
	if len(raw) < 8 {
		return 0, fmt.Errorf("cgroup id %s: short file handle", path)
	}
	return binary.LittleEndian.Uint64(raw[:8]), nil
}

func containerCgroupDir(procRoot, cgroupRoot string, pid int) (string, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return "", err
	}
	var rel string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 3)
		if len(parts) < 3 {
			continue
		}
		path := parts[2]
		if path == "" || path == "/" {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			rel = path
			break
		}
		if rel == "" && (strings.Contains(parts[1], "memory") || strings.Contains(parts[1], "cpu")) {
			rel = path
		}
	}
	if rel == "" {
		return "", fmt.Errorf("pid %d has no cgroup path", pid)
	}
	dir := resolveCgroupDir(cgroupRoot, rel)
	if dir == "" {
		return "", fmt.Errorf("pid %d cgroup %s is not under %s", pid, rel, cgroupRoot)
	}
	return dir, nil
}

func resolveCgroupDir(root, raw string) string {
	raw = normalizePath(raw)
	if raw == "" {
		return ""
	}
	base := filepath.Base(filepath.Clean(raw))
	candidates := []string{raw, "/" + strings.TrimPrefix(filepath.Clean(raw), "/")}
	if base != "" && base != "." && base != "/" {
		candidates = append(candidates, "/"+base, "/system.slice/"+base, "/user.slice/"+base)
	}
	seen := map[string]bool{}
	for _, c := range candidates {
		c = normalizePath(c)
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		dir := filepath.Join(root, strings.TrimPrefix(c, "/"))
		fi, err := os.Stat(dir)
		if err == nil && fi.IsDir() {
			return dir
		}
	}
	return ""
}

func normalizePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "/" {
		return ""
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

func readCgroupPIDs(dir string, fallback int) []int {
	data, err := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
	if err != nil {
		return []int{fallback}
	}
	var pids []int
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		pid, err := strconv.Atoi(line)
		if err != nil || pid <= 0 {
			continue
		}
		pids = append(pids, pid)
	}
	if len(pids) == 0 {
		return []int{fallback}
	}
	return pids
}

func readComm(procRoot string, pid int) string {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "comm"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func readPPID(procRoot string, pid int) uint32 {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0
	}
	text := string(data)
	i := strings.LastIndex(text, ")")
	if i < 0 || i+2 >= len(text) {
		return 0
	}
	fields := strings.Fields(text[i+2:])
	if len(fields) < 2 {
		return 0
	}
	n, err := strconv.ParseUint(fields[1], 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n)
}
