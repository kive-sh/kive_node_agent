// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type cgroupPaths struct {
	v1 map[string]string // controller -> relative path
	v2 string            // unified hierarchy path
}

const maxMemory = 1 << 62

// cgroupPath joins cgroupfs root with controller-relative paths from /proc/pid/cgroup.
// Paths in procfs start with "/", which would make filepath.Join drop the root.
func cgroupPath(root string, elems ...string) string {
	all := make([]string, 0, len(elems)+1)
	all = append(all, root)
	for _, e := range elems {
		all = append(all, strings.TrimPrefix(e, "/"))
	}
	return filepath.Join(all...)
}

func (cg *cgroupPaths) unified() bool {
	return len(cg.v1) == 0 && cg.v2 != ""
}

func parseCgroupFile(data []byte) *cgroupPaths {
	cg := &cgroupPaths{v1: map[string]string{}}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 3)
		if len(parts) < 3 {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			cg.v2 = normalizeCgroupPath(parts[2])
			continue
		}
		cgPath := normalizeCgroupPath(parts[2])
		if cgPath == "" || cgPath == "/init.scope" {
			continue
		}
		for _, controller := range strings.Split(parts[1], ",") {
			if controller == "" {
				continue
			}
			cg.v1[controller] = cgPath
		}
	}
	if len(cg.v1) == 0 && cg.v2 == "" {
		return nil
	}
	return cg
}

func normalizeCgroupPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "/" {
		return ""
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

func readCgroupPaths(procRoot, cgroupRoot string, pid int) (*cgroupPaths, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return nil, err
	}
	cg := parseCgroupFile(data)
	if cg == nil {
		return nil, os.ErrNotExist
	}
	if cg.v2 != "" {
		cg.v2 = resolveCgroupRelPath(cgroupRoot, cg.v2)
	}
	for controller, p := range cg.v1 {
		cg.v1[controller] = resolveCgroupRelPath(cgroupRoot, p)
	}
	return cg, nil
}

// resolveCgroupRelPath maps a /proc/pid/cgroup path to a directory under cgroupRoot.
// Inside a container with its own cgroup namespace, procfs paths are often relative
// (for example 0::/../docker-<id>.scope) even with pid:host.
func resolveCgroupRelPath(cgroupRoot, raw string) string {
	raw = normalizeCgroupPath(raw)
	if raw == "" {
		return ""
	}
	candidates := []string{
		raw,
		"/" + strings.TrimPrefix(filepath.Clean(raw), "/"),
	}
	base := filepath.Base(filepath.Clean(raw))
	if base != "" && base != "." {
		candidates = append(candidates,
			"/"+base,
			"/system.slice/"+base,
			"/user.slice/"+base,
		)
	}
	seen := map[string]bool{}
	for _, c := range candidates {
		c = normalizeCgroupPath(c)
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		if cgroupDirExists(cgroupRoot, c) {
			return c
		}
	}
	return raw
}

func cgroupDirExists(cgroupRoot, rel string) bool {
	fi, err := os.Stat(cgroupPath(cgroupRoot, rel))
	return err == nil && fi.IsDir()
}

func readVariablesFromFile(filePath string) (map[string]uint64, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	res := map[string]uint64{}
	for _, line := range strings.Split(string(data), "\n") {
		parts := strings.Fields(line)
		if len(parts) != 2 {
			continue
		}
		v, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			continue
		}
		res[parts[0]] = v
	}
	return res, nil
}

func readUintFromFile(filePath string) (uint64, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return 0, err
	}
	text := strings.TrimSpace(string(data))
	if text == "" || text == "max" {
		return 0, nil
	}
	return strconv.ParseUint(text, 10, 64)
}

func readIntFromFile(filePath string) (int64, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
}

func readPIDs(cgroupRoot, relPath, procRoot string, pid int, cg *cgroupPaths) ([]int, error) {
	var procsPath string
	if cg.unified() {
		procsPath = cgroupPath(cgroupRoot, cg.v2, "cgroup.procs")
	} else if p := cg.v1["memory"]; p != "" {
		procsPath = cgroupPath(cgroupRoot, "memory", p, "cgroup.procs")
	} else if p := cg.v1["cpu"]; p != "" {
		procsPath = cgroupPath(cgroupRoot, "cpu", p, "cgroup.procs")
	} else if p := cg.v1["cpuacct"]; p != "" {
		procsPath = cgroupPath(cgroupRoot, "cpuacct", p, "tasks")
	}
	if procsPath == "" {
		return []int{pid}, nil
	}
	data, err := os.ReadFile(procsPath)
	if err != nil {
		return []int{pid}, err
	}
	var pids []int
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		p, err := strconv.Atoi(line)
		if err != nil || p <= 0 {
			continue
		}
		pids = append(pids, p)
	}
	if len(pids) == 0 {
		return []int{pid}, nil
	}
	return pids, nil
}
