// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

func readCPUStatV2(cgroupRoot string, cg *cgroupPaths) (*cpuStat, error) {
	if cg.v2 == "" {
		return nil, os.ErrNotExist
	}
	vars, err := readVariablesFromFile(cgroupPath(cgroupRoot, cg.v2, "cpu.stat"))
	if err != nil {
		return nil, err
	}
	res := &cpuStat{
		UsageSeconds:         float64(vars["usage_usec"]) / 1e6,
		ThrottledTimeSeconds: float64(vars["throttled_usec"]) / 1e6,
	}
	payload, err := os.ReadFile(cgroupPath(cgroupRoot, cg.v2, "cpu.max"))
	if err != nil {
		if os.IsNotExist(err) {
			return res, nil
		}
		return nil, err
	}
	data := strings.TrimSpace(string(payload))
	parts := strings.Fields(data)
	if len(parts) != 2 || parts[0] == "max" {
		return res, nil
	}
	quotaUs, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid cpu.max quota %q: %w", parts[0], err)
	}
	periodUs, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid cpu.max period %q: %w", parts[1], err)
	}
	if periodUs > 0 {
		res.LimitCores = float64(quotaUs) / float64(periodUs)
	}
	return res, nil
}

func readMemoryStatV2(cgroupRoot string, cg *cgroupPaths) (*memoryStat, error) {
	if cg.v2 == "" {
		return nil, os.ErrNotExist
	}
	vars, err := readVariablesFromFile(cgroupPath(cgroupRoot, cg.v2, "memory.stat"))
	if err != nil {
		return nil, err
	}
	limit, _ := readUintFromFile(cgroupPath(cgroupRoot, cg.v2, "memory.max"))
	return &memoryStat{
		RSS:   vars["anon"] + vars["file_mapped"],
		Cache: vars["file"],
		Limit: limit,
	}, nil
}

func readOOMKillsV2(cgroupRoot string, cg *cgroupPaths) (uint64, error) {
	if cg.v2 == "" {
		return 0, os.ErrNotExist
	}
	vars, err := readVariablesFromFile(cgroupPath(cgroupRoot, cg.v2, "memory.events"))
	if err != nil {
		return 0, err
	}
	return vars["oom_kill"], nil
}

func readIOStatV2(cgroupRoot string, cg *cgroupPaths) (map[string]ioStat, error) {
	if cg.v2 == "" {
		return nil, os.ErrNotExist
	}
	payload, err := os.ReadFile(cgroupPath(cgroupRoot, cg.v2, "io.stat"))
	if err != nil {
		return nil, err
	}
	res := map[string]ioStat{}
	for _, line := range stringsSplitLines(string(payload)) {
		parts := splitFields(line)
		if len(parts) < 2 {
			continue
		}
		s := ioStat{}
		for _, value := range parts[1:] {
			kv := strings.SplitN(value, "=", 2)
			if len(kv) != 2 {
				continue
			}
			v, err := parseUint(kv[1])
			if err != nil {
				continue
			}
			switch kv[0] {
			case "rbytes":
				s.ReadBytes = v
			case "wbytes":
				s.WrittenBytes = v
			case "rios":
				s.ReadOps = v
			case "wios":
				s.WriteOps = v
			}
		}
		res[parts[0]] = s
	}
	return res, nil
}

// stringsSplitLines and splitFields are testable wrappers around strings.
func stringsSplitLines(s string) []string {
	return strings.Split(s, "\n")
}

func splitFields(s string) []string {
	return strings.Fields(s)
}

func parseUint(s string) (uint64, error) {
	return strconv.ParseUint(s, 10, 64)
}
