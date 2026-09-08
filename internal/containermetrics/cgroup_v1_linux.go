// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
)

type cpuStat struct {
	UsageSeconds         float64
	ThrottledTimeSeconds float64
	LimitCores           float64
}

func readCPUStatV1(cgroupRoot string, cg *cgroupPaths) (*cpuStat, error) {
	cpuPath := cg.v1["cpu"]
	cpuacctPath := cg.v1["cpuacct"]
	if cpuPath == "" || cpuacctPath == "" {
		return nil, os.ErrNotExist
	}
	throttling, err := readVariablesFromFile(cgroupPath(cgroupRoot, "cpu", cpuPath, "cpu.stat"))
	if err != nil {
		return nil, err
	}
	usageNs, err := readIntFromFile(cgroupPath(cgroupRoot, "cpuacct", cpuacctPath, "cpuacct.usage"))
	if err != nil {
		return nil, err
	}
	periodUs, err := readIntFromFile(cgroupPath(cgroupRoot, "cpu", cpuPath, "cpu.cfs_period_us"))
	if err != nil {
		return nil, err
	}
	quotaUs, err := readIntFromFile(cgroupPath(cgroupRoot, "cpu", cpuPath, "cpu.cfs_quota_us"))
	if err != nil {
		return nil, err
	}
	res := &cpuStat{
		UsageSeconds:         float64(usageNs) / 1e9,
		ThrottledTimeSeconds: float64(throttling["throttled_time"]) / 1e9,
	}
	if quotaUs > 0 && periodUs > 0 {
		res.LimitCores = float64(quotaUs) / float64(periodUs)
	}
	return res, nil
}

type memoryStat struct {
	RSS   uint64
	Cache uint64
	Limit uint64
}

func readMemoryStatV1(cgroupRoot string, cg *cgroupPaths) (*memoryStat, error) {
	memPath := cg.v1["memory"]
	if memPath == "" {
		return nil, os.ErrNotExist
	}
	vars, err := readVariablesFromFile(cgroupPath(cgroupRoot, "memory", memPath, "memory.stat"))
	if err != nil {
		return nil, err
	}
	limit, err := readUintFromFile(cgroupPath(cgroupRoot, "memory", memPath, "memory.limit_in_bytes"))
	if err != nil {
		return nil, err
	}
	if limit > maxMemory {
		limit = 0
	}
	return &memoryStat{
		RSS:   vars["total_rss"] + vars["total_mapped_file"],
		Cache: vars["total_cache"],
		Limit: limit,
	}, nil
}

func readOOMKillsV1(cgroupRoot string, cg *cgroupPaths) (uint64, error) {
	memPath := cg.v1["memory"]
	if memPath == "" {
		return 0, os.ErrNotExist
	}
	vars, err := readVariablesFromFile(cgroupPath(cgroupRoot, "memory", memPath, "memory.oom_control"))
	if err != nil {
		return 0, err
	}
	return vars["oom_kill"], nil
}

type ioStat struct {
	ReadOps      uint64
	WriteOps     uint64
	ReadBytes    uint64
	WrittenBytes uint64
}

func readIOStatV1(cgroupRoot string, cg *cgroupPaths) (map[string]ioStat, error) {
	blkioPath := cg.v1["blkio"]
	if blkioPath == "" {
		return nil, os.ErrNotExist
	}
	ops, err := readBlkioStatFile(cgroupPath(cgroupRoot, "blkio", blkioPath, "blkio.throttle.io_serviced"))
	if err != nil {
		return nil, err
	}
	bytes, err := readBlkioStatFile(cgroupPath(cgroupRoot, "blkio", blkioPath, "blkio.throttle.io_service_bytes"))
	if err != nil {
		return nil, err
	}
	res := map[string]ioStat{}
	for _, v := range ops {
		stat := res[v.majorMinor]
		switch v.name {
		case "Read":
			stat.ReadOps = v.value
		case "Write":
			stat.WriteOps = v.value
		}
		res[v.majorMinor] = stat
	}
	for _, v := range bytes {
		stat := res[v.majorMinor]
		switch v.name {
		case "Read":
			stat.ReadBytes = v.value
		case "Write":
			stat.WrittenBytes = v.value
		}
		res[v.majorMinor] = stat
	}
	return res, nil
}

type blkioVariable struct {
	majorMinor string
	name       string
	value      uint64
}

func readBlkioStatFile(filePath string) ([]blkioVariable, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	var res []blkioVariable
	for _, line := range stringsSplitLines(string(data)) {
		parts := splitFields(line)
		if len(parts) != 3 {
			continue
		}
		v, err := parseUint(parts[2])
		if err != nil {
			continue
		}
		res = append(res, blkioVariable{
			majorMinor: parts[0],
			name:       parts[1],
			value:      v,
		})
	}
	return res, nil
}
