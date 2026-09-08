// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"fmt"
	"regexp"

	"github.com/prometheus/procfs"
	"github.com/prometheus/procfs/blockdevice"
)

const sectorSize = 512

// blockDevice matches top-level block devices only. Partitions and mapper
// slaves are excluded so dashboard latency queries do not double-count.
var blockDevice = regexp.MustCompile(`^(dm-\d+|(s|h|xv|v)d[a-z]|md\d+|mmcblk\d+|nvme\d+n\d+|rbd\d+)`)

type hostSample struct {
	cpu         procfs.CPUStat
	logicalCPUs int
	mem         procfs.Meminfo
	disks       []blockdevice.Diskstats
}

func readHostSample(procRoot string) (hostSample, error) {
	fs, err := procfs.NewFS(procRoot)
	if err != nil {
		return hostSample{}, fmt.Errorf("procfs root %q: %w", procRoot, err)
	}

	stat, err := fs.Stat()
	if err != nil {
		return hostSample{}, fmt.Errorf("read stat: %w", err)
	}

	mem, err := fs.Meminfo()
	if err != nil {
		return hostSample{}, fmt.Errorf("read meminfo: %w", err)
	}

	blockFS, err := blockdevice.NewFS(procRoot, "/sys")
	if err != nil {
		return hostSample{}, fmt.Errorf("blockdevice fs: %w", err)
	}
	disks, err := blockFS.ProcDiskstats()
	if err != nil {
		return hostSample{}, fmt.Errorf("read diskstats: %w", err)
	}

	return hostSample{
		cpu:         stat.CPUTotal,
		logicalCPUs: len(stat.CPU),
		mem:         mem,
		disks:       filterBlockDevices(disks),
	}, nil
}

func filterBlockDevices(disks []blockdevice.Diskstats) []blockdevice.Diskstats {
	var out []blockdevice.Diskstats
	for _, d := range disks {
		groups := blockDevice.FindStringSubmatch(d.DeviceName)
		if len(groups) < 2 {
			continue
		}
		if groups[1] == d.DeviceName {
			out = append(out, d)
		}
	}
	return out
}

func memBytes(v *uint64) float64 {
	if v == nil {
		return 0
	}
	return float64(*v)
}
