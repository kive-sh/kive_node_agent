// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

var skipFSTypes = map[string]struct{}{
	"proc": {}, "sysfs": {}, "devtmpfs": {}, "tmpfs": {}, "devpts": {},
	"cgroup": {}, "cgroup2": {}, "mqueue": {}, "securityfs": {}, "debugfs": {},
	"tracefs": {}, "configfs": {}, "fusectl": {}, "pstore": {}, "bpf": {},
	"nsfs": {}, "autofs": {}, "binfmt_misc": {},
}

type diskMount struct {
	MajorMinor string
	MountPoint string
	Device     string
	Volume     string
	SizeBytes  uint64
	UsedBytes  uint64
}

func readDiskMounts(procRoot string, pid int) ([]diskMount, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "mountinfo"))
	if err != nil {
		return nil, err
	}
	rootPrefix := filepath.Join(procRoot, strconv.Itoa(pid), "root")
	var mounts []diskMount
	for _, line := range strings.Split(string(data), "\n") {
		m, ok := parseMountinfoLine(line)
		if !ok {
			continue
		}
		if _, skip := skipFSTypes[m.fsType]; skip {
			continue
		}
		if m.majorMinor == "0:0" {
			continue
		}
		statPath := filepath.Join(rootPrefix, strings.TrimPrefix(m.mountPoint, "/"))
		if m.mountPoint == "/" {
			statPath = rootPrefix
		}
		var st syscall.Statfs_t
		if err := syscall.Statfs(statPath, &st); err != nil {
			continue
		}
		size := st.Blocks * uint64(st.Bsize)
		free := st.Bfree * uint64(st.Bsize)
		var used uint64
		if size > free {
			used = size - free
		}
		mounts = append(mounts, diskMount{
			MajorMinor: m.majorMinor,
			MountPoint: m.mountPoint,
			Device:     m.device,
			Volume:     m.volume,
			SizeBytes:  size,
			UsedBytes:  used,
		})
	}
	return mounts, nil
}

type mountinfoEntry struct {
	majorMinor string
	mountPoint string
	device     string
	volume     string
	fsType     string
}

func parseMountinfoLine(line string) (mountinfoEntry, bool) {
	// mountinfo: ... mountpoint ... - fstype source superopts
	parts := strings.Fields(line)
	if len(parts) < 10 {
		return mountinfoEntry{}, false
	}
	sep := -1
	for i, p := range parts {
		if p == "-" {
			sep = i
			break
		}
	}
	if sep < 0 || len(parts) < sep+3 {
		return mountinfoEntry{}, false
	}
	fsType := parts[sep+1]
	source := parts[sep+2]
	device := source
	volume := ""
	if strings.HasPrefix(source, "/dev/") {
		device = strings.TrimPrefix(source, "/dev/")
	} else if idx := strings.Index(source, "/"); idx >= 0 {
		volume = source
	}
	return mountinfoEntry{
		majorMinor: parts[2],
		mountPoint: unescapeMountinfo(parts[4]),
		device:     device,
		volume:     volume,
		fsType:     fsType,
	}, true
}

func unescapeMountinfo(s string) string {
	s = strings.ReplaceAll(s, "\\040", " ")
	s = strings.ReplaceAll(s, "\\011", "\t")
	return s
}
