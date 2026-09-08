// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/kive-sh/kive_node_agent/internal/version"
)

type nodeInfoLabels struct {
	Hostname      string
	KernelVersion string
	MachineID     string
	AgentVersion  string
}

func readNodeInfo(procRoot string) nodeInfoLabels {
	info := nodeInfoLabels{
		AgentVersion: version.Version,
	}

	info.KernelVersion = readTrimmedFile(filepath.Join(procRoot, "sys/kernel/osrelease"))
	info.Hostname = readTrimmedFile(filepath.Join(procRoot, "1/root/etc/hostname"))
	if info.Hostname == "" {
		if host, err := os.Hostname(); err == nil {
			info.Hostname = host
		}
	}

	info.MachineID = readTrimmedFile(filepath.Join(procRoot, "1/root/etc/machine-id"))
	if info.MachineID == "" {
		info.MachineID = readTrimmedFile(filepath.Join(procRoot, "1/root/var/lib/dbus/machine-id"))
	}

	return info
}

func readTrimmedFile(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}
