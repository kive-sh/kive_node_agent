// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerutil

import (
	"os"
	"regexp"
	"strings"
)

var (
	longContainerID  = regexp.MustCompile(`[0-9a-f]{64}`)
	shortContainerID = regexp.MustCompile(`^[0-9a-f]{12,64}$`)
)

// SelfContainerID discovers the agent's own container ID from cgroup or
// mountinfo paths. An empty result means we could not tell.
func SelfContainerID() string {
	if id := scanFileForID("/proc/self/cgroup"); id != "" {
		return id
	}
	if id := scanFileForID("/proc/self/mountinfo"); id != "" {
		return id
	}
	if host := strings.TrimSpace(os.Getenv("HOSTNAME")); shortContainerID.MatchString(host) {
		return host
	}
	return ""
}

func scanFileForID(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return longContainerID.FindString(string(data))
}

// IsSelf compares a container ID against the agent's own, tolerating short and
// long forms returned by different Docker endpoints.
func IsSelf(id, selfID string) bool {
	if selfID == "" || id == "" {
		return false
	}
	return strings.HasPrefix(id, selfID) || strings.HasPrefix(selfID, id)
}
