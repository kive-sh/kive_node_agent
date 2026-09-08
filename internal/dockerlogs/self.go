// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"os"
	"regexp"
	"strings"
)

var (
	longContainerID  = regexp.MustCompile(`[0-9a-f]{64}`)
	shortContainerID = regexp.MustCompile(`^[0-9a-f]{12,64}$`)
)

// detectSelfID discovers the agent's own container ID.
//
// This is not optional bookkeeping: tailing our own stdout feeds every log line
// back into the pipeline, which then logs about it, without bound. An empty
// result means we could not tell, in which case a matching allowlist is the
// only protection.
func detectSelfID() string {
	// cgroup v1 paths and v2 systemd scopes both embed the full container ID.
	if id := scanFileForID("/proc/self/cgroup"); id != "" {
		return id
	}
	// The log directory is bind-mounted into the container, so mountinfo
	// carries the ID even when the cgroup path does not.
	if id := scanFileForID("/proc/self/mountinfo"); id != "" {
		return id
	}
	// Docker defaults the hostname to the short container ID. kive overrides
	// it with the worker IP, so this is a fallback rather than the primary
	// signal.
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

// isSelf compares a container ID against the agent's own, tolerating the mix of
// short and long forms that different Docker endpoints return.
func (s *Supervisor) isSelf(id string) bool {
	if s.selfID == "" || id == "" {
		return false
	}
	return strings.HasPrefix(id, s.selfID) || strings.HasPrefix(s.selfID, id)
}
