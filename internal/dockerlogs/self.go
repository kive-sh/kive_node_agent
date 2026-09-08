// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"github.com/kive-sh/kive_node_agent/internal/dockerutil"
)

// detectSelfID discovers the agent's own container ID.
//
// This is not optional bookkeeping: tailing our own stdout feeds every log line
// back into the pipeline, which then logs about it, without bound. An empty
// result means we could not tell, in which case a matching allowlist is the
// only protection.
func detectSelfID() string {
	return dockerutil.SelfContainerID()
}

// isSelf compares a container ID against the agent's own, tolerating the mix of
// short and long forms that different Docker endpoints return.
func (s *Supervisor) isSelf(id string) bool {
	return dockerutil.IsSelf(id, s.selfID)
}
