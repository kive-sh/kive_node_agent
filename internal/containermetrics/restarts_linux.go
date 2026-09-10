// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"sync"
	"time"
)

type restartTracker struct {
	mu          sync.Mutex
	byContainer map[string]restartState
}

type restartState struct {
	startedAt string
	restarts  uint64
}

func newRestartTracker() *restartTracker {
	return &restartTracker{byContainer: map[string]restartState{}}
}

// observe returns the cumulative restart count for containerID.
//
// Docker's RestartCount only increments for restart-policy recoveries, not manual
// restarts. Like Coroot, we also count when State.StartedAt moves forward for
// the same container name.
// prune drops restart state for containers not seen in the current sample.
func (rt *restartTracker) prune(keep map[string]struct{}) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for id := range rt.byContainer {
		if _, ok := keep[id]; !ok {
			delete(rt.byContainer, id)
		}
	}
}

func (rt *restartTracker) observe(containerID, startedAt string, dockerCount uint64) uint64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	st, ok := rt.byContainer[containerID]
	if !ok {
		st = restartState{startedAt: startedAt, restarts: dockerCount}
		rt.byContainer[containerID] = st
		return st.restarts
	}

	if startedAt != "" && startedAt != st.startedAt {
		if restartDetected(st.startedAt, startedAt) {
			st.restarts++
		}
		st.startedAt = startedAt
	}
	if dockerCount > st.restarts {
		st.restarts = dockerCount
	}
	rt.byContainer[containerID] = st
	return st.restarts
}

func restartDetected(previous, current string) bool {
	if previous == "" {
		return false
	}
	tPrev, err1 := time.Parse(time.RFC3339Nano, previous)
	tCurr, err2 := time.Parse(time.RFC3339Nano, current)
	if err1 == nil && err2 == nil {
		return tCurr.After(tPrev)
	}
	return current > previous
}
