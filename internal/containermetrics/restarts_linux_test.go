// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import "testing"

func TestRestartTrackerDetectsStartedAtChange(t *testing.T) {
	rt := newRestartTracker()
	id := "/docker/app"
	t0 := "2026-09-08T10:00:00.000000000Z"
	t1 := "2026-09-08T11:00:00.000000000Z"

	if got := rt.observe(id, t0, 0); got != 0 {
		t.Fatalf("initial = %d, want 0", got)
	}
	if got := rt.observe(id, t0, 0); got != 0 {
		t.Fatalf("same startedAt = %d, want 0", got)
	}
	if got := rt.observe(id, t1, 0); got != 1 {
		t.Fatalf("after restart = %d, want 1", got)
	}
	if got := rt.observe(id, t1, 0); got != 1 {
		t.Fatalf("stable after restart = %d, want 1", got)
	}
}

func TestRestartTrackerUsesDockerRestartCount(t *testing.T) {
	rt := newRestartTracker()
	id := "/docker/app"
	t0 := "2026-09-08T10:00:00.000000000Z"

	if got := rt.observe(id, t0, 3); got != 3 {
		t.Fatalf("docker count = %d, want 3", got)
	}
}

func TestRestartTrackerCombinesDockerAndStartedAt(t *testing.T) {
	rt := newRestartTracker()
	id := "/docker/app"
	t0 := "2026-09-08T10:00:00.000000000Z"
	t1 := "2026-09-08T11:00:00.000000000Z"

	rt.observe(id, t0, 2)
	if got := rt.observe(id, t1, 2); got != 3 {
		t.Fatalf("after startedAt bump = %d, want 3", got)
	}
	if got := rt.observe(id, t1, 5); got != 5 {
		t.Fatalf("after docker bump = %d, want 5", got)
	}
}
