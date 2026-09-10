// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"io"
	"log/slog"
	"regexp"
	"sync/atomic"
	"testing"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/metricsnap"
)

func TestRestartTrackerPrune(t *testing.T) {
	rt := newRestartTracker()
	idKeep := "/docker/keep"
	idDrop := "/docker/drop"
	t0 := "2026-09-08T10:00:00.000000000Z"

	rt.observe(idKeep, t0, 0)
	rt.observe(idDrop, t0, 0)

	rt.prune(map[string]struct{}{idKeep: {}})

	if _, ok := rt.byContainer[idDrop]; ok {
		t.Fatal("dropped container still tracked")
	}
	if _, ok := rt.byContainer[idKeep]; !ok {
		t.Fatal("kept container missing after prune")
	}
}

func TestSnapshotCollectDoesNotCallList(t *testing.T) {
	var listCalls atomic.Int64
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := NewCollector(nil, nil, "testdata/proc", "testdata/cgroup-v1", log)
	c.list = func(context.Context, *client.Client, *regexp.Regexp, string) ([]containerTarget, error) {
		listCalls.Add(1)
		return fixtureList(context.Background(), nil, nil, "")
	}
	c.delays = fixtureDelays
	c.readMounts = fixtureDiskMounts

	snap := metricsnap.New(c)
	snap.Sample()
	if listCalls.Load() != 1 {
		t.Fatalf("sample list calls = %d, want 1", listCalls.Load())
	}

	ch := make(chan prometheus.Metric, 64)
	snap.Collect(ch)
	close(ch)
	for range ch {
	}

	if listCalls.Load() != 1 {
		t.Fatalf("after Collect list calls = %d, want still 1", listCalls.Load())
	}
}
