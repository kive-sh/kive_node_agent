// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/metricsnap"
)

// RegisterFixtures adds a staged container metrics collector wired to fixture paths.
func RegisterFixtures(reg *prometheus.Registry, procRoot, cgroupRoot string, log *slog.Logger) (*Sampler, error) {
	inner := NewCollector(nil, nil, procRoot, cgroupRoot, log)
	inner.list = fixtureList
	inner.delays = fixtureDelays
	inner.readMounts = fixtureDiskMounts
	snap := metricsnap.New(inner)
	if err := reg.Register(snap); err != nil {
		return nil, fmt.Errorf("register fixture container metrics collector: %w", err)
	}
	s := &Sampler{snap: snap}
	s.Sample()
	return s, nil
}

func fixtureList(context.Context, *client.Client, *regexp.Regexp, string) ([]containerTarget, error) {
	return []containerTarget{{
		ResourceID: "/docker/cafebabe",
		PID:        12345,
		Image:      "alpine:3.20",
		StartedAt:  "2026-01-01T00:00:00.000000000Z",
	}}, nil
}

func fixtureDelays([]int) delayTotals {
	return delayTotals{CPUDelaySeconds: 1.5, BlkDelaySeconds: 0.25}
}

func fixtureDiskMounts(string, int) ([]diskMount, error) {
	return []diskMount{{
		MajorMinor: "8:0",
		MountPoint: "/",
		Device:     "sda1",
		SizeBytes:  1024,
		UsedBytes:  512,
	}}, nil
}
