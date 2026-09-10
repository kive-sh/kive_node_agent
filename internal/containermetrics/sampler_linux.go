// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/metricsnap"
)

// Sampler stages container metrics off the /metrics request path.
type Sampler struct {
	snap *metricsnap.Snapshot
}

// Sample refreshes the staged snapshot immediately.
func (s *Sampler) Sample() { s.snap.Sample() }

// Run samples on interval until ctx is cancelled.
func (s *Sampler) Run(ctx context.Context, interval time.Duration) {
	s.snap.Run(ctx, interval)
}

// Register adds the staged container resource collector to reg and returns a
// sampler that must be Run in the background.
func Register(reg *prometheus.Registry, cli *client.Client, allowlist *regexp.Regexp, procRoot, cgroupRoot string, log *slog.Logger) (*Sampler, error) {
	inner := NewCollector(cli, allowlist, procRoot, cgroupRoot, log)
	snap := metricsnap.New(inner)
	if err := reg.Register(snap); err != nil {
		return nil, fmt.Errorf("register container metrics collector: %w", err)
	}
	s := &Sampler{snap: snap}
	s.Sample()
	return s, nil
}
