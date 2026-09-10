// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/metricsnap"
)

// Sampler stages host metrics off the /metrics request path.
type Sampler struct {
	snap *metricsnap.Snapshot
}

// Sample refreshes the staged snapshot immediately.
func (s *Sampler) Sample() { s.snap.Sample() }

// Run samples on interval until ctx is cancelled.
func (s *Sampler) Run(ctx context.Context, interval time.Duration) {
	s.snap.Run(ctx, interval)
}

// Register adds the staged host resource collector to reg and returns a sampler
// that must be Run in the background.
func Register(reg *prometheus.Registry, procRoot string, log *slog.Logger) (*Sampler, error) {
	inner := NewCollector(procRoot, log)
	snap := metricsnap.New(inner)
	if err := reg.Register(snap); err != nil {
		return nil, fmt.Errorf("register node metrics collector: %w", err)
	}
	s := &Sampler{snap: snap}
	s.Sample()
	return s, nil
}
