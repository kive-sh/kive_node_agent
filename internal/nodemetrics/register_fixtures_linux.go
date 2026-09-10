// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/metricsnap"
)

// RegisterFixtures adds the staged host resource collector with deterministic
// interface addresses for tests (see testdata/proc/1/net/dev).
func RegisterFixtures(reg *prometheus.Registry, procRoot string, log *slog.Logger) (*Sampler, error) {
	inner := NewCollector(procRoot, log)
	inner.interfaceAddrs = func(name string) ([]string, error) {
		if name == "eth0" {
			return []string{"192.168.1.10"}, nil
		}
		return nil, nil
	}
	snap := metricsnap.New(inner)
	if err := reg.Register(snap); err != nil {
		return nil, fmt.Errorf("register node metrics fixtures collector: %w", err)
	}
	s := &Sampler{snap: snap}
	s.Sample()
	return s, nil
}
