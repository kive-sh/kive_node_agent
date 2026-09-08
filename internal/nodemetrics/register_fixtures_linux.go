// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
)

// RegisterFixtures adds the host resource collector with deterministic interface
// addresses for tests (see testdata/proc/1/net/dev).
func RegisterFixtures(reg *prometheus.Registry, procRoot string, log *slog.Logger) error {
	c := NewCollector(procRoot, log)
	c.interfaceAddrs = func(name string) ([]string, error) {
		if name == "eth0" {
			return []string{"192.168.1.10"}, nil
		}
		return nil, nil
	}
	if err := reg.Register(c); err != nil {
		return fmt.Errorf("register node metrics fixtures collector: %w", err)
	}
	return nil
}
