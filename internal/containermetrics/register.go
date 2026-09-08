// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"fmt"
	"log/slog"
	"regexp"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
)

// Register adds the container resource collector to reg.
func Register(reg *prometheus.Registry, cli *client.Client, allowlist *regexp.Regexp, procRoot, cgroupRoot string, log *slog.Logger) error {
	c := NewCollector(cli, allowlist, procRoot, cgroupRoot, log)
	if err := reg.Register(c); err != nil {
		return fmt.Errorf("register container metrics collector: %w", err)
	}
	return nil
}
