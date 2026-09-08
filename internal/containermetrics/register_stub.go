// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package containermetrics

import (
	"fmt"
	"log/slog"
	"regexp"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
)

// Register is a no-op on non-Linux platforms.
func Register(reg *prometheus.Registry, cli *client.Client, allowlist *regexp.Regexp, procRoot, cgroupRoot string, log *slog.Logger) error {
	log.Debug("container metrics disabled on non-linux platform")
	return fmt.Errorf("container metrics require linux")
}
