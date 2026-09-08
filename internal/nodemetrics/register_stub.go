// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package nodemetrics

import (
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
)

// Register is a no-op on non-Linux platforms.
func Register(reg *prometheus.Registry, procRoot string, log *slog.Logger) error {
	return fmt.Errorf("node metrics require linux (proc_root=%q)", procRoot)
}
