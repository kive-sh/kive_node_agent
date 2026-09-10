// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package nodemetrics

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Sampler is unused on non-Linux platforms.
type Sampler struct{}

// Sample is a no-op on non-Linux platforms.
func (s *Sampler) Sample() {}

// Run is a no-op on non-Linux platforms.
func (s *Sampler) Run(context.Context, time.Duration) {}

// Register is unsupported on non-Linux platforms.
func Register(reg *prometheus.Registry, procRoot string, log *slog.Logger) (*Sampler, error) {
	_ = reg
	_ = log
	return nil, fmt.Errorf("node metrics require linux (proc_root=%q)", procRoot)
}
