// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package containermetrics

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
)

// Sampler is unused on non-Linux platforms.
type Sampler struct{}

// Sample is a no-op on non-Linux platforms.
func (s *Sampler) Sample() {}

// Run is a no-op on non-Linux platforms.
func (s *Sampler) Run(context.Context, time.Duration) {}

// Register is unsupported on non-Linux platforms.
func Register(reg *prometheus.Registry, cli *client.Client, allowlist *regexp.Regexp, procRoot, cgroupRoot string, log *slog.Logger) (*Sampler, error) {
	_ = reg
	_ = cli
	_ = allowlist
	_ = procRoot
	_ = cgroupRoot
	_ = log
	return nil, fmt.Errorf("container metrics require linux")
}
