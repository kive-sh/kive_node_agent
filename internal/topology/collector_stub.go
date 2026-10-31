// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package topology

import (
	"context"
	"errors"
)

// Collector is the process and connection map. It is not available off Linux.
type Collector struct{}

// Start reports that eBPF topology requires Linux.
func Start(context.Context, Options) (*Collector, error) {
	return nil, errors.New("topology requires linux")
}

// Run waits until ctx is cancelled.
func (c *Collector) Run(ctx context.Context) {
	if c == nil {
		return
	}
	<-ctx.Done()
}

// Close releases nothing.
func (c *Collector) Close() error { return nil }
