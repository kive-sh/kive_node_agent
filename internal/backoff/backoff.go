// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package backoff provides the retry schedule shared by the Docker reader and
// the ClickHouse writer.
package backoff

import (
	"context"
	"math/rand"
	"time"
)

// Min and Max bound the exponential schedule.
const (
	Min = time.Second
	Max = 30 * time.Second
)

// Next doubles a delay up to Max.
func Next(d time.Duration) time.Duration { return NextWithin(d, Max) }

// NextWithin doubles a delay up to a caller-supplied ceiling.
func NextWithin(d, max time.Duration) time.Duration {
	if max <= 0 {
		max = Max
	}
	if d <= 0 {
		d = Min
	}
	if d *= 2; d > max {
		return max
	}
	return d
}

// Jitter spreads a delay over the upper half of its interval. Without it, every
// tail on a node retries in lockstep after a daemon restart and every agent in
// the fleet reconnects to ClickHouse at the same instant.
func Jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	half := d / 2
	return half + time.Duration(rand.Int63n(int64(half)+1))
}

// Sleep waits for d, reporting false if the context ended first.
func Sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
