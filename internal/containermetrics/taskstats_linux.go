// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"log/slog"
	"sync"
	"time"

	"github.com/mdlayher/taskstats"
)

type taskstatsReader struct {
	client *taskstats.Client
	log    *slog.Logger
	once   sync.Once
}

func newTaskstatsReader(log *slog.Logger) *taskstatsReader {
	return &taskstatsReader{log: log}
}

func (r *taskstatsReader) init() {
	r.once.Do(func() {
		c, err := taskstats.New()
		if err != nil {
			r.log.Debug("taskstats unavailable", "err", err)
			return
		}
		r.client = c
	})
}

type delayTotals struct {
	CPUDelaySeconds float64
	BlkDelaySeconds float64
}

func (r *taskstatsReader) aggregate(pids []int) delayTotals {
	r.init()
	if r.client == nil {
		return delayTotals{}
	}
	var cpuDelay, blkDelay time.Duration
	for _, pid := range pids {
		stats, err := r.client.PID(pid)
		if err != nil {
			continue
		}
		cpuDelay += stats.CPUDelay
		blkDelay += stats.BlockIODelay
	}
	return delayTotals{
		CPUDelaySeconds: cpuDelay.Seconds(),
		BlkDelaySeconds: blkDelay.Seconds(),
	}
}
