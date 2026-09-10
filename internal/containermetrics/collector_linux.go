// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"log/slog"
	"regexp"
	"time"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/kive-sh/kive_node_agent/internal/dockerutil"
)

type listFunc func(ctx context.Context, cli *client.Client, allowlist *regexp.Regexp, selfID string) ([]containerTarget, error)
type delayFunc func(pids []int) delayTotals
type diskMountsFunc func(procRoot string, pid int) ([]diskMount, error)

// Collector reads cgroup and Docker metadata for allowlisted containers at
// scrape time and emits Coroot-compatible container_resources_* metrics.
type Collector struct {
	docker        *client.Client
	allowlist     *regexp.Regexp
	procRoot      string
	cgroupRoot    string
	selfID        string
	taskstats     *taskstatsReader
	restarts      *restartTracker
	inspectCache  *inspectCache
	log           *slog.Logger
	scrapeTimeout time.Duration

	list       listFunc
	delays     delayFunc
	readMounts diskMountsFunc
}

// NewCollector builds a collector for the given Docker client and host paths.
func NewCollector(cli *client.Client, allowlist *regexp.Regexp, procRoot, cgroupRoot string, log *slog.Logger) *Collector {
	return &Collector{
		docker:        cli,
		allowlist:     allowlist,
		procRoot:      procRoot,
		cgroupRoot:    cgroupRoot,
		selfID:        dockerutil.SelfContainerID(),
		taskstats:     newTaskstatsReader(log),
		restarts:      newRestartTracker(),
		inspectCache:  newInspectCache(),
		log:           log,
		scrapeTimeout: 10 * time.Second,
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- containerCPUUsage
	ch <- containerCPUThrottled
	ch <- containerCPULimit
	ch <- containerCPUDelay
	ch <- containerMemoryRSS
	ch <- containerMemoryCache
	ch <- containerMemoryLimit
	ch <- containerDiskDelay
	ch <- containerDiskSize
	ch <- containerDiskUsed
	ch <- containerDiskReads
	ch <- containerDiskReadBytes
	ch <- containerDiskWrites
	ch <- containerDiskWrittenBytes
	ch <- containerOOMKills
	ch <- containerInfo
	ch <- containerRestarts
	ch <- containerCPUPressure
	ch <- containerMemoryPressure
	ch <- containerIOPressure
	ch <- containerMetricsUp
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.scrapeTimeout)
	defer cancel()

	targets, err := c.listTargets(ctx)
	if err != nil {
		c.log.Warn("container metrics discovery failed", "err", err)
		ch <- prometheus.MustNewConstMetric(containerMetricsUp, prometheus.GaugeValue, 0)
		return
	}

	keep := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		keep[t.ResourceID] = struct{}{}
	}
	c.restarts.prune(keep)

	ok := len(targets) == 0
	for _, t := range targets {
		if c.collectContainer(ch, t) {
			ok = true
		}
	}
	if ok {
		ch <- prometheus.MustNewConstMetric(containerMetricsUp, prometheus.GaugeValue, 1)
	} else {
		ch <- prometheus.MustNewConstMetric(containerMetricsUp, prometheus.GaugeValue, 0)
	}
}

func (c *Collector) collectContainer(ch chan<- prometheus.Metric, t containerTarget) bool {
	id := t.ResourceID

	if t.Image != "" {
		ch <- prometheus.MustNewConstMetric(containerInfo, prometheus.GaugeValue, 1, id, t.Image, "", "")
	}
	restarts := c.restarts.observe(id, t.StartedAt, t.RestartCount)
	ch <- prometheus.MustNewConstMetric(containerRestarts, prometheus.CounterValue, float64(restarts), id)

	cg, err := readCgroupPaths(c.procRoot, c.cgroupRoot, t.PID)
	if err != nil {
		c.log.Debug("cgroup read failed", "container_id", t.ResourceID, "pid", t.PID, "err", err)
		return false
	}

	var collected bool

	if cg.unified() {
		collected = c.collectV2(ch, id, t.PID, cg) || collected
	} else {
		collected = c.collectV1(ch, id, t.PID, cg) || collected
	}

	pids, _ := readPIDs(c.cgroupRoot, "", c.procRoot, t.PID, cg)
	delays := c.aggregateDelays(pids)
	if delays.CPUDelaySeconds > 0 {
		ch <- prometheus.MustNewConstMetric(containerCPUDelay, prometheus.CounterValue, delays.CPUDelaySeconds, id)
	}
	if delays.BlkDelaySeconds > 0 {
		ch <- prometheus.MustNewConstMetric(containerDiskDelay, prometheus.CounterValue, delays.BlkDelaySeconds, id)
	}

	return collected
}

func (c *Collector) collectV1(ch chan<- prometheus.Metric, id string, pid int, cg *cgroupPaths) bool {
	var ok bool
	if cpu, err := readCPUStatV1(c.cgroupRoot, cg); err == nil && cpu != nil {
		ch <- prometheus.MustNewConstMetric(containerCPUUsage, prometheus.CounterValue, cpu.UsageSeconds, id)
		ch <- prometheus.MustNewConstMetric(containerCPUThrottled, prometheus.CounterValue, cpu.ThrottledTimeSeconds, id)
		if cpu.LimitCores > 0 {
			ch <- prometheus.MustNewConstMetric(containerCPULimit, prometheus.GaugeValue, cpu.LimitCores, id)
		}
		ok = true
	}
	if mem, err := readMemoryStatV1(c.cgroupRoot, cg); err == nil && mem != nil {
		ch <- prometheus.MustNewConstMetric(containerMemoryRSS, prometheus.GaugeValue, float64(mem.RSS), id)
		ch <- prometheus.MustNewConstMetric(containerMemoryCache, prometheus.GaugeValue, float64(mem.Cache), id)
		if mem.Limit > 0 {
			ch <- prometheus.MustNewConstMetric(containerMemoryLimit, prometheus.GaugeValue, float64(mem.Limit), id)
		}
		ok = true
	}
	if oom, err := readOOMKillsV1(c.cgroupRoot, cg); err == nil {
		ch <- prometheus.MustNewConstMetric(containerOOMKills, prometheus.CounterValue, float64(oom), id)
		ok = true
	}
	ioStats, _ := readIOStatV1(c.cgroupRoot, cg)
	c.emitDisk(ch, id, pid, ioStats)
	return ok
}

func (c *Collector) collectV2(ch chan<- prometheus.Metric, id string, pid int, cg *cgroupPaths) bool {
	var ok bool
	if cpu, err := readCPUStatV2(c.cgroupRoot, cg); err == nil && cpu != nil {
		ch <- prometheus.MustNewConstMetric(containerCPUUsage, prometheus.CounterValue, cpu.UsageSeconds, id)
		ch <- prometheus.MustNewConstMetric(containerCPUThrottled, prometheus.CounterValue, cpu.ThrottledTimeSeconds, id)
		if cpu.LimitCores > 0 {
			ch <- prometheus.MustNewConstMetric(containerCPULimit, prometheus.GaugeValue, cpu.LimitCores, id)
		}
		ok = true
	}
	if mem, err := readMemoryStatV2(c.cgroupRoot, cg); err == nil && mem != nil {
		ch <- prometheus.MustNewConstMetric(containerMemoryRSS, prometheus.GaugeValue, float64(mem.RSS), id)
		ch <- prometheus.MustNewConstMetric(containerMemoryCache, prometheus.GaugeValue, float64(mem.Cache), id)
		if mem.Limit > 0 {
			ch <- prometheus.MustNewConstMetric(containerMemoryLimit, prometheus.GaugeValue, float64(mem.Limit), id)
		}
		ok = true
	}
	if oom, err := readOOMKillsV2(c.cgroupRoot, cg); err == nil {
		ch <- prometheus.MustNewConstMetric(containerOOMKills, prometheus.CounterValue, float64(oom), id)
		ok = true
	}
	if psi, err := readPSI(c.cgroupRoot, cg); err == nil && psi != nil {
		emitPressure := func(desc *prometheus.Desc, some, full float64) {
			ch <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, some, id, "some")
			ch <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, full, id, "full")
		}
		emitPressure(containerCPUPressure, psi.CPUSome, psi.CPUFull)
		emitPressure(containerMemoryPressure, psi.MemorySome, psi.MemoryFull)
		emitPressure(containerIOPressure, psi.IOSome, psi.IOFull)
		ok = true
	}
	ioStats, _ := readIOStatV2(c.cgroupRoot, cg)
	c.emitDisk(ch, id, pid, ioStats)
	return ok
}

func (c *Collector) listTargets(ctx context.Context) ([]containerTarget, error) {
	if c.list != nil {
		return c.list(ctx, c.docker, c.allowlist, c.selfID)
	}
	return c.inspectCache.targets(ctx, c.docker, c.allowlist, c.selfID)
}

func (c *Collector) aggregateDelays(pids []int) delayTotals {
	if c.delays != nil {
		return c.delays(pids)
	}
	return c.taskstats.aggregate(pids)
}

func (c *Collector) emitDisk(ch chan<- prometheus.Metric, id string, pid int, ioStats map[string]ioStat) {
	if pid <= 0 {
		return
	}
	readFn := readDiskMounts
	if c.readMounts != nil {
		readFn = c.readMounts
	}
	mounts, err := readFn(c.procRoot, pid)
	if err != nil {
		return
	}
	for _, m := range mounts {
		labels := []string{id, m.MountPoint, m.Device, m.Volume}
		ch <- prometheus.MustNewConstMetric(containerDiskSize, prometheus.GaugeValue, float64(m.SizeBytes), labels...)
		ch <- prometheus.MustNewConstMetric(containerDiskUsed, prometheus.GaugeValue, float64(m.UsedBytes), labels...)
		if io, ok := ioStats[m.MajorMinor]; ok {
			ch <- prometheus.MustNewConstMetric(containerDiskReads, prometheus.CounterValue, float64(io.ReadOps), labels...)
			ch <- prometheus.MustNewConstMetric(containerDiskReadBytes, prometheus.CounterValue, float64(io.ReadBytes), labels...)
			ch <- prometheus.MustNewConstMetric(containerDiskWrites, prometheus.CounterValue, float64(io.WriteOps), labels...)
			ch <- prometheus.MustNewConstMetric(containerDiskWrittenBytes, prometheus.CounterValue, float64(io.WrittenBytes), labels...)
		}
	}
}
