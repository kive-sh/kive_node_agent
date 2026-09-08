// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
)

// Collector reads host CPU, memory, disk, and network statistics from procfs at
// scrape time and emits Coroot-compatible node_resources_* and node_net_*
// metrics.
type Collector struct {
	procRoot       string
	log            *slog.Logger
	interfaceAddrs interfaceAddrsFunc
}

// NewCollector builds a collector for the given procfs mount (typically /proc
// with pid:host, or /host/proc with a bind mount).
func NewCollector(procRoot string, log *slog.Logger) *Collector {
	return &Collector{
		procRoot:       procRoot,
		log:            log,
		interfaceAddrs: defaultInterfaceAddrs,
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- nodeCPUUsage
	ch <- nodeCPULogicalCores
	ch <- nodeMemoryTotal
	ch <- nodeMemoryFree
	ch <- nodeMemoryAvailable
	ch <- nodeMemoryCached
	ch <- nodeDiskReads
	ch <- nodeDiskWrites
	ch <- nodeDiskReadBytes
	ch <- nodeDiskWrittenBytes
	ch <- nodeDiskReadTime
	ch <- nodeDiskWriteTime
	ch <- nodeDiskIOTime
	ch <- nodeNetRxBytes
	ch <- nodeNetTxBytes
	ch <- nodeNetRxPackets
	ch <- nodeNetTxPackets
	ch <- nodeNetInterfaceUp
	ch <- nodeNetInterfaceIP
	ch <- nodeMetricsUp
	ch <- nodeInfo
}

func (c *Collector) emitNodeInfo(ch chan<- prometheus.Metric) {
	info := readNodeInfo(c.procRoot)
	ch <- prometheus.MustNewConstMetric(
		nodeInfo,
		prometheus.GaugeValue,
		1,
		info.Hostname,
		info.KernelVersion,
		info.MachineID,
		info.AgentVersion,
	)
}

func (c *Collector) emitNetMetrics(ch chan<- prometheus.Metric) {
	devs, err := readNetDevices(c.procRoot, c.interfaceAddrs)
	if err != nil {
		c.log.Warn("node network metrics collection failed", "proc_root", c.procRoot, "err", err)
		return
	}
	for _, dev := range devs {
		name := dev.Name
		ch <- prometheus.MustNewConstMetric(nodeNetRxBytes, prometheus.CounterValue, dev.RxBytes, name)
		ch <- prometheus.MustNewConstMetric(nodeNetTxBytes, prometheus.CounterValue, dev.TxBytes, name)
		ch <- prometheus.MustNewConstMetric(nodeNetRxPackets, prometheus.CounterValue, dev.RxPackets, name)
		ch <- prometheus.MustNewConstMetric(nodeNetTxPackets, prometheus.CounterValue, dev.TxPackets, name)
		ch <- prometheus.MustNewConstMetric(nodeNetInterfaceUp, prometheus.GaugeValue, dev.Up, name)
		for _, ip := range dev.IPs {
			ch <- prometheus.MustNewConstMetric(nodeNetInterfaceIP, prometheus.GaugeValue, 1, name, ip)
		}
	}
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.emitNodeInfo(ch)

	sample, err := readHostSample(c.procRoot)
	if err != nil {
		c.log.Warn("node metrics collection failed", "proc_root", c.procRoot, "err", err)
		ch <- prometheus.MustNewConstMetric(nodeMetricsUp, prometheus.GaugeValue, 0)
		return
	}

	ch <- prometheus.MustNewConstMetric(nodeMetricsUp, prometheus.GaugeValue, 1)

	cpu := sample.cpu
	emitCPU := func(mode string, v float64) {
		ch <- prometheus.MustNewConstMetric(nodeCPUUsage, prometheus.CounterValue, v, mode)
	}
	emitCPU("user", cpu.User)
	emitCPU("nice", cpu.Nice)
	emitCPU("system", cpu.System)
	emitCPU("idle", cpu.Idle)
	emitCPU("iowait", cpu.Iowait)
	emitCPU("irq", cpu.IRQ)
	emitCPU("softirq", cpu.SoftIRQ)
	emitCPU("steal", cpu.Steal)

	ch <- prometheus.MustNewConstMetric(nodeCPULogicalCores, prometheus.GaugeValue, float64(sample.logicalCPUs))

	mem := sample.mem
	ch <- prometheus.MustNewConstMetric(nodeMemoryTotal, prometheus.GaugeValue, memBytes(mem.MemTotalBytes))
	ch <- prometheus.MustNewConstMetric(nodeMemoryFree, prometheus.GaugeValue, memBytes(mem.MemFreeBytes))
	ch <- prometheus.MustNewConstMetric(nodeMemoryAvailable, prometheus.GaugeValue, memBytes(mem.MemAvailableBytes))
	ch <- prometheus.MustNewConstMetric(nodeMemoryCached, prometheus.GaugeValue, memBytes(mem.CachedBytes))

	for _, d := range sample.disks {
		name := d.DeviceName
		io := d.IOStats
		ch <- prometheus.MustNewConstMetric(nodeDiskReads, prometheus.CounterValue, float64(io.ReadIOs), name)
		ch <- prometheus.MustNewConstMetric(nodeDiskWrites, prometheus.CounterValue, float64(io.WriteIOs), name)
		ch <- prometheus.MustNewConstMetric(nodeDiskReadBytes, prometheus.CounterValue, float64(io.ReadSectors*sectorSize), name)
		ch <- prometheus.MustNewConstMetric(nodeDiskWrittenBytes, prometheus.CounterValue, float64(io.WriteSectors*sectorSize), name)
		ch <- prometheus.MustNewConstMetric(nodeDiskReadTime, prometheus.CounterValue, float64(io.ReadTicks)/1000, name)
		ch <- prometheus.MustNewConstMetric(nodeDiskWriteTime, prometheus.CounterValue, float64(io.WriteTicks)/1000, name)
		ch <- prometheus.MustNewConstMetric(nodeDiskIOTime, prometheus.CounterValue, float64(io.IOsTotalTicks)/1000, name)
	}

	c.emitNetMetrics(ch)
}
