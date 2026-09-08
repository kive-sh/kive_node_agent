// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package containermetrics

import "github.com/prometheus/client_golang/prometheus"

// Metric descriptors match Coroot's container_resources_* names so existing
// kive-sh dashboards and alerts work without changes.
var (
	containerCPUUsage = prometheus.NewDesc(
		"container_resources_cpu_usage_seconds_total",
		"Total CPU time consumed by the container",
		[]string{"container_id"}, nil,
	)
	containerCPUThrottled = prometheus.NewDesc(
		"container_resources_cpu_throttled_seconds_total",
		"Total time the container was throttled",
		[]string{"container_id"}, nil,
	)
	containerCPULimit = prometheus.NewDesc(
		"container_resources_cpu_limit_cores",
		"CPU limit in cores",
		[]string{"container_id"}, nil,
	)
	containerCPUDelay = prometheus.NewDesc(
		"container_resources_cpu_delay_seconds_total",
		"Total time tasks spent waiting for CPU",
		[]string{"container_id"}, nil,
	)
	containerMemoryRSS = prometheus.NewDesc(
		"container_resources_memory_rss_bytes",
		"Resident set size of the container",
		[]string{"container_id"}, nil,
	)
	containerMemoryCache = prometheus.NewDesc(
		"container_resources_memory_cache_bytes",
		"Page cache used by the container",
		[]string{"container_id"}, nil,
	)
	containerMemoryLimit = prometheus.NewDesc(
		"container_resources_memory_limit_bytes",
		"Memory limit of the container",
		[]string{"container_id"}, nil,
	)
	containerDiskDelay = prometheus.NewDesc(
		"container_resources_disk_delay_seconds_total",
		"Total time tasks spent waiting for block I/O",
		[]string{"container_id"}, nil,
	)
	containerDiskSize = prometheus.NewDesc(
		"container_resources_disk_size_bytes",
		"Total size of the mount point",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerDiskUsed = prometheus.NewDesc(
		"container_resources_disk_used_bytes",
		"Used space on the mount point",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerDiskReads = prometheus.NewDesc(
		"container_resources_disk_reads_total",
		"Total number of reads completed",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerDiskReadBytes = prometheus.NewDesc(
		"container_resources_disk_read_bytes_total",
		"Total bytes read",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerDiskWrites = prometheus.NewDesc(
		"container_resources_disk_writes_total",
		"Total number of writes completed",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerDiskWrittenBytes = prometheus.NewDesc(
		"container_resources_disk_written_bytes_total",
		"Total bytes written",
		[]string{"container_id", "mount_point", "device", "volume"}, nil,
	)
	containerOOMKills = prometheus.NewDesc(
		"container_oom_kills_total",
		"Total number of OOM kills in the container",
		[]string{"container_id"}, nil,
	)
	containerInfo = prometheus.NewDesc(
		"container_info",
		"Container metadata (always 1 when present)",
		[]string{"container_id", "image", "systemd_triggered_by", "systemd_type"}, nil,
	)
	containerRestarts = prometheus.NewDesc(
		"container_restarts_total",
		"Total number of container restarts",
		[]string{"container_id"}, nil,
	)
	containerCPUPressure = prometheus.NewDesc(
		"container_resources_cpu_pressure_waiting_seconds_total",
		"Total time tasks spent waiting due to CPU pressure",
		[]string{"container_id", "kind"}, nil,
	)
	containerMemoryPressure = prometheus.NewDesc(
		"container_resources_memory_pressure_waiting_seconds_total",
		"Total time tasks spent waiting due to memory pressure",
		[]string{"container_id", "kind"}, nil,
	)
	containerIOPressure = prometheus.NewDesc(
		"container_resources_io_pressure_waiting_seconds_total",
		"Total time tasks spent waiting due to I/O pressure",
		[]string{"container_id", "kind"}, nil,
	)
	containerMetricsUp = prometheus.NewDesc(
		"kive_node_agent_container_metrics_up",
		"1 when container cgroup metrics were read successfully on the last scrape, 0 otherwise",
		nil, nil,
	)
)
