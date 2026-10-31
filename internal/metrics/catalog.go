// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"fmt"
	"io"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// PipelineMetricNames lists every kive_node_agent_* and kive_log_errors_total series
// the agent registers (excluding default Go/process collectors).
func PipelineMetricNames() []string {
	return []string{
		"kive_node_agent_log_lines_read_total",
		"kive_node_agent_log_lines_written_total",
		"kive_node_agent_log_lines_dropped_total",
		"kive_node_agent_log_lines_truncated_total",
		"kive_node_agent_log_lines_duplicate_total",
		"kive_node_agent_log_lines_parse_errors_total",
		"kive_node_agent_write_batches_total",
		"kive_node_agent_write_errors_total",
		"kive_node_agent_write_rows_retried_total",
		"kive_node_agent_write_duration_seconds",
		"kive_node_agent_tail_starts_total",
		"kive_node_agent_tail_reconnects_total",
		"kive_node_agent_docker_events_total",
		"kive_node_agent_docker_event_stream_errors_total",
		"kive_node_agent_cursor_persist_errors_total",
		"kive_node_agent_containers_refused_total",
		"kive_node_agent_tails",
		"kive_node_agent_containers_unsupported",
		"kive_node_agent_catchup",
		"kive_node_agent_write_queue_length",
		"kive_node_agent_write_queue_capacity",
		"kive_node_agent_write_queue_blocked",
		"kive_node_agent_write_stalled_seconds",
		"kive_node_agent_cursors",
		"kive_node_agent_docker_up",
		"kive_node_agent_clickhouse_up",
		"kive_node_agent_wal_bytes",
		"kive_node_agent_wal_capacity_bytes",
		"kive_node_agent_wal_records",
		"kive_node_agent_wal_full",
		"kive_node_agent_wal_records_written_total",
		"kive_node_agent_wal_records_replayed_total",
		"kive_node_agent_wal_errors_total",
		"kive_node_agent_build_info",
		"kive_node_agent_own_log_records_dropped_total",
		"kive_node_agent_topology_up",
		"kive_node_agent_topology_processes",
		"kive_node_agent_topology_connections",
		"kive_node_agent_topology_ring_drops",
		"kive_node_agent_topology_insert_errors",
		"kive_log_errors_total",
	}
}

// NodeMetricNames lists host resource metrics plus the health gauge.
func NodeMetricNames() []string {
	return []string{
		"node_resources_cpu_usage_seconds_total",
		"node_resources_cpu_logical_cores",
		"node_resources_memory_total_bytes",
		"node_resources_memory_free_bytes",
		"node_resources_memory_available_bytes",
		"node_resources_memory_cached_bytes",
		"node_resources_disk_reads_total",
		"node_resources_disk_writes_total",
		"node_resources_disk_read_bytes_total",
		"node_resources_disk_written_bytes_total",
		"node_resources_disk_read_time_seconds_total",
		"node_resources_disk_write_time_seconds_total",
		"node_resources_disk_io_time_seconds_total",
		"node_net_received_bytes_total",
		"node_net_transmitted_bytes_total",
		"node_net_received_packets_total",
		"node_net_transmitted_packets_total",
		"node_net_interface_up",
		"node_net_interface_ip",
		"kive_node_agent_node_metrics_up",
		"node_info",
	}
}

// ContainerMetricNames lists container resource metrics plus metadata and health.
func ContainerMetricNames() []string {
	return []string{
		"container_resources_cpu_usage_seconds_total",
		"container_resources_cpu_throttled_seconds_total",
		"container_resources_cpu_limit_cores",
		"container_resources_cpu_delay_seconds_total",
		"container_resources_memory_rss_bytes",
		"container_resources_memory_cache_bytes",
		"container_resources_memory_limit_bytes",
		"container_resources_disk_delay_seconds_total",
		"container_resources_disk_size_bytes",
		"container_resources_disk_used_bytes",
		"container_resources_disk_reads_total",
		"container_resources_disk_read_bytes_total",
		"container_resources_disk_writes_total",
		"container_resources_disk_written_bytes_total",
		"container_oom_kills_total",
		"container_info",
		"container_restarts_total",
		"kive_node_agent_container_metrics_up",
	}
}

// ContainerPSIMetricNames lists cgroup v2 PSI families (some + full per controller).
func ContainerPSIMetricNames() []string {
	return []string{
		"container_resources_cpu_pressure_waiting_seconds_total",
		"container_resources_memory_pressure_waiting_seconds_total",
		"container_resources_io_pressure_waiting_seconds_total",
	}
}

// AgentMetricNames returns pipeline, node, and container names combined.
func AgentMetricNames() []string {
	out := make([]string, 0, len(PipelineMetricNames())+len(NodeMetricNames())+len(ContainerMetricNames()))
	out = append(out, PipelineMetricNames()...)
	out = append(out, NodeMetricNames()...)
	out = append(out, ContainerMetricNames()...)
	return out
}

// ParseTextMetricNames extracts metric family names from a Prometheus text scrape.
func ParseTextMetricNames(body string) (map[string]bool, error) {
	var parser = expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool, len(families))
	for name := range families {
		names[name] = true
	}
	return names, nil
}

// ParseGatheredMetricNames extracts metric family names from gathered protobuf families.
func ParseGatheredMetricNames(families []*dto.MetricFamily) map[string]bool {
	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}
	return names
}

// Missing returns required metric names absent from names.
func Missing(names map[string]bool, required []string) []string {
	var absent []string
	for _, want := range required {
		if !names[want] {
			absent = append(absent, want)
		}
	}
	return absent
}

// AssertTextContainsMetrics fails via testing.T if any required name is missing.
func AssertTextContainsMetrics(t interface {
	Helper()
	Errorf(format string, args ...any)
}, body string, required []string) {
	t.Helper()
	names, err := ParseTextMetricNames(body)
	if err != nil {
		t.Errorf("parse /metrics: %v", err)
		return
	}
	if absent := Missing(names, required); len(absent) > 0 {
		t.Errorf("missing metrics: %s", strings.Join(absent, ", "))
	}
}

// ReadAll reads r fully; useful when scraping HTTP bodies in tests.
func ReadAll(r io.Reader) (string, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return "", fmt.Errorf("read body: %w", err)
	}
	return string(data), nil
}
