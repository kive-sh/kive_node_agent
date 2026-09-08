// Package metrics owns the agent's Prometheus registry.
//
// Two families live here and they are deliberately different:
//
//   - kive_node_agent_* describes this agent's own pipeline. It is prefixed so
//     nothing collides with coroot_node_agent while the two run side by side,
//     and it carries no per-container labels, because a node agent that emits
//     one series per container is how a Prometheus falls over.
//
//   - kive_log_errors_total is a compatibility metric. The otel_collector's
//     count connector used to publish it with exactly this name and these
//     labels; the alerts and the error-spike runbook are written against it, so
//     removing the collector must not change it.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/kive-sh/kive_node_agent/internal/version"
)

const namespace = "kive_node_agent"

// Metrics holds every collector the agent updates.
type Metrics struct {
	Registry *prometheus.Registry

	LinesRead      prometheus.Counter
	LinesWritten   prometheus.Counter
	LinesDropped   *prometheus.CounterVec
	LinesTruncated prometheus.Counter
	LinesDuplicate prometheus.Counter
	ParseErrors    prometheus.Counter

	WriteBatches   prometheus.Counter
	WriteErrors    *prometheus.CounterVec
	RowsRetried    prometheus.Counter
	WriteDuration  prometheus.Histogram
	TailStarts     prometheus.Counter
	TailReconnects prometheus.Counter

	DockerEvents      *prometheus.CounterVec
	EventStreamErrors prometheus.Counter
	CursorErrors      prometheus.Counter
	ContainersRefused prometheus.Counter

	Tails         prometheus.Gauge
	Unsupported   prometheus.Gauge
	Catchup       prometheus.Gauge
	QueueLength   prometheus.Gauge
	QueueCapacity prometheus.Gauge
	QueueBlocked  prometheus.Gauge
	WriteStalled  prometheus.Gauge
	Cursors       prometheus.Gauge
	DockerUp      prometheus.Gauge
	ClickHouseUp  prometheus.Gauge

	WalBytes           prometheus.Gauge
	WalCapacityBytes   prometheus.Gauge
	WalRecords         prometheus.Gauge
	WalFull            prometheus.Gauge
	WalRecordsWritten  prometheus.Counter
	WalRecordsReplayed prometheus.Counter
	WalErrors          prometheus.Counter

	// LogErrors is the collector-compatible counter. Labels are the original
	// source_bucket / source_job pair, defaulting to "unknown" exactly as the
	// count connector did.
	LogErrors *prometheus.CounterVec
}

// New builds the registry and registers every collector, including the Go and
// process collectors so heap can be compared against GOMEMLIMIT.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{Registry: reg}

	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help})
	}
	counterVec := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help})
	}

	m.LinesRead = counter("log_lines_read_total", "Log lines read from container streams.")
	m.LinesWritten = counter("log_lines_written_total", "Log lines successfully written to ClickHouse.")
	m.LinesDropped = counterVec("log_lines_dropped_total", "Log lines intentionally dropped.", "reason")
	m.LinesTruncated = counter("log_lines_truncated_total", "Log lines truncated at the maximum line length.")
	m.LinesDuplicate = counter("log_lines_duplicate_total", "Log lines skipped as resume-boundary duplicates.")
	m.ParseErrors = counter("log_lines_parse_errors_total", "Log lines whose Docker timestamp prefix could not be parsed.")

	m.WriteBatches = counter("write_batches_total", "ClickHouse insert batches acknowledged.")
	m.WriteErrors = counterVec("write_errors_total", "ClickHouse insert failures by classification.", "kind")
	m.RowsRetried = counter("write_rows_retried_total", "Rows re-sent after a failed insert.")
	m.WriteDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "write_duration_seconds",
		Help:      "ClickHouse batch insert latency.",
		Buckets:   prometheus.ExponentialBuckets(0.005, 2, 12),
	})
	m.TailStarts = counter("tail_starts_total", "Container log tails started.")
	m.TailReconnects = counter("tail_reconnects_total", "Container log stream reconnects.")

	m.DockerEvents = counterVec("docker_events_total", "Docker container events observed.", "type")
	m.EventStreamErrors = counter("docker_event_stream_errors_total", "Docker event stream failures.")
	m.CursorErrors = counter("cursor_persist_errors_total", "Cursor file persistence failures.")
	m.ContainersRefused = counter("containers_refused_total", "Containers not tailed because the max-tails limit was reached.")

	m.Tails = gauge("tails", "Container log tails currently running.")
	m.Unsupported = gauge("containers_unsupported", "Containers skipped because their log driver cannot be read.")
	m.Catchup = gauge("catchup", "Tails still replaying from a cursor rather than following live output.")
	m.QueueLength = gauge("write_queue_length", "Rows currently queued for insert.")
	m.QueueCapacity = gauge("write_queue_capacity", "Configured write queue capacity.")
	m.QueueBlocked = gauge("write_queue_blocked", "1 when a reader is blocked on a full write queue.")
	m.WriteStalled = gauge("write_stalled_seconds", "Seconds since the last successful insert while failing.")
	m.Cursors = gauge("cursors", "Container cursors currently tracked.")
	m.DockerUp = gauge("docker_up", "1 when the Docker daemon last responded to a ping.")
	m.ClickHouseUp = gauge("clickhouse_up", "1 when ClickHouse last accepted a write or ping.")

	m.WalBytes = gauge("wal_bytes", "Live on-disk WAL bytes between the ack pointer and the write head.")
	m.WalCapacityBytes = gauge("wal_capacity_bytes", "Configured WAL byte cap.")
	m.WalRecords = gauge("wal_records", "Unacked log lines currently in the WAL.")
	m.WalFull = gauge("wal_full", "1 when the WAL is at capacity and the write queue is absorbing overflow.")
	m.WalRecordsWritten = counter("wal_records_written_total", "Log lines appended to the WAL.")
	m.WalRecordsReplayed = counter("wal_records_replayed_total", "Log lines replayed from the WAL into ClickHouse.")
	m.WalErrors = counter("wal_errors_total", "WAL persistence or recovery failures.")

	m.LogErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kive_log_errors_total",
		Help: "Error-level log records per source bucket and kive job.",
	}, []string{"source_bucket", "source_job"})

	buildInfo := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "build_info",
		Help:      "Agent build metadata.",
	}, []string{"version", "commit", "go_version"})
	buildInfo.WithLabelValues(version.Version, version.Commit, version.GoVersion()).Set(1)

	reg.MustRegister(
		m.LinesRead, m.LinesWritten, m.LinesDropped, m.LinesTruncated, m.LinesDuplicate, m.ParseErrors,
		m.WriteBatches, m.WriteErrors, m.RowsRetried, m.WriteDuration, m.TailStarts, m.TailReconnects,
		m.DockerEvents, m.EventStreamErrors, m.CursorErrors, m.ContainersRefused,
		m.Tails, m.Unsupported, m.Catchup, m.QueueLength, m.QueueCapacity, m.QueueBlocked,
		m.WriteStalled, m.Cursors, m.DockerUp, m.ClickHouseUp,
		m.WalBytes, m.WalCapacityBytes, m.WalRecords, m.WalFull,
		m.WalRecordsWritten, m.WalRecordsReplayed, m.WalErrors,
		m.LogErrors, buildInfo,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	// A CounterVec publishes nothing at all until a label set is observed, so
	// the metric name would simply be absent from /metrics until the first
	// occurrence. Touching the label sets alerts query makes them start at
	// zero, which keeps rate() continuous across an agent restart.
	m.LinesDropped.WithLabelValues("rate_limit")
	m.WriteErrors.WithLabelValues("retryable")
	m.WriteErrors.WithLabelValues("fatal")
	for _, action := range []string{"start", "die", "destroy"} {
		m.DockerEvents.WithLabelValues(action)
	}
	// "unknown" is the value the collector's count connector used for records
	// missing these attributes, so this is the right zero series to publish.
	m.LogErrors.WithLabelValues("unknown", "unknown")

	return m
}

// RegisterDroppedLogRecords publishes the agent's own dropped-log tally.
//
// The log handler rate limits its output, and until this was wired up the count
// of what it discarded existed only in memory: an operator reading /metrics
// during an incident had no way to tell a quiet agent from one whose
// diagnostics were being thrown away. A CounterFunc reads the handler's counter
// at scrape time, which avoids this package importing the logger for one number.
func (m *Metrics) RegisterDroppedLogRecords(count func() float64) error {
	return m.Registry.Register(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "own_log_records_dropped_total",
		Help:      "The agent's own log records discarded by its output rate limiter.",
	}, count))
}

// ObserveLogError increments the collector-compatible error counter. Empty
// labels become "unknown", matching the count connector's default_value.
func (m *Metrics) ObserveLogError(bucket, job string) {
	if bucket == "" {
		bucket = "unknown"
	}
	if job == "" {
		job = "unknown"
	}
	m.LogErrors.WithLabelValues(bucket, job).Inc()
}
