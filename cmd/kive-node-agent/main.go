// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Command kive-node-agent tails every container on a worker and writes their
// logs directly into ClickHouse.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/docker/docker/client"

	"github.com/kive-sh/kive_node_agent/internal/chschema"
	"github.com/kive-sh/kive_node_agent/internal/chwriter"
	"github.com/kive-sh/kive_node_agent/internal/config"
	"github.com/kive-sh/kive_node_agent/internal/containermetrics"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/logging"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
	"github.com/kive-sh/kive_node_agent/internal/nodemetrics"
	"github.com/kive-sh/kive_node_agent/internal/status"
	"github.com/kive-sh/kive_node_agent/internal/topology"
	"github.com/kive-sh/kive_node_agent/internal/version"
	"github.com/kive-sh/kive_node_agent/internal/wal"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		// --help already printed the usage; it is not a failure.
		if errors.Is(err, flag.ErrHelp) || errors.Is(err, context.Canceled) {
			return
		}
		fmt.Fprintf(os.Stderr, "kive-node-agent: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.Parse(args)
	if err != nil {
		return err
	}

	handler := logging.NewHandler(logging.ParseLevel(cfg.LogLevel), 50, 500)
	log := slog.New(handler)
	slog.SetDefault(log)

	applyMemoryLimit(cfg, log)
	log.Info("starting kive-node-agent",
		"version", version.Version,
		"commit", version.Commit,
		"go", version.GoVersion(),
		"memory_limit_mb", cfg.MemoryLimitMB,
		"gomaxprocs", runtime.GOMAXPROCS(0),
		"clickhouse", cfg.Addr,
		"table", cfg.Database+"."+cfg.Table,
		"allowlist", cfg.AllowlistSource,
		"max_tails", cfg.MaxTails,
		"write_queue_size", cfg.WriteQueueSize,
		"client_address", cfg.ClientAddress,
		"wal_dir", cfg.WALDir,
		"wal_max_mb", cfg.WALMaxMB,
		"worst_case_buffer_mb", accountedBytes(cfg)/(1024*1024),
		"node_metrics", cfg.NodeMetrics,
		"proc_root", cfg.ProcRoot,
		"container_metrics", cfg.ContainerMetrics,
		"cgroupfs_root", cfg.CgroupfsRoot,
		"metrics_interval", cfg.MetricsInterval,
		"topology", cfg.Topology,
		"topology_interval", cfg.TopologyInterval,
		"topology_skip", cfg.TopologySkip,
	)
	warnIfBuffersExceedBudget(cfg, log)

	m := metrics.New()
	if err := m.RegisterDroppedLogRecords(func() float64 { return float64(handler.Dropped()) }); err != nil {
		return err
	}

	metricsCtx, stopMetrics := context.WithCancel(context.Background())
	defer stopMetrics()

	// The HTTP surface comes up first and reports 503, so a scraper or an
	// operator can see the agent exists and why it is not ready yet.
	statusSrv := status.New(cfg.Listen, m.Registry, log)
	if err := statusSrv.Start(); err != nil {
		return err
	}
	defer func() {
		stopMetrics()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = statusSrv.Shutdown(shutdownCtx)
	}()

	if cfg.NodeMetrics {
		nodeSampler, err := nodemetrics.Register(m.Registry, cfg.ProcRoot, log)
		if err != nil {
			return err
		}
		go nodeSampler.Run(metricsCtx, cfg.MetricsInterval)
	}

	// One goroutine owns the OS signal channel for the whole process, and both
	// startup and the steady state watch what it publishes. Registering the
	// handler only after ClickHouse is reachable left up to two minutes during
	// which a SIGTERM killed the agent outright, and left nothing able to
	// interrupt a dial to an unreachable server; handing the channel between two
	// listeners instead would race a signal arriving exactly at the handover.
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(signals)

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancelStartup()

	firstSignal := make(chan os.Signal, 1)
	go func() {
		sig := <-signals
		cancelStartup()
		firstSignal <- sig
		// A second signal means an operator is out of patience. Stop
		// immediately rather than finishing the flush.
		<-signals
		log.Warn("second signal received, exiting immediately")
		os.Exit(1)
	}()

	docker, err := client.NewClientWithOpts(
		client.WithHost(cfg.DockerHost),
		client.WithAPIVersionNegotiation(),
	)
	if err != nil {
		return fmt.Errorf("docker: create client for %s: %w", cfg.DockerHost, err)
	}
	defer func() { _ = docker.Close() }()

	if _, err := docker.Ping(startupCtx); err != nil {
		return fmt.Errorf("docker: ping %s (is docker.sock mounted?): %w", cfg.DockerHost, err)
	}
	m.DockerUp.Set(1)

	if cfg.ContainerMetrics {
		containerSampler, err := containermetrics.Register(m.Registry, docker, cfg.Allowlist, cfg.ProcRoot, cfg.CgroupfsRoot, log)
		if err != nil {
			return err
		}
		go containerSampler.Run(metricsCtx, cfg.MetricsInterval)
	}

	// A cursor store that cannot persist is a degradation, not a failure: the
	// agent still ships logs, it just cannot resume precisely after a restart.
	if err := cfg.CursorDirWritable(); err != nil {
		log.Warn("cursors will not survive a restart", "error", err)
		m.CursorErrors.Inc()
	}
	cursors, err := cursor.Open(cursor.Options{
		Path:       cfg.CursorPath,
		MaxEntries: cfg.MaxTails * 4,
	})
	if err != nil {
		// Open returns a usable empty store alongside its error, because a torn
		// cursor file must not stop the agent from starting.
		log.Warn("starting with empty cursor state", "error", err)
		if cursors == nil {
			return err
		}
	}
	m.Cursors.Set(float64(cursors.Len()))

	var spool *wal.Log
	if cfg.WALMaxMB > 0 {
		if err := cfg.WALDirWritable(); err != nil {
			log.Warn("wal disabled; overflow will block on the write queue", "error", err)
			m.WalErrors.Inc()
		} else {
			var err error
			spool, err = wal.Open(wal.Options{
				Dir:      cfg.WALDir,
				MaxBytes: int64(cfg.WALMaxMB) * 1024 * 1024,
			})
			if err != nil {
				log.Warn("wal disabled; overflow will block on the write queue", "error", err)
				m.WalErrors.Inc()
			} else {
				m.WalCapacityBytes.Set(float64(cfg.WALMaxMB) * 1024 * 1024)
				log.Info("wal ready", "dir", cfg.WALDir, "max_mb", cfg.WALMaxMB, "records", spool.Records())
				if discarded := spool.Discarded(); discarded > 0 {
					m.WalErrors.Inc()
					log.Warn("wal recovery could not read part of the spool; those lines are lost",
						"bytes", discarded)
				}
			}
		}
	}
	if spool != nil {
		defer func() { _ = spool.Close() }()
	}

	password, err := cfg.Password()
	if err != nil {
		return err
	}
	chCfg := chschema.Config{
		Addr:               cfg.Addr,
		Database:           cfg.Database,
		Table:              cfg.Table,
		User:               cfg.User,
		Password:           password,
		CAFile:             cfg.CAFile,
		CertFile:           cfg.CertFile,
		KeyFile:            cfg.KeyFile,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
		Timeout:            cfg.CHTimeout,
		CreateSchema:       cfg.CreateSchema,
		TTL:                cfg.TTL,
	}

	conn, err := chschema.Connect(startupCtx, chCfg)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	m.ClickHouseUp.Set(1)

	// Fail closed. Writing into a table that merely shares a name would produce
	// rows Observe cannot query, which is harder to notice than a refusal.
	if err := chschema.Ensure(startupCtx, conn, chCfg); err != nil {
		return err
	}
	// Process and connection tables exist whether or not --topology is on.
	// The flag only starts the collector.
	if err := chschema.EnsureTopology(startupCtx, conn, chCfg); err != nil {
		return err
	}
	log.Info("clickhouse schema ready",
		"table", chCfg.QualifiedTable(),
		"processes", chCfg.ProcessesTable(),
		"connections", chCfg.ConnectionsTable(),
		"created", cfg.CreateSchema,
	)

	var topo *topology.Collector
	if cfg.Topology {
		if topo, err = topology.Start(startupCtx, topology.Options{
			Docker:     docker,
			Conn:       conn,
			Allowlist:  cfg.Allowlist,
			ProcRoot:   cfg.ProcRoot,
			CgroupRoot: cfg.CgroupfsRoot,
			Interval:   cfg.TopologyInterval,
			Resync:     cfg.ResyncInterval,
			Timeout:    cfg.CHTimeout,
			Database:   cfg.Database,
			Host:       cfg.HostName,
			SourceIP:   cfg.ClientAddress,
			MaxLabel:   cfg.MaxLabelLength,
			Metrics:    m,
			Log:        log,
		}); err != nil {
			log.Warn("topology disabled", "error", err)
			m.TopologyUp.Set(0)
			topo = nil
		} else {
			m.TopologyUp.Set(1)
			defer func() { _ = topo.Close() }()
		}
	} else {
		m.TopologyUp.Set(0)
		if cfg.TopologySkip != "" {
			log.Info("topology disabled", "reason", cfg.TopologySkip)
		} else {
			log.Info("topology disabled")
		}
	}

	writer := chwriter.New(conn, chwriter.Config{
		Table:        chCfg.QualifiedTable(),
		QueueSize:    cfg.WriteQueueSize,
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		Timeout:      cfg.CHTimeout,
		// Sized against the tail limit rather than fixed: the cache exists to
		// serve live containers, and each entry holds a clipped copy of every
		// Docker label the container carries.
		MaxContainers: cfg.MaxTails * 4,
		Enrich: enrich.Options{
			HostName:       cfg.HostName,
			ClientAddress:  cfg.ClientAddress,
			MaxValueLength: cfg.MaxLabelLength,
		},
	}, cursors, spool, m, log)

	supervisor := dockerlogs.NewSupervisor(docker, dockerlogs.Config{
		Allowlist:      cfg.Allowlist,
		MaxTails:       cfg.MaxTails,
		ResyncInterval: cfg.ResyncInterval,
		MaxLineBytes:   cfg.MaxLineBytes,
		LogPerSecond:   cfg.LogPerSecond,
		LogBurst:       cfg.LogBurst,
		MaxLabelLength: cfg.MaxLabelLength,
		Multiline:      cfg.Multiline,
	}, cursors, writer, m, log)

	statusSrv.AddCheck("clickhouse", writer.Healthy)
	statusSrv.AddCheck("docker", supervisor.DockerHealthy)

	// readCtx ends on the first signal, stopping log ingestion.
	// writeCtx outlives it so the writer can flush what is already queued.
	readCtx, stopReading := context.WithCancel(context.Background())
	defer stopReading()
	writeCtx, stopWriting := context.WithCancel(context.Background())
	defer stopWriting()

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		if err := writer.Run(writeCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("writer stopped", "error", err)
		}
	}()

	supervisorDone := make(chan struct{})
	go func() {
		defer close(supervisorDone)
		if err := supervisor.Run(readCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("supervisor stopped", "error", err)
		}
	}()

	flusherDone := make(chan struct{})
	go func() {
		defer close(flusherDone)
		flushCursors(readCtx, cursors, spool, cfg.CursorFlushInterval, m, log)
	}()

	var topoDone chan struct{}
	if topo != nil {
		topoDone = make(chan struct{})
		go func() {
			defer close(topoDone)
			topo.Run(readCtx)
		}()
	}

	statusSrv.SetReady(true)
	log.Info("agent ready", "listen", cfg.Listen)

	sig := <-firstSignal
	log.Info("shutting down", "signal", sig.String())
	statusSrv.SetReady(false)

	shutdown(shutdownParams{
		writer:         writer,
		cursors:        cursors,
		stopReading:    stopReading,
		stopWriting:    stopWriting,
		supervisorDone: supervisorDone,
		writerDone:     writerDone,
		flusherDone:    flusherDone,
		topoDone:       topoDone,
		timeout:        cfg.ShutdownTimeout,
		metrics:        m,
		log:            log,
	})
	log.Info("shutdown complete")
	return nil
}

type shutdownParams struct {
	writer                                  *chwriter.Writer
	cursors                                 *cursor.Store
	stopReading, stopWriting                context.CancelFunc
	supervisorDone, writerDone, flusherDone <-chan struct{}
	topoDone                                <-chan struct{}
	timeout                                 time.Duration
	metrics                                 *metrics.Metrics
	log                                     *slog.Logger
}

// shutdown drains the pipeline in dependency order.
//
// The ordering is not incidental. Every tail must have stopped before the write
// queue is closed, or a tail still delivering a line would send on a closed
// channel. And cursors are persisted last, after the writer has flushed, so the
// file records what ClickHouse actually acknowledged rather than what was
// merely queued.
func shutdown(p shutdownParams) {
	p.stopReading()
	if p.topoDone != nil {
		select {
		case <-p.topoDone:
		case <-time.After(p.timeout):
			p.log.Warn("topology flush did not finish within the shutdown timeout")
		}
	}
	<-p.flusherDone

	// Stage one: no more lines are produced.
	select {
	case <-p.supervisorDone:
	case <-time.After(p.timeout):
		p.log.Warn("tails did not stop within the shutdown timeout; skipping the final flush " +
			"(their lines were never acknowledged, so a restart will re-read them)")
		p.stopWriting()
		p.persist()
		return
	}

	// Stage two: everything already queued reaches ClickHouse.
	p.writer.Close()
	select {
	case <-p.writerDone:
	case <-time.After(p.timeout):
		p.log.Warn("writer did not finish flushing within the shutdown timeout")
	}
	p.stopWriting()

	// Stage three: record how far we got.
	p.persist()
}

func (p shutdownParams) persist() {
	if err := p.cursors.Flush(); err != nil {
		p.metrics.CursorErrors.Inc()
		p.log.Error("persisting cursors failed", "error", err)
	}
}

// flushCursors persists the cursor file on a timer. Committing is in-memory and
// happens per acknowledged batch; fsyncing that often would cost more than the
// inserts themselves, and losing at most one interval of progress only replays
// a little.
func flushCursors(ctx context.Context, cursors *cursor.Store, spool *wal.Log, interval time.Duration, m *metrics.Metrics, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if spool != nil {
				if err := spool.Sync(); err != nil {
					m.WalErrors.Inc()
					log.Warn("persisting wal ack failed", "error", err)
				}
			}
			if err := cursors.Flush(); err != nil {
				m.CursorErrors.Inc()
				log.Warn("persisting cursors failed", "error", err)
			}
		}
	}
}

// warnIfBuffersExceedBudget reports flag combinations the memory budget cannot
// absorb.
//
// The individual limits are each validated, but nothing checks their product,
// and the product is what has to fit in the cgroup. It is a warning rather than
// a refusal because the ceiling assumes every queued line is at the maximum
// length, which real logs never manage, so a config that trips this can still be
// the right one for a deployment that knows its lines are short.
func warnIfBuffersExceedBudget(cfg *config.Config, log *slog.Logger) {
	if cfg.MemoryLimitMB <= 0 {
		return
	}
	worst := accountedBytes(cfg)
	budget := int64(cfg.MemoryLimitMB) * 1024 * 1024
	if worst <= budget {
		return
	}
	log.Warn("the configured limits permit more buffered log data than the memory budget",
		"worst_case_mb", worst/(1024*1024),
		"memory_limit_mb", cfg.MemoryLimitMB,
		"remedy", "lower --write-queue-size, --max-line-bytes, --batch-size or --max-tails; "+
			"the ceiling assumes every queued line is at --max-line-bytes, which is unlikely, "+
			"but a burst of long lines would be met by the OOM killer")
}

// applyMemoryLimit sets a Go soft memory limit below the cgroup ceiling when
// the environment has not already done so.
//
// The compose file sets GOMEMLIMIT explicitly; this is the safety net for when
// it does not. Without it the Go heap grows until the cgroup OOM killer fires,
// which takes the agent down hard and loses whatever was queued.
func accountedBytes(cfg *config.Config) int64 {
	n := cfg.WorstCaseBufferBytes()
	if cfg.Topology {
		n += topology.MapBudgetBytes
	}
	return n
}

func applyMemoryLimit(cfg *config.Config, log *slog.Logger) {
	if _, set := os.LookupEnv("GOMEMLIMIT"); set {
		log.Debug("GOMEMLIMIT set by the environment", "value", os.Getenv("GOMEMLIMIT"))
		return
	}
	if cfg.MemoryLimitMB <= 0 {
		return
	}
	// 80% leaves headroom for the runtime's own allocations and for the
	// non-heap memory the cgroup also counts.
	limit := int64(cfg.MemoryLimitMB) * 80 / 100 * 1024 * 1024
	debug.SetMemoryLimit(limit)
	log.Info("applied Go memory limit", "bytes", limit, "cgroup_mb", cfg.MemoryLimitMB)
}
