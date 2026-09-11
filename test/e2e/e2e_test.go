// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package e2e wires the real supervisor to the real writer over a fake Docker
// daemon and a fake ClickHouse, exercising the behaviours that only appear when
// the whole pipeline runs together: backpressure, outage recovery, and cursor
// continuity across an agent restart.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kive-sh/kive_node_agent/internal/chwriter"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/dockertest"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

// fakeClickHouse records acknowledged rows and can be taken offline.
type fakeClickHouse struct {
	mu     sync.Mutex
	rows   [][]any
	down   bool
	reason error
}

type fakeBatch struct {
	driver.Batch
	ch   *fakeClickHouse
	rows [][]any
}

func (b *fakeBatch) Append(v ...any) error {
	row := make([]any, len(v))
	copy(row, v)
	b.rows = append(b.rows, row)
	return nil
}

func (b *fakeBatch) Send() error {
	b.ch.mu.Lock()
	defer b.ch.mu.Unlock()
	if b.ch.down {
		return b.ch.reason
	}
	b.ch.rows = append(b.ch.rows, b.rows...)
	return nil
}

func (b *fakeBatch) Close() error { return nil }
func (b *fakeBatch) Abort() error { return nil }

func (c *fakeClickHouse) PrepareBatch(_ context.Context, _ string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.mu.Lock()
	down, reason := c.down, c.reason
	c.mu.Unlock()
	if down {
		return nil, reason
	}
	return &fakeBatch{ch: c}, nil
}

func (c *fakeClickHouse) Ping(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return c.reason
	}
	return nil
}

func (c *fakeClickHouse) setDown(down bool, reason error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down, c.reason = down, reason
}

func (c *fakeClickHouse) bodies() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.rows))
	for _, row := range c.rows {
		out[row[10].(string)]++
	}
	return out
}

func (c *fakeClickHouse) rowCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.rows)
}

type pipeline struct {
	docker  *dockertest.Daemon
	ch      *fakeClickHouse
	cursors *cursor.Store
	m       *metrics.Metrics
	stop    func()

	// flushTimedOut records that the writer could not drain within the
	// shutdown budget, which is expected when ClickHouse is unreachable.
	flushTimedOut bool
}

type pipelineOpts struct {
	queueSize       int
	batchSize       int
	cursorPath      string
	logPerSecond    int
	shutdownTimeout time.Duration
}

func startPipeline(t *testing.T, d *dockertest.Daemon, ch *fakeClickHouse, opts pipelineOpts) *pipeline {
	t.Helper()

	if opts.queueSize == 0 {
		opts.queueSize = 64
	}
	if opts.batchSize == 0 {
		opts.batchSize = 16
	}
	if opts.cursorPath == "" {
		opts.cursorPath = filepath.Join(t.TempDir(), "cursors.json")
	}
	if opts.logPerSecond == 0 {
		opts.logPerSecond = 1_000_000
	}
	if opts.shutdownTimeout == 0 {
		opts.shutdownTimeout = 15 * time.Second
	}

	cursors, err := cursor.Open(cursor.Options{Path: opts.cursorPath})
	if err != nil {
		t.Fatal(err)
	}

	m := metrics.New()
	if err := m.RegisterDroppedLogRecords(func() float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	writer := chwriter.New(ch, chwriter.Config{
		Table:        "`kive`.`logs`",
		QueueSize:    opts.queueSize,
		BatchSize:    opts.batchSize,
		BatchTimeout: 10 * time.Millisecond,
		Timeout:      2 * time.Second,
		RetryMin:     time.Millisecond,
		RetryMax:     10 * time.Millisecond,
		Enrich: enrich.Options{
			HostName:       "worker-1",
			ClientAddress:  "10.0.0.8",
			MaxValueLength: 512,
		},
	}, cursors, nil, m, log)

	supervisor := dockerlogs.NewSupervisor(d.Client(t), dockerlogs.Config{
		MaxTails:       16,
		ResyncInterval: 25 * time.Millisecond,
		MaxLineBytes:   16384,
		LogPerSecond:   opts.logPerSecond,
		LogBurst:       opts.logPerSecond,
	}, cursors, writer, m, log)

	readCtx, stopReading := context.WithCancel(context.Background())
	writeCtx, stopWriting := context.WithCancel(context.Background())

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		_ = writer.Run(writeCtx)
	}()
	supervisorDone := make(chan struct{})
	go func() {
		defer close(supervisorDone)
		_ = supervisor.Run(readCtx)
	}()

	p := &pipeline{docker: d, ch: ch, cursors: cursors, m: m}

	var once sync.Once
	p.stop = func() {
		once.Do(func() {
			// The same ordering main uses, and the ordering matters: every tail
			// must have stopped before the queue is closed, or a tail still
			// delivering a line sends on a closed channel.
			stopReading()
			select {
			case <-supervisorDone:
			case <-time.After(opts.shutdownTimeout):
				// Always a bug: a tail blocked on a full queue must unwind when
				// its context is cancelled.
				t.Error("supervisor did not stop")
			}

			writer.Close()
			select {
			case <-writerDone:
			case <-time.After(opts.shutdownTimeout):
				// Expected when ClickHouse is unreachable; the rows were never
				// acknowledged, so no cursor covers them and a restart re-reads.
				p.flushTimedOut = true
			}
			stopWriting()

			// Cursors are persisted last, so the file records what ClickHouse
			// acknowledged rather than what was merely queued.
			if err := cursors.Flush(); err != nil {
				t.Errorf("cursor flush: %v", err)
			}
		})
	}
	t.Cleanup(p.stop)
	return p
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitForTail(t *testing.T, d *dockertest.Daemon, id string) {
	t.Helper()
	waitFor(t, "a log stream to open", func() bool { return len(d.RequestsFor(id)) > 0 })
}

// A log line makes it from a container to a ClickHouse row carrying everything
// Observe's guided query selects and filters on.
func TestLineReachesClickHouseWithTheObserveContract(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{
		ID:   dockertest.ContainerID(1),
		Name: "bkt7-postgres",
		Labels: map[string]string{
			"kive.bucket":     "bkt7",
			"kive.job":        "postgres",
			"kive.allocation": "alloc-9",
		},
	})
	ch := &fakeClickHouse{}
	p := startPipeline(t, d, ch, pipelineOpts{})
	waitForTail(t, d, c.ID)

	ts := time.Now().UTC()
	c.AppendLine(ts, dockertest.Stderr, "[ERROR] connection refused")
	waitFor(t, "the row to land", func() bool { return ch.rowCount() == 1 })

	ch.mu.Lock()
	row := ch.rows[0]
	ch.mu.Unlock()

	if got := row[1].(string); got != "ERROR" {
		t.Errorf("SeverityText = %q; Observe's errors preset compares lowerUTF8 against 'error'", got)
	}
	if got := row[4].(string); got != "postgres" {
		t.Errorf("Job = %q, want postgres", got)
	}
	if got := row[5].(string); got != "alloc-9" {
		t.Errorf("Allocation = %q, want alloc-9", got)
	}
	if got := row[8].(string); got != "10.0.0.8" {
		t.Errorf("SourceIP = %q, want the worker IP", got)
	}
	if got := row[9].(string); got != "stderr" {
		t.Errorf("Stream = %q, want stderr", got)
	}

	// kive_log_errors_total must move for an error record.
	if got := testutil.ToFloat64(p.m.LogErrors.WithLabelValues("bkt7", "postgres")); got != 1 {
		t.Errorf("kive_log_errors_total = %v, want 1", got)
	}
}

// The headline resilience property: while ClickHouse is unreachable the queue
// fills, the reader blocks, and nothing is discarded. When it comes back,
// everything that was produced during the outage is written.
func TestClickHouseOutageBlocksTheReaderAndLosesNothing(t *testing.T) {
	const lines = 300

	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	ch := &fakeClickHouse{}
	ch.setDown(true, errors.New("dial tcp 10.0.0.8:8443: connect: connection refused"))

	p := startPipeline(t, d, ch, pipelineOpts{queueSize: 16, batchSize: 8})
	waitForTail(t, d, c.ID)

	base := time.Now().UTC()
	for i := 1; i <= lines; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}

	// Backpressure must reach all the way to the Docker reader.
	waitFor(t, "the write queue to block a reader", func() bool {
		return testutil.ToFloat64(p.m.QueueBlocked) == 1
	})
	waitFor(t, "the stall to be reported", func() bool {
		return testutil.ToFloat64(p.m.WriteStalled) > 0
	})
	if got := testutil.ToFloat64(p.m.ClickHouseUp); got != 0 {
		t.Errorf("clickhouse_up = %v during an outage, want 0", got)
	}
	if got := ch.rowCount(); got != 0 {
		t.Fatalf("%d rows were written while ClickHouse was down", got)
	}
	// Nothing may be discarded to relieve the pressure.
	if got := testutil.ToFloat64(p.m.LinesDropped.WithLabelValues("rate_limit")); got != 0 {
		t.Errorf("dropped %v lines during the outage; the reader should block instead", got)
	}
	// And no cursor may advance for data ClickHouse never accepted.
	if _, ok := p.cursors.Get("svc"); ok {
		t.Error("a cursor advanced while ClickHouse was rejecting every insert")
	}

	ch.setDown(false, nil)

	waitFor(t, "the backlog to flush", func() bool { return len(ch.bodies()) >= lines })
	p.stop()

	assertNoGap(t, ch.bodies(), lines)
	if got := testutil.ToFloat64(p.m.QueueBlocked); got != 0 {
		t.Errorf("write_queue_blocked = %v after recovery, want 0", got)
	}
	if _, ok := p.cursors.Get("svc"); !ok {
		t.Error("cursor should have advanced once the backlog was acknowledged")
	}
}

// Restarting the agent must not leave a hole, which is the entire justification
// for persisting cursors.
func TestAgentRestartLosesNothing(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})
	ch := &fakeClickHouse{}
	cursorPath := filepath.Join(t.TempDir(), "cursors.json")

	first := startPipeline(t, d, ch, pipelineOpts{cursorPath: cursorPath})
	waitForTail(t, d, c.ID)

	base := time.Now().UTC()
	emit := func(from, to int) {
		for i := from; i <= to; i++ {
			c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
		}
	}

	emit(1, 50)
	waitFor(t, "the first run's output", func() bool { return len(ch.bodies()) >= 50 })
	first.stop()

	// Produced while the agent was not running. Docker's log file is the
	// backlog; the agent holds nothing.
	emit(51, 100)

	second := startPipeline(t, d, ch, pipelineOpts{cursorPath: cursorPath})
	waitFor(t, "the backlog after the restart", func() bool { return len(ch.bodies()) >= 100 })
	second.stop()

	assertNoGap(t, ch.bodies(), 100)

	// The replacement must have resumed from the persisted watermark rather
	// than replaying from the head or skipping to the tail.
	var resumed bool
	for _, r := range d.RequestsFor(c.ID) {
		if r.Since != "" && r.Tail == "all" {
			resumed = true
		}
	}
	if !resumed {
		t.Error("the restarted agent did not resume from its cursor")
	}
}

// A container restart is the common case the cursor has to survive.
func TestContainerRestartLosesNothing(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})
	ch := &fakeClickHouse{}

	p := startPipeline(t, d, ch, pipelineOpts{})
	waitForTail(t, d, c.ID)

	base := time.Now().UTC()
	emit := func(from, to int) {
		for i := from; i <= to; i++ {
			c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
		}
	}

	emit(1, 30)
	waitFor(t, "output before the restart", func() bool { return len(ch.bodies()) >= 30 })

	c.Stop()
	d.Emit("die", c)
	waitFor(t, "the tail to retire", func() bool { return testutil.ToFloat64(p.m.Tails) == 0 })

	emit(31, 60)
	c.Start()
	d.Emit("start", c)

	waitFor(t, "output after the restart", func() bool { return len(ch.bodies()) >= 60 })
	p.stop()

	assertNoGap(t, ch.bodies(), 60)
}

// Duplicates are acceptable under at-least-once, but they should stay rare
// rather than being produced on every reconnect.
func TestResumeDoesNotRewriteTheWholeStream(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})
	ch := &fakeClickHouse{}
	cursorPath := filepath.Join(t.TempDir(), "cursors.json")

	first := startPipeline(t, d, ch, pipelineOpts{cursorPath: cursorPath})
	waitForTail(t, d, c.ID)

	base := time.Now().UTC()
	for i := 1; i <= 40; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	waitFor(t, "the first run's output", func() bool { return len(ch.bodies()) >= 40 })
	first.stop()

	second := startPipeline(t, d, ch, pipelineOpts{cursorPath: cursorPath})
	waitForTail(t, d, c.ID)
	time.Sleep(200 * time.Millisecond)
	second.stop()

	counts := ch.bodies()
	var repeated int
	for _, n := range counts {
		if n > 1 {
			repeated++
		}
	}
	// At most the inclusive boundary line should reappear.
	if repeated > 1 {
		t.Fatalf("%d lines were written more than once; resume should only overlap at the cursor", repeated)
	}
	if total := ch.rowCount(); total > 41 {
		t.Fatalf("wrote %d rows for 40 lines; the stream was replayed", total)
	}
}

func assertNoGap(t *testing.T, bodies map[string]int, n int) {
	t.Helper()
	var missing []string
	for i := 1; i <= n; i++ {
		key := fmt.Sprintf("line-%d", i)
		if bodies[key] == 0 {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("lost %d of %d lines: %v", len(missing), n, missing)
	}
}

// Shutting down while a container is actively producing must not panic. Every
// tail has to have stopped before the write queue closes, or a tail still
// delivering a line sends on a closed channel.
func TestShutdownUnderLoadIsClean(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})
	ch := &fakeClickHouse{}

	p := startPipeline(t, d, ch, pipelineOpts{queueSize: 16, batchSize: 8})
	waitForTail(t, d, c.ID)

	stopProducing := make(chan struct{})
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		base := time.Now().UTC()
		for i := 1; ; i++ {
			select {
			case <-stopProducing:
				return
			default:
			}
			c.AppendLine(base.Add(time.Duration(i)*time.Microsecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
			if i%50 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	waitFor(t, "rows to start flowing", func() bool { return ch.rowCount() > 50 })

	p.stop()
	close(stopProducing)
	<-producerDone

	if p.flushTimedOut {
		t.Error("the writer should have drained: ClickHouse was available throughout")
	}
	if _, ok := p.cursors.Get("svc"); !ok {
		t.Error("no cursor was persisted at shutdown")
	}
}

// The dangerous shape: a tail blocked writing into a full queue while
// ClickHouse is unreachable. Shutdown must unwind rather than deadlock, and it
// must not record progress for rows that were never acknowledged.
func TestShutdownWhileBlockedOnAFullQueue(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	ch := &fakeClickHouse{}
	ch.setDown(true, errors.New("connection refused"))

	p := startPipeline(t, d, ch, pipelineOpts{
		queueSize:       8,
		batchSize:       4,
		shutdownTimeout: 2 * time.Second,
	})
	waitForTail(t, d, c.ID)

	base := time.Now().UTC()
	for i := 1; i <= 200; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	waitFor(t, "a reader to block on the full queue", func() bool {
		return testutil.ToFloat64(p.m.QueueBlocked) == 1
	})

	start := time.Now()
	p.stop()
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("shutdown took %v; a blocked reader should unwind on cancellation", elapsed)
	}

	if !p.flushTimedOut {
		t.Error("the flush should have hit its deadline while ClickHouse was down")
	}
	// Nothing was acknowledged, so nothing may be recorded as delivered.
	if _, ok := p.cursors.Get("svc"); ok {
		t.Error("a cursor was persisted for rows ClickHouse never accepted")
	}
	if ch.rowCount() != 0 {
		t.Errorf("%d rows were recorded while ClickHouse was down", ch.rowCount())
	}
}

func TestPipelineMetricsCatalogPresentAndIncrements(t *testing.T) {
	d := dockertest.New(t)
	c := d.AddContainer(&dockertest.Container{
		ID:   dockertest.ContainerID(1),
		Name: "metrics-spewer",
	})
	ch := &fakeClickHouse{}
	p := startPipeline(t, d, ch, pipelineOpts{})
	waitForTail(t, d, c.ID)

	ts := time.Now().UTC()
	c.AppendLine(ts, dockertest.Stdout, "metrics catalog probe")
	waitFor(t, "the row to land", func() bool { return ch.rowCount() == 1 })

	families, err := p.m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := metrics.ParseGatheredMetricNames(families)
	if absent := metrics.Missing(names, metrics.PipelineMetricNames()); len(absent) > 0 {
		t.Fatalf("missing pipeline metrics: %v", absent)
	}

	if got := testutil.ToFloat64(p.m.LinesRead); got < 1 {
		t.Errorf("log_lines_read_total = %v, want >= 1", got)
	}
	if got := testutil.ToFloat64(p.m.LinesWritten); got < 1 {
		t.Errorf("log_lines_written_total = %v, want >= 1", got)
	}
	if got := testutil.ToFloat64(p.m.WriteBatches); got < 1 {
		t.Errorf("write_batches_total = %v, want >= 1", got)
	}
	if got := testutil.ToFloat64(p.m.Tails); got < 1 {
		t.Errorf("tails = %v, want >= 1", got)
	}
}
