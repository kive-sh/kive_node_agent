// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package chwriter

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
	"github.com/kive-sh/kive_node_agent/internal/wal"
)

// fakeBatch embeds driver.Batch so methods the writer does not call are absent
// rather than stubbed. The driver documents this as the way to build fakes,
// because it adds methods in minor releases.
type fakeBatch struct {
	driver.Batch
	conn *fakeConn
	rows [][]any
}

func (b *fakeBatch) Append(v ...any) error {
	row := make([]any, len(v))
	copy(row, v)
	b.rows = append(b.rows, row)
	return nil
}

func (b *fakeBatch) Send() error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()

	b.conn.sendAttempts++
	if b.conn.failures > 0 {
		b.conn.failures--
		return b.conn.failWith
	}
	// Only an acknowledged send counts as delivered.
	b.conn.sent = append(b.conn.sent, b.rows...)
	b.conn.batches++
	if b.conn.onSend != nil {
		b.conn.onSend()
	}
	return nil
}

func (b *fakeBatch) Close() error { return nil }
func (b *fakeBatch) Abort() error { return nil }

type fakeConn struct {
	mu           sync.Mutex
	sent         [][]any
	batches      int
	sendAttempts int
	failures     int
	failWith     error
	onSend       func()
}

func (c *fakeConn) PrepareBatch(_ context.Context, _ string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	return &fakeBatch{conn: c}, nil
}

func (c *fakeConn) Ping(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failures > 0 {
		c.failures--
		return c.failWith
	}
	return nil
}

func (c *fakeConn) delivered() [][]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]any, len(c.sent))
	copy(out, c.sent)
	return out
}

func (c *fakeConn) batchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.batches
}

func (c *fakeConn) setFailures(n int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures = n
	c.failWith = err
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type harness struct {
	writer  *Writer
	conn    *fakeConn
	cursors *cursor.Store
	spool   *wal.Log
	m       *metrics.Metrics
}

func newHarness(t *testing.T, cfg Config) *harness {
	return newHarnessWithWAL(t, cfg, 0)
}

func newHarnessWithWAL(t *testing.T, cfg Config, walMaxBytes int64) *harness {
	t.Helper()

	if cfg.QueueSize == 0 {
		cfg.QueueSize = 64
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 10
	}
	if cfg.BatchTimeout == 0 {
		cfg.BatchTimeout = 20 * time.Millisecond
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	if cfg.RetryMin == 0 {
		cfg.RetryMin = time.Millisecond
	}
	if cfg.RetryMax == 0 {
		cfg.RetryMax = 10 * time.Millisecond
	}
	cfg.Table = "`kive`.`logs`"
	cfg.Enrich = enrich.Options{HostName: "worker-1", ClientAddress: "10.0.0.8", MaxValueLength: 512}

	cursors, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}
	conn := &fakeConn{}
	m := metrics.New()

	var spool *wal.Log
	if walMaxBytes > 0 {
		dir := filepath.Join(t.TempDir(), "wal")
		var err error
		spool, err = wal.Open(wal.Options{Dir: dir, MaxBytes: walMaxBytes})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = spool.Close() })
		m.WalCapacityBytes.Set(float64(walMaxBytes))
	}

	return &harness{
		writer:  New(conn, cfg, cursors, spool, m, discardLogger()),
		conn:    conn,
		cursors: cursors,
		spool:   spool,
		m:       m,
	}
}

func (h *harness) start(t *testing.T) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.writer.Run(ctx)
	}()
	return func() {
		h.writer.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("writer did not finish")
		}
		cancel()
	}
}

func testLine(name, body string, ts time.Time) dockerlogs.Line {
	return dockerlogs.Line{
		Container: dockerlogs.Container{
			ID:   "cid-" + name,
			Name: name,
			Labels: map[string]string{
				enrich.LabelBucket:     "bkt7",
				enrich.LabelJob:        "postgres",
				enrich.LabelAllocation: "alloc-9",
			},
		},
		Timestamp: ts,
		Stream:    dockerlogs.StreamStdout,
		Body:      body,
		Hash:      cursor.HashLine(body),
	}
}

// The column order in the INSERT statement is positional, so the mapping from a
// log line to appended values is a contract with the schema.
func TestWriteMapsRowOntoSchemaColumns(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1})
	stop := h.start(t)

	ts := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	if err := h.writer.Write(context.Background(), testLine("bkt7-postgres", "[ERROR] boom", ts)); err != nil {
		t.Fatal(err)
	}
	stop()

	rows := h.conn.delivered()
	if len(rows) != 1 {
		t.Fatalf("delivered %d rows, want 1", len(rows))
	}
	row := rows[0]
	if len(row) != 11 {
		t.Fatalf("appended %d values, want 11 to match the INSERT column list", len(row))
	}

	if got := row[0].(time.Time); !got.Equal(ts) {
		t.Errorf("Timestamp = %v, want %v", got, ts)
	}
	if row[1] != "ERROR" {
		t.Errorf("SeverityText = %v, want ERROR", row[1])
	}
	if row[2] != uint8(17) {
		t.Errorf("SeverityNumber = %v, want 17", row[2])
	}
	if row[3] != "bkt7" {
		t.Errorf("Bucket = %v, want bkt7", row[3])
	}
	if row[4] != "postgres" {
		t.Errorf("Job = %v, want postgres", row[4])
	}
	if row[5] != "alloc-9" {
		t.Errorf("Allocation = %v, want alloc-9", row[5])
	}
	if row[6] != "worker-1" {
		t.Errorf("Host = %v, want worker-1", row[6])
	}
	if row[7] != "bkt7-postgres" {
		t.Errorf("Container = %v, want bkt7-postgres", row[7])
	}
	if row[8] != "10.0.0.8" {
		t.Errorf("SourceIP = %v, want 10.0.0.8", row[8])
	}
	if row[9] != dockerlogs.StreamStdout {
		t.Errorf("Stream = %v", row[9])
	}
	if row[10] != "[ERROR] boom" {
		t.Errorf("Body = %v", row[10])
	}
}

func TestWriteMapsLog4jSeverity(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1})
	stop := h.start(t)

	ts := time.Date(2026, 9, 8, 13, 55, 37, 313000000, time.UTC)
	body := "2026-09-08 13:55:37,313 [myid:] - WARN [SendWorker:3] - Send worker leaving thread"
	if err := h.writer.Write(context.Background(), testLine("bkt7-zookeeper", body, ts)); err != nil {
		t.Fatal(err)
	}
	stop()

	rows := h.conn.delivered()
	if len(rows) != 1 {
		t.Fatalf("delivered %d rows, want 1", len(rows))
	}
	if got := rows[0][1]; got != "WARN" {
		t.Errorf("SeverityText = %v, want WARN", got)
	}
	if got := rows[0][2]; got != uint8(13) {
		t.Errorf("SeverityNumber = %v, want 13", got)
	}
}

func TestWriteMapsExceptionStackSeverity(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1})
	stop := h.start(t)

	ts := time.Date(2026, 9, 8, 13, 55, 37, 0, time.UTC)
	body := "java.lang.InterruptedException: null\nat org.apache.zookeeper.server.quorum.QuorumCnxManager.run(QuorumCnxManager.java:1274)"
	if err := h.writer.Write(context.Background(), testLine("bkt7-zookeeper", body, ts)); err != nil {
		t.Fatal(err)
	}
	stop()

	rows := h.conn.delivered()
	if len(rows) != 1 {
		t.Fatalf("delivered %d rows, want 1", len(rows))
	}
	if got := rows[0][1]; got != "ERROR" {
		t.Errorf("SeverityText = %v, want ERROR for Observe's errors preset", got)
	}
	if got := rows[0][2]; got != uint8(17) {
		t.Errorf("SeverityNumber = %v, want 17", got)
	}
}

func TestBatchesFillToBatchSize(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 5, BatchTimeout: time.Hour})
	stop := h.start(t)

	base := time.Now()
	for i := 0; i < 10; i++ {
		if err := h.writer.Write(context.Background(), testLine("svc", "line", base.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 10 })
	stop()

	if got := h.conn.batchCount(); got != 2 {
		t.Errorf("sent %d batches for 10 rows at batch-size 5, want 2", got)
	}
}

// A quiet container must not have its last few lines sit in the queue forever.
func TestPartialBatchFlushesOnTimeout(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1000, BatchTimeout: 20 * time.Millisecond})
	stop := h.start(t)
	defer stop()

	if err := h.writer.Write(context.Background(), testLine("svc", "lonely", time.Now())); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
}

// The central invariant: a cursor may only move once ClickHouse has the data.
// If it moved on enqueue, a crash would skip rows that were never written.
func TestCursorAdvancesOnlyAfterAcknowledgement(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond})
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	stop := h.start(t)

	ts := time.Date(2026, 5, 5, 0, 0, 0, 0, time.UTC)
	if err := h.writer.Write(context.Background(), testLine("svc", "important", ts)); err != nil {
		t.Fatal(err)
	}

	// Wait until an insert has actually been attempted and rejected, then
	// check that the failure left the cursor untouched.
	waitFor(t, func() bool { return testutil.ToFloat64(h.m.WriteErrors.WithLabelValues("retryable")) > 0 })
	if _, ok := h.cursors.Get("svc"); ok {
		t.Fatal("cursor advanced before ClickHouse acknowledged the insert")
	}

	h.conn.setFailures(0, nil)
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	stop()

	c, ok := h.cursors.Get("svc")
	if !ok {
		t.Fatal("cursor was not committed after a successful insert")
	}
	if !c.LastTS.Equal(ts) {
		t.Errorf("cursor LastTS = %v, want %v", c.LastTS, ts)
	}
	if !h.cursors.Seen("svc", ts, cursor.HashLine("important")) {
		t.Error("the committed cursor must fingerprint the line so resume can dedupe it")
	}
}

// Retries must not drop or duplicate rows: the batch is kept and re-sent.
func TestFailedBatchIsRetriedNotDiscarded(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 3, BatchTimeout: 10 * time.Millisecond})
	h.conn.setFailures(2, errors.New("i/o timeout"))

	stop := h.start(t)

	base := time.Now()
	for i := 0; i < 3; i++ {
		if err := h.writer.Write(context.Background(), testLine("svc", "line", base.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 3 })
	stop()

	if got := len(h.conn.delivered()); got != 3 {
		t.Fatalf("delivered %d rows, want exactly 3 despite the retries", got)
	}
	if got := testutil.ToFloat64(h.m.WriteErrors.WithLabelValues("retryable")); got != 2 {
		t.Errorf("retryable write errors = %v, want 2", got)
	}
	if got := testutil.ToFloat64(h.m.RowsRetried); got != 6 {
		t.Errorf("rows retried = %v, want 6 (3 rows over 2 failed attempts)", got)
	}
}

// Backpressure, not dropping, is how the agent stays inside its memory budget.
func TestFullQueueBlocksTheWriterInsteadOfDropping(t *testing.T) {
	h := newHarness(t, Config{QueueSize: 2, BatchSize: 1})
	// Deliberately do not start Run, so nothing drains the queue.

	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := h.writer.Write(ctx, testLine("svc", "line", time.Now())); err != nil {
			t.Fatal(err)
		}
	}

	blocked := make(chan error, 1)
	go func() { blocked <- h.writer.Write(ctx, testLine("svc", "overflow", time.Now())) }()

	select {
	case err := <-blocked:
		t.Fatalf("Write returned %v on a full queue; it must block so Docker's log file holds the backlog", err)
	case <-time.After(100 * time.Millisecond):
	}

	waitFor(t, func() bool { return testutil.ToFloat64(h.m.QueueBlocked) == 1 })

	// Draining one row must let the blocked writer through.
	stop := h.start(t)
	select {
	case err := <-blocked:
		if err != nil {
			t.Fatalf("blocked Write failed after the queue drained: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write stayed blocked after the queue drained")
	}
	stop()

	waitFor(t, func() bool { return testutil.ToFloat64(h.m.QueueBlocked) == 0 })
}

// A blocked writer must still unwind when its tail is cancelled, or shutdown
// deadlocks.
func TestBlockedWriteUnblocksOnContextCancel(t *testing.T) {
	h := newHarness(t, Config{QueueSize: 1, BatchSize: 1})

	ctx, cancel := context.WithCancel(context.Background())
	if err := h.writer.Write(ctx, testLine("svc", "line", time.Now())); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() { result <- h.writer.Write(ctx, testLine("svc", "blocked", time.Now())) }()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Write returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked Write ignored its cancelled context")
	}
}

// kive_log_errors_total replaces the collector's count connector, so both the
// name and the label values matter to existing alerts.
func TestLogErrorsCounterMatchesCollectorContract(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 3, BatchTimeout: 10 * time.Millisecond})
	stop := h.start(t)

	base := time.Now()
	lines := []string{"[ERROR] one", "[FATAL] two", "all is well"}
	for i, body := range lines {
		if err := h.writer.Write(context.Background(), testLine("svc", body, base.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 3 })
	stop()

	got := testutil.ToFloat64(h.m.LogErrors.WithLabelValues("bkt7", "postgres"))
	if got != 2 {
		t.Fatalf("kive_log_errors_total{source_bucket=bkt7,source_job=postgres} = %v, want 2", got)
	}
}

// Counting on acknowledgement rather than on read is what keeps retries from
// inflating the error rate and tripping a spike alert during an outage.
func TestLogErrorsAreNotDoubleCountedOnRetry(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond})
	h.conn.setFailures(3, errors.New("connection refused"))

	stop := h.start(t)
	if err := h.writer.Write(context.Background(), testLine("svc", "[ERROR] flapping", time.Now())); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	stop()

	if got := testutil.ToFloat64(h.m.LogErrors.WithLabelValues("bkt7", "postgres")); got != 1 {
		t.Fatalf("kive_log_errors_total = %v after 3 failed attempts, want 1", got)
	}
}

func TestUnlabelledContainerCountsAsUnknown(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond})
	stop := h.start(t)

	line := testLine("svc", "[ERROR] boom", time.Now())
	line.Container.Labels = nil
	if err := h.writer.Write(context.Background(), line); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	stop()

	if got := testutil.ToFloat64(h.m.LogErrors.WithLabelValues("unknown", "unknown")); got != 1 {
		t.Fatalf("unlabelled errors = %v, want 1 counted as unknown/unknown", got)
	}
}

func TestCommitTracksMaxTimestampPerContainer(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 6, BatchTimeout: 20 * time.Millisecond})
	stop := h.start(t)

	base := time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)
	// Two containers interleaved, with two lines sharing container a's newest
	// timestamp so both fingerprints must be retained.
	writes := []struct {
		name string
		body string
		ts   time.Time
	}{
		{"a", "a1", base},
		{"b", "b1", base.Add(time.Second)},
		{"a", "a2", base.Add(2 * time.Second)},
		{"a", "a3", base.Add(2 * time.Second)},
		{"b", "b2", base.Add(3 * time.Second)},
		{"a", "a0", base.Add(-time.Second)},
	}
	for _, w := range writes {
		if err := h.writer.Write(context.Background(), testLine(w.name, w.body, w.ts)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 6 })
	stop()

	a, ok := h.cursors.Get("a")
	if !ok || !a.LastTS.Equal(base.Add(2*time.Second)) {
		t.Fatalf("cursor a = %v, want %v", a.LastTS, base.Add(2*time.Second))
	}
	if !h.cursors.Seen("a", a.LastTS, cursor.HashLine("a2")) || !h.cursors.Seen("a", a.LastTS, cursor.HashLine("a3")) {
		t.Error("both lines sharing the newest timestamp must be in the dedupe window")
	}

	b, ok := h.cursors.Get("b")
	if !ok || !b.LastTS.Equal(base.Add(3*time.Second)) {
		t.Fatalf("cursor b = %v, want %v", b.LastTS, base.Add(3*time.Second))
	}
}

func TestClassifyErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"network failure", errors.New("dial tcp: connection refused"), "retryable"},
		{"timeout", context.DeadlineExceeded, "retryable"},
		// Server-side backpressure, not a defect: the profile caps concurrent
		// inserts at 8 across every agent on the cluster.
		{"too many simultaneous queries", &clickhouse.Exception{Code: 202}, "retryable"},
		{"memory limit exceeded", &clickhouse.Exception{Code: 241}, "retryable"},
		{"authentication failed", &clickhouse.Exception{Code: 516}, "fatal"},
		{"access denied", &clickhouse.Exception{Code: 497}, "fatal"},
		{"unknown table", &clickhouse.Exception{Code: 60}, "fatal"},
		{"unknown database", &clickhouse.Exception{Code: 81}, "fatal"},
		{"type mismatch", &clickhouse.Exception{Code: 53}, "fatal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := classify(tc.err); got != tc.want {
				t.Fatalf("classify(%v) = %s, want %s", tc.err, got, tc.want)
			}
		})
	}
}

// A fatal error keeps being retried, but readiness has to drop so an operator
// is told rather than left watching a silent backlog.
func TestFatalErrorTripsReadinessButKeepsRetrying(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond})
	h.conn.setFailures(1_000_000, &clickhouse.Exception{Code: 516, Message: "authentication failed"})

	stop := h.start(t)
	if err := h.writer.Write(context.Background(), testLine("svc", "line", time.Now())); err != nil {
		t.Fatal(err)
	}

	waitFor(t, func() bool { return !h.writer.Healthy() })
	if got := testutil.ToFloat64(h.m.WriteErrors.WithLabelValues("fatal")); got == 0 {
		t.Error("a credential failure should be classified as fatal")
	}

	// Recovery must clear it again.
	h.conn.setFailures(0, nil)
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	stop()

	if !h.writer.Healthy() {
		t.Fatal("readiness did not recover after a successful insert")
	}
}

func TestIdlePingUpdatesClickHouseUp(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1000, BatchTimeout: 20 * time.Millisecond})
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	waitFor(t, func() bool { return testutil.ToFloat64(h.m.ClickHouseUp) == 0 })
}

func TestStalledSecondsRisesWhileFailing(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond})
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	if err := h.writer.Write(ctx, testLine("svc", "line", time.Now())); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return testutil.ToFloat64(h.m.ClickHouseUp) == 0 })
	waitFor(t, func() bool { return testutil.ToFloat64(h.m.WriteStalled) > 0 })
}

func TestCloseDrainsRemainingRows(t *testing.T) {
	h := newHarness(t, Config{QueueSize: 64, BatchSize: 2, BatchTimeout: time.Hour})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.writer.Run(ctx)
	}()

	base := time.Now()
	for i := 0; i < 7; i++ {
		if err := h.writer.Write(ctx, testLine("svc", "line", base.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}

	// Close must flush everything queued, including the trailing partial batch,
	// even though the batch timeout is effectively infinite.
	h.writer.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after Close")
	}

	if got := len(h.conn.delivered()); got != 7 {
		t.Fatalf("delivered %d rows after Close, want all 7", got)
	}
}

func TestContainerFieldsAreCachedPerContainer(t *testing.T) {
	h := newHarness(t, Config{BatchSize: 2, BatchTimeout: 20 * time.Millisecond})
	stop := h.start(t)

	base := time.Now()
	for i := 0; i < 2; i++ {
		if err := h.writer.Write(context.Background(), testLine("svc", "line", base.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(h.conn.delivered()) == 2 })
	stop()

	rows := h.conn.delivered()
	if rows[0][4] != "postgres" || rows[1][4] != "postgres" {
		t.Fatalf("Job = (%v, %v), want postgres on both rows", rows[0][4], rows[1][4])
	}
	if rows[0][7] != "svc" || rows[1][7] != "svc" {
		t.Fatalf("Container = (%v, %v), want svc on both rows", rows[0][7], rows[1][7])
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met within 5s")
}

func TestClickHouseDownDrainsQueueIntoWAL(t *testing.T) {
	h := newHarnessWithWAL(t, Config{QueueSize: 2, BatchSize: 1, BatchTimeout: 10 * time.Millisecond}, 1<<20)
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	ts := time.Now()
	for i := 0; i < 3; i++ {
		if err := h.writer.Write(ctx, testLine("svc", "line", ts.Add(time.Duration(i)))); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, func() bool { return h.spool.Records() >= 1 })
	waitFor(t, func() bool { return len(h.conn.delivered()) == 0 })

	h.conn.setFailures(0, nil)
	waitFor(t, func() bool { return len(h.conn.delivered()) == 3 })
	cancel()
	_ = h.writer.Wait(context.Background())

	if got := testutil.ToFloat64(h.m.WalRecordsWritten); got == 0 {
		t.Fatalf("wal_records_written_total = %v, want > 0", got)
	}
}

func TestCursorAdvancesOnlyAfterWALReplayAcknowledged(t *testing.T) {
	h := newHarnessWithWAL(t, Config{QueueSize: 4, BatchSize: 1, BatchTimeout: 10 * time.Millisecond}, 1<<20)
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	ts := time.Date(2026, 5, 5, 0, 0, 0, 0, time.UTC)
	if err := h.writer.Write(ctx, testLine("svc", "important", ts)); err != nil {
		t.Fatal(err)
	}

	waitFor(t, func() bool { return h.spool.Records() == 1 })
	if _, ok := h.cursors.Get("svc"); ok {
		t.Fatal("cursor advanced before ClickHouse acknowledged WAL replay")
	}

	h.conn.setFailures(0, nil)
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	cancel()
	_ = h.writer.Wait(context.Background())

	c, ok := h.cursors.Get("svc")
	if !ok || !c.LastTS.Equal(ts) {
		t.Fatalf("cursor = %+v, want LastTS %v", c, ts)
	}
}

func TestRestartReplaysSpilledWAL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	cfg := Config{
		QueueSize:    4,
		BatchSize:    4,
		BatchTimeout: 10 * time.Millisecond,
		RetryMin:     time.Millisecond,
		RetryMax:     10 * time.Millisecond,
		Table:        "`kive`.`logs`",
		Enrich:       enrich.Options{HostName: "worker-1", ClientAddress: "10.0.0.8", MaxValueLength: 512},
	}

	cursors, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}
	spool, err := wal.Open(wal.Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	conn := &fakeConn{failures: 1_000_000, failWith: errors.New("down")}
	m := metrics.New()
	w := New(conn, cfg, cursors, spool, m, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = w.Run(ctx) }()

	ts := time.Now()
	if err := w.Write(ctx, testLine("svc", "persist-me", ts)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return spool.Records() == 1 })
	cancel()
	_ = w.Wait(context.Background())
	_ = spool.Close()

	conn2 := &fakeConn{}
	spool2, err := wal.Open(wal.Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = spool2.Close() }()
	w2 := New(conn2, cfg, cursors, spool2, m, discardLogger())

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go func() { _ = w2.Run(ctx2) }()

	waitFor(t, func() bool { return len(conn2.delivered()) == 1 })
}

func TestReplayUsesStoredLabelsForGoneContainer(t *testing.T) {
	h := newHarnessWithWAL(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond}, 1<<20)
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	if err := h.writer.Write(ctx, testLine("svc", "[ERROR] boom", time.Now())); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return h.spool.Records() == 1 })

	h.conn.setFailures(0, nil)
	waitFor(t, func() bool { return len(h.conn.delivered()) == 1 })
	cancel()
	_ = h.writer.Wait(context.Background())

	if got := testutil.ToFloat64(h.m.LogErrors.WithLabelValues("bkt7", "postgres")); got != 1 {
		t.Fatalf("kive_log_errors_total = %v, want 1 from replayed WAL row", got)
	}
	if h.conn.delivered()[0][4] != "postgres" {
		t.Fatalf("Job = %v, want postgres from replayed WAL row", h.conn.delivered()[0][4])
	}
}

func TestWriterSkipsCorruptWALFrame(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	spool, err := wal.Open(wal.Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now()
	if err := spool.Append(wal.Block{Lines: []dockerlogs.Line{testLine("svc", "good line", ts)}}); err != nil {
		t.Fatal(err)
	}
	_ = spool.Close()

	segPath := filepath.Join(dir, "00000001.wal")
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(segPath, append(corruptWALFrame(1), data...), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		QueueSize:    4,
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		RetryMin:     time.Millisecond,
		RetryMax:     10 * time.Millisecond,
		Timeout:      time.Second,
		Table:        "`kive`.`logs`",
		Enrich:       enrich.Options{HostName: "worker-1", ClientAddress: "10.0.0.8", MaxValueLength: 512},
	}
	cursors, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}
	spool, err = wal.Open(wal.Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	conn := &fakeConn{}
	m := metrics.New()
	w := New(conn, cfg, cursors, spool, m, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = w.Run(ctx) }()
	waitFor(t, func() bool { return len(conn.delivered()) == 1 })
	cancel()
	w.Close()
	if err := w.Wait(context.Background()); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	if got := conn.delivered()[0][10]; got != "good line" {
		t.Fatalf("Body = %v, want good line after skipping corrupt frame", got)
	}
	if got := testutil.ToFloat64(m.WalErrors); got == 0 {
		t.Fatal("wal_errors_total should increment when a corrupt frame is skipped")
	}
}

func corruptWALFrame(records uint32) []byte {
	const (
		blockMagic      = 0x57414c31
		blockHeaderSize = 24
	)
	raw := []byte(`{not-json`)
	stored := raw
	frame := make([]byte, blockHeaderSize+len(stored))
	binary.BigEndian.PutUint32(frame[0:4], blockMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(raw)))
	binary.BigEndian.PutUint32(frame[8:12], uint32(len(stored)))
	binary.BigEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(stored))
	binary.BigEndian.PutUint32(frame[16:20], records)
	binary.BigEndian.PutUint32(frame[20:24], 0)
	copy(frame[blockHeaderSize:], stored)
	return frame
}

func TestFullQueueAndFullWALDoNotDeadlock(t *testing.T) {
	h := newHarnessWithWAL(t, Config{QueueSize: 2, BatchSize: 1, BatchTimeout: 5 * time.Millisecond}, 512)
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ts := time.Now()
	for {
		err := h.spool.Append(wal.Block{Lines: []dockerlogs.Line{
			testLine("svc", "prefill "+strings.Repeat("z", 200), ts),
		}})
		if errors.Is(err, wal.ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	// More rows than the queue holds, against a spool that cannot take them.
	const rows = 12
	written := make(chan error, rows)
	for i := 0; i < rows; i++ {
		body := "overflow-" + strconv.Itoa(i)
		go func() { written <- h.writer.Write(ctx, testLine("svc", body, ts.Add(time.Duration(i)))) }()
	}

	waitFor(t, func() bool { return testutil.ToFloat64(h.m.WalFull) == 1 })

	h.conn.setFailures(0, nil)
	for i := 0; i < rows; i++ {
		select {
		case err := <-written:
			if err != nil {
				t.Fatalf("Write failed: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("the pipeline wedged with a full queue and a full WAL")
		}
	}

	waitFor(t, func() bool { return len(h.conn.delivered()) >= rows })
}

// Shutdown ordering is supposed to stop every tail before the writer closes.
// Relying on that from a distance is fragile, and both obvious implementations
// punish the mistake harshly: closing the queue panics the producer, and leaving
// it open parks the producer on a send no one will ever complete. Write has to
// return instead.
func TestWriteAfterCloseReportsClosedInsteadOfBlocking(t *testing.T) {
	h := newHarness(t, Config{QueueSize: 8, BatchSize: 4, BatchTimeout: 5 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.writer.Run(ctx)
	}()

	// Producers that keep going past Close, hard enough to fill the queue and
	// leave several of them parked on a send.
	var producers sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for j := 0; j < 500; j++ {
				if err := h.writer.Write(ctx, testLine("svc", "line", time.Now())); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}

	time.Sleep(10 * time.Millisecond)
	h.writer.Close()

	stopped := make(chan struct{})
	go func() {
		producers.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("producers never came back from Write after Close")
	}

	// Whether a producer was mid-send when Close landed is a matter of timing,
	// but the reason it stopped is not: nothing here cancels a context.
	for i := 0; i < 8; i++ {
		if err := <-errs; err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("Write error = %v, want ErrClosed", err)
		}
	}

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after Close")
	}

	// And once Run is done, the answer is no longer up to timing.
	if err := h.writer.Write(ctx, testLine("svc", "far too late", time.Now())); !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Run returned = %v, want ErrClosed", err)
	}
}

// wal_full drives an alert about possible loss, so it has to describe the spool.
// Clearing it on any successful insert made it flap to zero while the spool was
// still at capacity.
func TestWalFullSurvivesASuccessfulInsert(t *testing.T) {
	h := newHarnessWithWAL(t, Config{QueueSize: 4, BatchSize: 1, BatchTimeout: 5 * time.Millisecond}, 512)

	ts := time.Now()
	for {
		err := h.spool.Append(wal.Block{Lines: []dockerlogs.Line{
			testLine("svc", "prefill "+strings.Repeat("z", 200), ts),
		}})
		if errors.Is(err, wal.ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !h.spool.Full() {
		t.Fatal("the spool should be at capacity")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	// Replay succeeds immediately, but the spool holds more than one block, so
	// it is still full.
	waitFor(t, func() bool { return len(h.conn.delivered()) > 0 })
	if h.spool.Full() && testutil.ToFloat64(h.m.WalFull) != 1 {
		t.Fatal("wal_full was cleared by a successful insert while the spool was still full")
	}

	waitFor(t, func() bool { return h.spool.Records() == 0 })
	waitFor(t, func() bool { return testutil.ToFloat64(h.m.WalFull) == 0 })
}

func TestWalFullMetricWithoutDropping(t *testing.T) {
	h := newHarnessWithWAL(t, Config{BatchSize: 1, BatchTimeout: 10 * time.Millisecond}, 512)
	h.conn.setFailures(1_000_000, errors.New("connection refused"))

	ts := time.Now()
	for {
		err := h.spool.Append(wal.Block{Lines: []dockerlogs.Line{
			testLine("svc", "prefill "+strings.Repeat("z", 200), ts),
		}})
		if errors.Is(err, wal.ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.writer.Run(ctx) }()

	if err := h.writer.Write(ctx, testLine("svc", "overflow", ts)); err != nil {
		t.Fatal(err)
	}

	waitFor(t, func() bool { return testutil.ToFloat64(h.m.WalFull) == 1 })
	if got := testutil.ToFloat64(h.m.LinesDropped.WithLabelValues("rate_limit")); got != 0 {
		t.Fatalf("log_lines_dropped_total = %v, want 0", got)
	}
	cancel()
}
