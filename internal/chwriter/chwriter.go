// Package chwriter batches log lines into ClickHouse.
//
// Two invariants drive the design:
//
//   - Memory is bounded by a fixed queue. When it fills, writers block rather
//     than the queue growing or lines being discarded. Docker's own log file
//     becomes the backlog until the WAL absorbs overflow during ClickHouse
//     outages.
//
//   - Cursors advance only after ClickHouse acknowledges an insert. That makes
//     delivery at-least-once: a crash mid-flight replays a small overlap, which
//     the cursor's dedupe window collapses.
package chwriter

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/kive-sh/kive_node_agent/internal/backoff"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
	"github.com/kive-sh/kive_node_agent/internal/severity"
	"github.com/kive-sh/kive_node_agent/internal/wal"
)

// Row is one otel_logs record.
type Row struct {
	Timestamp          time.Time
	SeverityText       string
	SeverityNumber     uint8
	ServiceName        string
	Body               string
	ResourceAttributes map[string]string
	LogAttributes      map[string]string

	// Bookkeeping that never reaches ClickHouse.
	key    string // cursor key: container name
	id     string // container ID
	hash   uint64
	bucket string
	job    string
}

// Config configures the writer.
type Config struct {
	// Table is the backtick-quoted target, e.g. `otel`.`otel_logs`.
	Table        string
	QueueSize    int
	BatchSize    int
	BatchTimeout time.Duration
	Timeout      time.Duration
	Enrich       enrich.Options

	// RetryMin and RetryMax bound the insert retry schedule. Zero uses the
	// package defaults; tests shrink them so a retry path does not cost
	// seconds of wall clock.
	RetryMin time.Duration
	RetryMax time.Duration
}

// Conn is the slice of the ClickHouse driver the writer actually uses.
// Depending on this rather than driver.Conn keeps the writer testable without
// standing up a server, and insulates it from methods the driver adds in minor
// releases. A driver.Conn satisfies it.
type Conn interface {
	PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (driver.Batch, error)
}

// Writer implements dockerlogs.Sink.
type Writer struct {
	conn      Conn
	cfg       Config
	cur       *cursor.Store
	wal       *wal.Log
	m         *metrics.Metrics
	log       *slog.Logger
	statement string

	rows      chan Row
	done      chan struct{}
	closeOnce sync.Once

	blocked     atomic.Int64
	fatal       atomic.Bool
	lastSuccess atomic.Int64 // unix nanoseconds
	lastErr     error

	// Container attributes are constant for a container's lifetime, so they are
	// built once instead of per line. The maps are shared read-only across rows.
	attrMu    sync.RWMutex
	attrCache map[string]map[string]string

	stdoutAttrs map[string]string
	stderrAttrs map[string]string
}

var _ dockerlogs.Sink = (*Writer)(nil)

// New builds a writer around an established connection. wal may be nil to
// disable the on-disk spool.
func New(conn Conn, cfg Config, cur *cursor.Store, spool *wal.Log, m *metrics.Metrics, log *slog.Logger) *Writer {
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = backoff.Min
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = backoff.Max
	}
	w := &Writer{
		conn: conn,
		cfg:  cfg,
		cur:  cur,
		wal:  spool,
		m:    m,
		log:  log,
		statement: "INSERT INTO " + cfg.Table +
			" (Timestamp, SeverityText, SeverityNumber, ServiceName, Body, ResourceAttributes, LogAttributes)",
		rows:        make(chan Row, cfg.QueueSize),
		done:        make(chan struct{}),
		attrCache:   make(map[string]map[string]string),
		stdoutAttrs: enrich.LogAttrs(dockerlogs.StreamStdout, cfg.Enrich),
		stderrAttrs: enrich.LogAttrs(dockerlogs.StreamStderr, cfg.Enrich),
	}
	w.lastSuccess.Store(time.Now().UnixNano())
	m.QueueCapacity.Set(float64(cfg.QueueSize))
	w.updateWalMetrics()
	return w
}

// Write maps a log line onto a row and enqueues it, blocking while the queue is
// full. It satisfies dockerlogs.Sink.
func (w *Writer) Write(ctx context.Context, line dockerlogs.Line) error {
	return w.enqueue(ctx, w.rowFromLine(line))
}

func (w *Writer) rowFromLine(line dockerlogs.Line) Row {
	text, number := severity.Classify(line.Body)
	bucket, job := enrich.Identity(line.Container)

	logAttrs := w.stdoutAttrs
	if line.Stream == dockerlogs.StreamStderr {
		logAttrs = w.stderrAttrs
	}

	return Row{
		Timestamp:          line.Timestamp,
		SeverityText:       text,
		SeverityNumber:     number,
		ServiceName:        line.Container.ResourceID(),
		Body:               line.Body,
		ResourceAttributes: w.resourceAttrs(line.Container),
		LogAttributes:      logAttrs,
		key:                line.Container.Name,
		id:                 line.Container.ID,
		hash:               line.Hash,
		bucket:             bucket,
		job:                job,
	}
}

func (w *Writer) rowFromWAL(line dockerlogs.Line) Row {
	text, number := severity.Classify(line.Body)
	bucket, job := enrich.Identity(line.Container)

	logAttrs := w.stdoutAttrs
	if line.Stream == dockerlogs.StreamStderr {
		logAttrs = w.stderrAttrs
	}

	return Row{
		Timestamp:          line.Timestamp,
		SeverityText:       text,
		SeverityNumber:     number,
		ServiceName:        line.Container.ResourceID(),
		Body:               line.Body,
		ResourceAttributes: enrich.Resource(line.Container, w.cfg.Enrich),
		LogAttributes:      logAttrs,
		key:                line.Container.Name,
		id:                 line.Container.ID,
		hash:               line.Hash,
		bucket:             bucket,
		job:                job,
	}
}

func (w *Writer) resourceAttrs(c dockerlogs.Container) map[string]string {
	w.attrMu.RLock()
	attrs, ok := w.attrCache[c.ID]
	w.attrMu.RUnlock()
	if ok {
		return attrs
	}

	attrs = enrich.Resource(c, w.cfg.Enrich)

	w.attrMu.Lock()
	// A container ID is never reused, so entries only go stale when containers
	// disappear. Reset wholesale rather than tracking liveness here.
	if len(w.attrCache) > 4096 {
		w.attrCache = make(map[string]map[string]string)
	}
	w.attrCache[c.ID] = attrs
	w.attrMu.Unlock()
	return attrs
}

func (w *Writer) enqueue(ctx context.Context, row Row) error {
	select {
	case w.rows <- row:
		w.m.QueueLength.Set(float64(len(w.rows)))
		return nil
	default:
	}

	// The queue is full. Block instead of dropping: the reader stalling is what
	// keeps memory flat while ClickHouse is slow or unreachable.
	if w.blocked.Add(1) == 1 {
		w.m.QueueBlocked.Set(1)
	}
	defer func() {
		if w.blocked.Add(-1) == 0 {
			w.m.QueueBlocked.Set(0)
		}
	}()

	select {
	case w.rows <- row:
		w.m.QueueLength.Set(float64(len(w.rows)))
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run drains the queue into ClickHouse until the queue is closed and empty, or
// the context is cancelled.
func (w *Writer) Run(ctx context.Context) error {
	defer close(w.done)

	for {
		if ctx.Err() != nil {
			w.spillAll(ctx)
			return ctx.Err()
		}

		if w.wal != nil && w.wal.Records() > 0 {
			block, ok, err := w.wal.PeekBlock()
			if err != nil {
				w.log.Error("wal peek failed", "error", err)
				w.m.WalErrors.Inc()
			} else if ok {
				batch := w.rowsFromBlock(block)
				if w.deliver(ctx, batch, true) {
					if err := w.wal.AckBlock(); err != nil {
						w.log.Error("wal ack failed", "error", err)
						w.m.WalErrors.Inc()
					} else {
						w.m.WalRecordsReplayed.Add(float64(len(batch)))
						w.updateWalMetrics()
					}
					continue
				}
				w.drainQueueToWAL()
				if !backoff.Sleep(ctx, backoff.Jitter(w.cfg.RetryMin)) {
					w.spillAll(ctx)
					return ctx.Err()
				}
				continue
			}
		}

		batch, closed := w.collectBatch(ctx)
		if len(batch) == 0 {
			if closed {
				return nil
			}
			continue
		}

		if w.deliver(ctx, batch, false) {
			continue
		}

		if w.wal != nil {
			if err := w.appendRowsToWAL(batch); err == nil {
				continue
			} else if !errors.Is(err, wal.ErrFull) {
				w.log.Error("wal append failed", "error", err)
				w.m.WalErrors.Inc()
			} else {
				w.m.WalFull.Set(1)
				w.updateWalMetrics()
			}
		}

		if !w.sendInPlace(ctx, batch) {
			w.spillAll(ctx)
			return ctx.Err()
		}
	}
}

func (w *Writer) collectBatch(ctx context.Context) ([]Row, bool) {
	batch := make([]Row, 0, w.cfg.BatchSize)
	timer := time.NewTimer(w.cfg.BatchTimeout)
	defer timer.Stop()
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	select {
	case row, ok := <-w.rows:
		if !ok {
			return batch, true
		}
		batch = append(batch, row)
	case <-ctx.Done():
		return batch, false
	}

	timer.Reset(w.cfg.BatchTimeout)
fill:
	for len(batch) < w.cfg.BatchSize {
		select {
		case row, ok := <-w.rows:
			if !ok {
				break fill
			}
			batch = append(batch, row)
		case <-timer.C:
			break fill
		case <-ctx.Done():
			break fill
		}
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	w.m.QueueLength.Set(float64(len(w.rows)))
	return batch, false
}

// deliver inserts a batch once. It returns true when ClickHouse acknowledged it.
func (w *Writer) deliver(ctx context.Context, batch []Row, _ bool) bool {
	if len(batch) == 0 {
		return true
	}
	start := time.Now()
	err := w.insert(ctx, batch)
	if err == nil {
		w.onInsertSuccess(batch, time.Since(start))
		return true
	}
	w.onInsertFailure(err, batch)
	return false
}

func (w *Writer) sendInPlace(ctx context.Context, batch []Row) bool {
	if len(batch) == 0 {
		return true
	}

	delay := w.cfg.RetryMin
	for attempt := 1; ; attempt++ {
		if w.deliver(ctx, batch, false) {
			return true
		}
		if ctx.Err() != nil {
			return false
		}

		kind := classify(w.lastErr)
		w.log.Warn("clickhouse insert failed, retrying in place",
			"rows", len(batch), "kind", kind, "attempt", attempt)

		if !backoff.Sleep(ctx, backoff.Jitter(delay)) {
			return false
		}
		delay = backoff.NextWithin(delay, w.cfg.RetryMax)
	}
}

func (w *Writer) onInsertSuccess(batch []Row, elapsed time.Duration) {
	w.m.WriteDuration.Observe(elapsed.Seconds())
	w.m.WriteBatches.Inc()
	w.m.LinesWritten.Add(float64(len(batch)))
	w.m.ClickHouseUp.Set(1)
	w.m.WriteStalled.Set(0)
	w.m.WalFull.Set(0)
	w.lastSuccess.Store(time.Now().UnixNano())
	w.fatal.Store(false)
	w.commit(batch)
	w.countLogErrors(batch)
}

func (w *Writer) onInsertFailure(err error, batch []Row) {
	w.lastErr = err
	kind := classify(err)
	w.m.WriteErrors.WithLabelValues(kind).Inc()
	w.m.RowsRetried.Add(float64(len(batch)))
	w.m.ClickHouseUp.Set(0)
	w.m.WriteStalled.Set(time.Since(time.Unix(0, w.lastSuccess.Load())).Seconds())
	if kind == "fatal" {
		w.fatal.Store(true)
	}
}

func (w *Writer) rowsFromBlock(block wal.Block) []Row {
	rows := make([]Row, 0, len(block.Lines))
	for _, line := range block.Lines {
		rows = append(rows, w.rowFromWAL(line))
	}
	return rows
}

func (w *Writer) rowsToBlock(rows []Row) wal.Block {
	lines := make([]dockerlogs.Line, 0, len(rows))
	for i := range rows {
		lines = append(lines, w.rowToLine(&rows[i]))
	}
	return wal.Block{Lines: lines}
}

func (w *Writer) rowToLine(row *Row) dockerlogs.Line {
	labels := make(map[string]string)
	for k, v := range row.ResourceAttributes {
		switch k {
		case enrich.AttrContainerID, enrich.AttrContainerName, enrich.AttrHostName:
			continue
		default:
			labels[k] = v
		}
	}
	stream := row.LogAttributes[enrich.AttrIOStream]
	return dockerlogs.Line{
		Container: dockerlogs.Container{
			ID:     row.id,
			Name:   row.key,
			Labels: labels,
		},
		Timestamp: row.Timestamp,
		Stream:    stream,
		Body:      row.Body,
		Hash:      row.hash,
	}
}

func (w *Writer) appendRowsToWAL(batch []Row) error {
	block := w.rowsToBlock(batch)
	if err := w.wal.Append(block); err != nil {
		return err
	}
	w.m.WalRecordsWritten.Add(float64(len(batch)))
	w.m.WalFull.Set(0)
	w.updateWalMetrics()
	return nil
}

func (w *Writer) drainQueueToWAL() {
	if w.wal == nil {
		return
	}
	for {
		select {
		case row := <-w.rows:
			if err := w.appendRowsToWAL([]Row{row}); err != nil {
				if errors.Is(err, wal.ErrFull) {
					w.m.WalFull.Set(1)
					w.updateWalMetrics()
				}
				w.rows <- row
				w.m.QueueLength.Set(float64(len(w.rows)))
				return
			}
			w.m.QueueLength.Set(float64(len(w.rows)))
		default:
			return
		}
	}
}

func (w *Writer) spillAll(ctx context.Context) {
	if w.wal == nil {
		return
	}
	var pending []Row
	for {
		select {
		case row, ok := <-w.rows:
			if !ok {
				goto flush
			}
			pending = append(pending, row)
			if len(pending) >= w.cfg.BatchSize {
				if err := w.appendRowsToWAL(pending); err != nil {
					w.log.Error("wal spill failed during shutdown", "rows", len(pending), "error", err)
					w.m.WalErrors.Inc()
				}
				pending = pending[:0]
			}
		default:
			goto flush
		}
	}
flush:
	if len(pending) > 0 {
		if err := w.appendRowsToWAL(pending); err != nil {
			w.log.Error("wal spill failed during shutdown", "rows", len(pending), "error", err)
			w.m.WalErrors.Inc()
		}
	}
	_ = ctx
}

func (w *Writer) updateWalMetrics() {
	if w.wal == nil {
		return
	}
	w.m.WalBytes.Set(float64(w.wal.Bytes()))
	w.m.WalRecords.Set(float64(w.wal.Records()))
}

func (w *Writer) insert(ctx context.Context, batch []Row) error {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	defer cancel()

	b, err := w.conn.PrepareBatch(ctx, w.statement)
	if err != nil {
		return err
	}
	defer func() { _ = b.Close() }()

	for i := range batch {
		row := &batch[i]
		if err := b.Append(
			row.Timestamp,
			row.SeverityText,
			row.SeverityNumber,
			row.ServiceName,
			row.Body,
			row.ResourceAttributes,
			row.LogAttributes,
		); err != nil {
			return err
		}
	}
	return b.Send()
}

// commit advances each container's cursor to the newest timestamp in the batch,
// recording the fingerprints of every line sharing that timestamp so the
// inclusive `since` overlap can be recognized on resume.
func (w *Writer) commit(batch []Row) {
	type mark struct {
		id     string
		ts     time.Time
		hashes []uint64
	}

	marks := make(map[string]*mark)
	for i := range batch {
		row := &batch[i]
		if row.key == "" || row.Timestamp.IsZero() {
			continue
		}
		m, ok := marks[row.key]
		if !ok {
			marks[row.key] = &mark{id: row.id, ts: row.Timestamp, hashes: []uint64{row.hash}}
			continue
		}
		switch {
		case row.Timestamp.After(m.ts):
			m.id = row.id
			m.ts = row.Timestamp
			m.hashes = []uint64{row.hash}
		case row.Timestamp.Equal(m.ts):
			m.hashes = append(m.hashes, row.hash)
		}
	}

	for key, m := range marks {
		w.cur.Commit(key, m.id, m.ts, m.hashes)
	}
	w.m.Cursors.Set(float64(w.cur.Len()))
}

// countLogErrors maintains the collector-compatible kive_log_errors_total.
// Counting after the insert rather than on read keeps retried batches from
// inflating the number.
func (w *Writer) countLogErrors(batch []Row) {
	for i := range batch {
		if batch[i].SeverityNumber >= severity.NumberError {
			w.m.ObserveLogError(batch[i].bucket, batch[i].job)
		}
	}
}

// Close stops accepting rows. Run finishes once the queue drains.
func (w *Writer) Close() {
	w.closeOnce.Do(func() { close(w.rows) })
}

// Wait blocks until Run has returned or ctx expires.
func (w *Writer) Wait(ctx context.Context) error {
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Healthy reports whether writes are working. It is false after an error that
// will not resolve on its own, which is what /healthz surfaces.
func (w *Writer) Healthy() bool { return !w.fatal.Load() }

// classify separates errors that retrying can fix from those that need an
// operator. Everything is retried either way; the distinction drives metrics
// and readiness.
func classify(err error) string {
	var ex *clickhouse.Exception
	if errors.As(err, &ex) {
		switch ex.Code {
		case 44, // ILLEGAL_COLUMN
			47,  // UNKNOWN_IDENTIFIER
			53,  // TYPE_MISMATCH
			60,  // UNKNOWN_TABLE
			81,  // UNKNOWN_DATABASE
			192, // UNKNOWN_USER
			497, // ACCESS_DENIED
			516: // AUTHENTICATION_FAILED
			return "fatal"
		}
	}
	return "retryable"
}
