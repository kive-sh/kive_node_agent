// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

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

// defaultMaxContainers bounds the per-container cache when the caller does not
// size it against --max-tails.
const defaultMaxContainers = 1024

// ErrClosed is what Write returns once the writer is closing.
//
// Shutdown stops every tail before closing the writer, so a producer only meets
// this if that ordering broke. Reporting it beats the alternatives: closing the
// queue would panic the producer, and leaving it open would park it on a send
// nothing will ever complete.
var ErrClosed = errors.New("chwriter: writer is closed")

// container is the per-container state a row needs.
//
// Everything here is constant for a container's lifetime, so it is built once
// and shared read-only by every row. Holding a pointer rather than four strings
// and a map also keeps Row small, which matters because the queue holds
// thousands of them.
type container struct {
	id         string
	name       string
	bucket     string
	job        string
	allocation string
	host       string
	sourceIP   string

	// walLabels holds only the kive labels replay needs. Built on first use,
	// because only a ClickHouse outage needs it, and only ever touched by the
	// Run goroutine.
	walLabels map[string]string
}

// Row is one kive.logs record.
type Row struct {
	Timestamp      time.Time
	Body           string
	SeverityText   string
	SeverityNumber uint8
	Stream         string

	// Bookkeeping that never reaches ClickHouse.
	src  *container
	hash uint64
}

// Config configures the writer.
type Config struct {
	// Table is the backtick-quoted target, e.g. `kive`.`logs`.
	Table        string
	QueueSize    int
	BatchSize    int
	BatchTimeout time.Duration
	Timeout      time.Duration
	Enrich       enrich.Options

	// MaxContainers bounds the per-container attribute cache. Zero uses
	// defaultMaxContainers.
	MaxContainers int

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
	Ping(ctx context.Context) error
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

	rows chan Row
	// closing is signalled instead of closing rows. Closing the queue itself
	// would make a producer that has not stopped yet panic on send, and the
	// shutdown ordering that prevents it is easy to break from a distance.
	closing   chan struct{}
	done      chan struct{}
	closeOnce sync.Once

	blocked     atomic.Int64
	fatal       atomic.Bool
	lastSuccess atomic.Int64 // unix nanoseconds

	mu    sync.RWMutex
	cache map[string]*container

	// Everything below belongs to the Run goroutine alone.
	batch  []Row
	carry  []Row
	values []any
	marks  map[string]mark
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
	if cfg.MaxContainers <= 0 {
		cfg.MaxContainers = defaultMaxContainers
	}
	w := &Writer{
		conn: conn,
		cfg:  cfg,
		cur:  cur,
		wal:  spool,
		m:    m,
		log:  log,
		statement: "INSERT INTO " + cfg.Table +
			" (Timestamp, SeverityText, SeverityNumber, Bucket, Job, Allocation, Host, Container, SourceIP, Stream, Body)",
		rows:    make(chan Row, cfg.QueueSize),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
		cache:   make(map[string]*container),
		batch:   make([]Row, 0, cfg.BatchSize),
		values:  make([]any, 11),
		marks:   make(map[string]mark),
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

	return Row{
		Timestamp:      line.Timestamp,
		Body:           line.Body,
		SeverityText:   text,
		SeverityNumber: number,
		Stream:         line.Stream,
		src:            w.containerFor(line.Container),
		hash:           line.Hash,
	}
}

// containerFor returns the cached state for a container, deriving it on first
// sight. Rebuilding the attribute map per line would allocate on the hottest
// path in the agent for a value that cannot change.
func (w *Writer) containerFor(c dockerlogs.Container) *container {
	key := c.ID
	if key == "" {
		key = c.Name
	}

	w.mu.RLock()
	info, ok := w.cache[key]
	w.mu.RUnlock()
	if ok {
		return info
	}

	fields := enrich.FieldsFor(c, w.cfg.Enrich)
	info = &container{
		id:         c.ID,
		name:       c.Name,
		bucket:     fields.Bucket,
		job:        fields.Job,
		allocation: fields.Allocation,
		host:       fields.Host,
		sourceIP:   fields.SourceIP,
		walLabels:  enrich.WALLabels(c),
	}

	w.mu.Lock()
	// A container ID is never reused, so entries only go stale when containers
	// disappear. Evict a few at random rather than dropping the whole cache,
	// which would make every live container re-derive its attributes at once.
	for len(w.cache) >= w.cfg.MaxContainers {
		evicted := 0
		for k := range w.cache {
			delete(w.cache, k)
			if evicted++; evicted >= 8 {
				break
			}
		}
	}
	if existing, ok := w.cache[key]; ok {
		info = existing
	} else {
		w.cache[key] = info
	}
	w.mu.Unlock()
	return info
}

func (w *Writer) enqueue(ctx context.Context, row Row) error {
	// Closing is checked before the send rather than raced against it. A row
	// accepted after Run has drained the queue is silently dropped, and one
	// offered to a full queue with no consumer left blocks for as long as the
	// process lives.
	select {
	case <-w.closing:
		return ErrClosed
	default:
	}

	select {
	case w.rows <- row:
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
		return nil
	case <-w.closing:
		return ErrClosed
	// Run can also stop without Close, when the write context is cancelled.
	// Nothing drains the queue after that either.
	case <-w.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run drains the queue into ClickHouse until the queue is closed and empty, or
// the context is cancelled.
func (w *Writer) Run(ctx context.Context) error {
	defer close(w.done)

	timer := time.NewTimer(w.cfg.BatchTimeout)
	stopTimer(timer)
	defer timer.Stop()

	for {
		if ctx.Err() != nil {
			w.spillAll()
			return ctx.Err()
		}

		// The spool is drained before the queue: its rows are older, and
		// leaving them behind would hold the cap against new overflow.
		if replayed, err := w.replayOne(ctx); replayed {
			if err != nil {
				w.drainQueueToWAL()
				if !backoff.Sleep(ctx, backoff.Jitter(w.cfg.RetryMin)) {
					w.spillAll()
					return ctx.Err()
				}
			}
			continue
		}

		batch, closed := w.collectBatch(ctx, timer)
		if len(batch) == 0 {
			if closed {
				return nil
			}
			w.pingClickHouse(ctx)
			continue
		}

		if err := w.deliver(ctx, batch); err == nil {
			continue
		}

		// Spooling to disk lets the tails keep reading. Only when that is
		// impossible does the queue become the backlog again.
		if w.appendRowsToWAL(batch) == nil {
			continue
		}
		if !w.sendInPlace(ctx, batch) {
			w.spillAll()
			return ctx.Err()
		}
	}
}

// replayOne delivers the oldest spooled block. It reports whether a block was
// found and, if so, whether delivering it failed.
func (w *Writer) replayOne(ctx context.Context) (bool, error) {
	if w.wal == nil || w.wal.Records() == 0 {
		return false, nil
	}

	block, ok, err := w.wal.PeekBlock()
	if errors.Is(err, wal.ErrCorrupt) {
		w.log.Warn("wal frame corrupt, skipping", "error", err)
		w.m.WalErrors.Inc()
		if dropErr := w.wal.DropFrame(); dropErr != nil {
			w.log.Error("wal drop failed", "error", dropErr)
			w.m.WalErrors.Inc()
		}
		w.updateWalMetrics()
		return true, nil
	}
	if err != nil {
		w.log.Error("wal peek failed", "error", err)
		w.m.WalErrors.Inc()
		return true, err
	}
	if !ok {
		return false, nil
	}

	batch := w.rowsFromBlock(block)
	if err := w.deliver(ctx, batch); err != nil {
		return true, err
	}
	if err := w.wal.AckBlock(); err != nil {
		// AckBlock consumes the block regardless, so this is a lost pointer
		// rather than a repeat.
		w.log.Error("wal ack failed", "error", err)
		w.m.WalErrors.Inc()
	}
	w.m.WalRecordsReplayed.Add(float64(len(batch)))
	w.updateWalMetrics()
	return true, nil
}

// collectBatch gathers up to BatchSize rows, returning early on the batch
// timeout. It reports true once the writer is closing and nothing is left.
//
// The backing array is reused across batches and zeroed first: a stale Row keeps
// its body and attribute map reachable, so an array sized for --batch-size would
// otherwise pin the previous batch's log text until the next one refilled it.
func (w *Writer) collectBatch(ctx context.Context, timer *time.Timer) ([]Row, bool) {
	clear(w.batch)
	batch := w.batch[:0]

	if len(w.carry) > 0 {
		batch = append(batch, w.carry...)
		clear(w.carry)
		w.carry = w.carry[:0]
	}

	for len(batch) == 0 {
		select {
		case row := <-w.rows:
			batch = append(batch, row)
		default:
			select {
			case row := <-w.rows:
				batch = append(batch, row)
			case <-w.closing:
				batch = w.fillFromQueue(batch)
				w.batch = batch
				w.m.QueueLength.Set(float64(len(w.rows)))
				return batch, len(batch) == 0
			case <-ctx.Done():
				w.batch = batch
				return batch, false
			}
		}
	}

	timer.Reset(w.cfg.BatchTimeout)
fill:
	for len(batch) < w.cfg.BatchSize {
		// Prefer whatever is already queued, so a pending close or an expired
		// timer cannot cut a batch short while rows are waiting.
		select {
		case row := <-w.rows:
			batch = append(batch, row)
			continue
		default:
		}
		select {
		case row := <-w.rows:
			batch = append(batch, row)
		case <-w.closing:
			break fill
		case <-timer.C:
			break fill
		case <-ctx.Done():
			break fill
		}
	}
	stopTimer(timer)

	w.batch = batch
	w.m.QueueLength.Set(float64(len(w.rows)))
	return batch, false
}

// fillFromQueue moves whatever is queued into dst without blocking.
func (w *Writer) fillFromQueue(dst []Row) []Row {
	for len(dst) < w.cfg.BatchSize {
		select {
		case row := <-w.rows:
			dst = append(dst, row)
		default:
			return dst
		}
	}
	return dst
}

func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

// deliver inserts a batch once, returning nil when ClickHouse acknowledged it.
func (w *Writer) deliver(ctx context.Context, batch []Row) error {
	if len(batch) == 0 {
		return nil
	}
	start := time.Now()
	if err := w.insert(ctx, batch); err != nil {
		w.onInsertFailure(err, batch)
		return err
	}
	w.onInsertSuccess(batch, time.Since(start))
	return nil
}

func (w *Writer) sendInPlace(ctx context.Context, batch []Row) bool {
	if len(batch) == 0 {
		return true
	}

	delay := w.cfg.RetryMin
	for attempt := 1; ; attempt++ {
		err := w.deliver(ctx, batch)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}

		w.log.Warn("clickhouse insert failed, retrying in place",
			"rows", len(batch), "kind", classify(err), "attempt", attempt, "error", err)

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
	w.lastSuccess.Store(time.Now().UnixNano())
	w.fatal.Store(false)
	w.commit(batch)
	w.countLogErrors(batch)
}

func (w *Writer) onInsertFailure(err error, batch []Row) {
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
	for i := range block.Lines {
		rows = append(rows, w.rowFromLine(block.Lines[i]))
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
	labels := row.src.walLabels
	if labels == nil {
		labels = map[string]string{}
	}
	return dockerlogs.Line{
		Container: dockerlogs.Container{
			ID:     row.src.id,
			Name:   row.src.name,
			Labels: labels,
		},
		Timestamp: row.Timestamp,
		Stream:    row.Stream,
		Body:      row.Body,
		Hash:      row.hash,
	}
}

// appendRowsToWAL spools a batch. A nil WAL or a full one returns an error so
// the caller falls back to retrying in place.
func (w *Writer) appendRowsToWAL(batch []Row) error {
	if w.wal == nil {
		return wal.ErrFull
	}
	if err := w.wal.Append(w.rowsToBlock(batch)); err != nil {
		w.noteWALAppendError(err)
		return err
	}
	w.m.WalRecordsWritten.Add(float64(len(batch)))
	w.updateWalMetrics()
	return nil
}

func (w *Writer) noteWALAppendError(err error) {
	if !errors.Is(err, wal.ErrFull) {
		w.log.Error("wal append failed", "error", err)
		w.m.WalErrors.Inc()
	}
	w.updateWalMetrics()
}

// drainQueueToWAL moves queued rows into the spool while ClickHouse is
// unreachable, so tails keep draining Docker's log files instead of blocking.
//
// Rows that do not fit are held in carry for the next batch. Pushing them back
// onto the queue would deadlock: a producer blocked on a full queue can take the
// freed slot first, and then the only consumer is itself blocked on a send with
// nothing left to drain it.
func (w *Writer) drainQueueToWAL() {
	if w.wal == nil {
		return
	}
	if len(w.carry) > 0 {
		if err := w.appendRowsToWAL(w.carry); err != nil {
			return
		}
		clear(w.carry)
		w.carry = w.carry[:0]
	}
	for {
		chunk := w.fillFromQueue(make([]Row, 0, w.cfg.BatchSize))
		if len(chunk) == 0 {
			w.m.QueueLength.Set(float64(len(w.rows)))
			return
		}
		if err := w.appendRowsToWAL(chunk); err != nil {
			w.carry = append(w.carry, chunk...)
			w.m.QueueLength.Set(float64(len(w.rows)))
			return
		}
	}
}

// spillAll empties the queue into the spool on the way out, so a cancelled
// shutdown replays from disk rather than re-reading Docker from the last cursor.
func (w *Writer) spillAll() {
	if w.wal == nil {
		return
	}
	if len(w.carry) > 0 {
		if err := w.appendRowsToWAL(w.carry); err != nil {
			w.log.Error("wal spill failed during shutdown", "rows", len(w.carry), "error", err)
		}
		clear(w.carry)
		w.carry = w.carry[:0]
	}
	for {
		chunk := w.fillFromQueue(make([]Row, 0, w.cfg.BatchSize))
		if len(chunk) == 0 {
			return
		}
		if err := w.appendRowsToWAL(chunk); err != nil {
			w.log.Error("wal spill failed during shutdown", "rows", len(chunk), "error", err)
			return
		}
	}
}

func (w *Writer) updateWalMetrics() {
	if w.wal == nil {
		return
	}
	w.m.WalBytes.Set(float64(w.wal.Bytes()))
	w.m.WalRecords.Set(float64(w.wal.Records()))
	// Derived from the spool rather than from the last insert: a successful
	// write while the spool is still at capacity does not make it not full, and
	// the wal_full alert is what tells an operator loss is possible.
	if w.wal.Full() {
		w.m.WalFull.Set(1)
	} else {
		w.m.WalFull.Set(0)
	}
}

// pingClickHouse probes reachability while the queue is idle. It keeps
// clickhouse_up honest on quiet workers without failing readiness on a
// retryable outage.
func (w *Writer) pingClickHouse(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	defer cancel()

	if err := w.conn.Ping(ctx); err != nil {
		w.m.ClickHouseUp.Set(0)
		w.m.WriteStalled.Set(time.Since(time.Unix(0, w.lastSuccess.Load())).Seconds())
		return
	}
	w.m.ClickHouseUp.Set(1)
}

func (w *Writer) insert(ctx context.Context, batch []Row) error {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	defer cancel()

	b, err := w.conn.PrepareBatch(ctx, w.statement)
	if err != nil {
		return err
	}
	defer func() { _ = b.Close() }()

	// One reused argument slice for the whole batch, because the driver's
	// variadic Append would otherwise allocate a fresh one per row. Safe
	// because Append copies each value into its column and keeps no reference
	// to the slice.
	v := w.values
	for i := range batch {
		row := &batch[i]
		v[0] = row.Timestamp
		v[1] = row.SeverityText
		v[2] = row.SeverityNumber
		v[3] = row.src.bucket
		v[4] = row.src.job
		v[5] = row.src.allocation
		v[6] = row.src.host
		v[7] = row.src.name
		v[8] = row.src.sourceIP
		v[9] = row.Stream
		v[10] = row.Body
		if err := b.Append(v...); err != nil {
			return err
		}
	}
	return b.Send()
}

// mark is the newest position seen for one container within a batch.
type mark struct {
	id     string
	ts     time.Time
	hashes []uint64
}

// commit advances each container's cursor to the newest timestamp in the batch,
// recording the fingerprints of every line sharing that timestamp so the
// inclusive `since` overlap can be recognized on resume.
func (w *Writer) commit(batch []Row) {
	clear(w.marks)

	for i := range batch {
		row := &batch[i]
		if row.src.name == "" || row.Timestamp.IsZero() {
			continue
		}
		m, ok := w.marks[row.src.name]
		if !ok {
			w.marks[row.src.name] = mark{id: row.src.id, ts: row.Timestamp, hashes: []uint64{row.hash}}
			continue
		}
		switch {
		case row.Timestamp.After(m.ts):
			m.id = row.src.id
			m.ts = row.Timestamp
			m.hashes = append(m.hashes[:0], row.hash)
		case row.Timestamp.Equal(m.ts):
			// The store keeps only the newest MaxRecentHashes anyway, so a
			// batch where every line shares one timestamp must not grow a
			// slice the size of the batch to have it thrown away.
			if len(m.hashes) >= cursor.MaxRecentHashes {
				copy(m.hashes, m.hashes[1:])
				m.hashes = m.hashes[:len(m.hashes)-1]
			}
			m.hashes = append(m.hashes, row.hash)
		default:
			continue
		}
		w.marks[row.src.name] = m
	}

	for key, m := range w.marks {
		w.cur.Commit(key, m.id, m.ts, m.hashes)
	}
	w.m.Cursors.Set(float64(w.cur.Len()))
}

// countLogErrors maintains kive_log_errors_total. Counting after the insert
// rather than on read keeps retried batches from inflating the number.
func (w *Writer) countLogErrors(batch []Row) {
	for i := range batch {
		if batch[i].SeverityNumber >= severity.NumberError {
			w.m.ObserveLogError(batch[i].src.bucket, batch[i].src.job)
		}
	}
}

// Close stops accepting rows. Run finishes once the queue drains.
func (w *Writer) Close() {
	w.closeOnce.Do(func() { close(w.closing) })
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
