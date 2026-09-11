// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package wal is a bounded, LZ4-compressed on-disk spool for log lines.
//
// It absorbs lines while ClickHouse is unreachable so Docker tails can keep
// draining log files instead of blocking on a full memory queue. Cursors still
// advance only after ClickHouse acknowledges an insert; a WAL append is not an
// ack.
//
// Two properties keep the spool inside the agent's memory budget no matter how
// large it grows on disk:
//
//   - Live byte and record counts are maintained incrementally. Only Open scans
//     the spool, and that scan verifies frames by CRC without decompressing, so
//     its cost is one sequential read through a fixed buffer.
//
//   - Every frame is bounded. A block is split so its uncompressed payload
//     stays under maxBlockPayload, and a header claiming more than that is
//     rejected rather than believed, so a torn or hostile header cannot make
//     the agent allocate its way into the OOM killer.
package wal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pierrec/lz4/v4"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
)

const (
	defaultSegmentSize = 8 << 20 // 8 MiB
	ackFileName        = "ack.json"
	ackTempName        = ".ack.tmp"

	// blockMagic prefixes every frame. Recovery reads a header before it can
	// check a CRC, so the magic is what separates "a frame starts here" from
	// "this is the middle of a torn write".
	blockMagic = 0x57414c31 // "WAL1"

	// blockHeaderSize covers the magic, both payload lengths, the CRC, the
	// record count and a flags word:
	//
	//	0:4   magic
	//	4:8   uncompressed length
	//	8:12  stored length
	//	12:16 crc32 of the stored payload
	//	16:20 records in the block
	//	20:24 flags
	//
	// The record count lives in the header so Open can total the live records
	// without decompressing a single block, and the flags word records whether
	// the payload was compressible, which a length comparison cannot tell
	// reliably.
	blockHeaderSize = 24

	// flagCompressed marks a payload that went through LZ4. An incompressible
	// payload is stored verbatim.
	flagCompressed = 1 << 0

	// maxBlockPayload bounds the uncompressed size of one frame. Replay
	// allocates a buffer this large at most, which is what keeps a batch of
	// pathologically long lines from spilling as one enormous block that then
	// cannot be read back inside the heap limit.
	maxBlockPayload = 4 << 20 // 4 MiB

	// maxRecordsPerBlock is a sanity bound on the header's record count. It is
	// far above any batch size the writer uses.
	maxRecordsPerBlock = 1 << 20

	// scanBufferSize is the fixed window Open verifies frames through.
	scanBufferSize = 64 << 10
)

// ErrFull is returned when appending would exceed the configured byte cap.
var ErrFull = errors.New("wal: capacity exceeded")

// ErrCorrupt is returned when a frame has a valid header and CRC but its payload
// cannot be decoded. The caller must DropFrame before peeking again.
var ErrCorrupt = errors.New("wal: corrupt frame")

// Block is one self-contained batch of log lines with a per-block container
// dictionary.
type Block struct {
	Lines []dockerlogs.Line
}

// Options configures a Log.
type Options struct {
	Dir         string
	MaxBytes    int64
	SegmentSize int64
}

// Log is a segmented append-only WAL. Every method is safe for concurrent use,
// but the design assumes a single reader-writer: the chwriter run loop.
type Log struct {
	dir         string
	maxBytes    int64
	segmentSize int64

	mu sync.Mutex

	ackSegment uint32
	ackOffset  int64

	writeSegment uint32
	writeFile    *os.File
	writeOffset  int64

	// readFile is held open across peeks so replaying a spool does not pay an
	// open and a stat per block.
	readFile    *os.File
	readSegment uint32

	liveBytes   int64
	recordCount int
	full        bool

	// discarded is what recovery could not replay. Reported so the loss is
	// visible: a torn tail from a crash and a frame written in a format this
	// build does not recognize look identical here, and both mean unacknowledged
	// log lines are gone.
	discarded int64

	// pendingFrame and pendingRecords describe the block last returned by
	// PeekBlock, so AckBlock can adjust the live counts by subtraction instead
	// of rescanning the spool.
	pendingFrame   int
	pendingRecords int

	enc encoder
	// scratch backs frame reads and decompression. Both are bounded by
	// maxBlockPayload, so they cannot grow without limit.
	frameBuf []byte
	rawBuf   []byte
}

type ackState struct {
	Segment uint32 `json:"segment"`
	Offset  int64  `json:"offset"`
}

type payload struct {
	Containers []containerEntry `json:"c"`
	Records    []recordEntry    `json:"r"`
}

type containerEntry struct {
	ID     string            `json:"id"`
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
}

type recordEntry struct {
	TS     int64  `json:"ts"`
	Stream string `json:"stream,omitempty"`
	CI     int    `json:"ci"`
	Body   string `json:"body"`
	Hash   uint64 `json:"hash"`
}

// Open loads or creates a WAL directory.
func Open(opts Options) (*Log, error) {
	if opts.Dir == "" {
		return nil, errors.New("wal: dir is required")
	}
	if opts.MaxBytes <= 0 {
		return nil, errors.New("wal: max bytes must be positive")
	}
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = defaultSegmentSize
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: mkdir %s: %w", opts.Dir, err)
	}

	l := &Log{
		dir:         opts.Dir,
		maxBytes:    opts.MaxBytes,
		segmentSize: opts.SegmentSize,
		ackSegment:  1,
	}

	ack, err := loadAck(opts.Dir)
	if err != nil {
		return nil, err
	}
	l.ackSegment = ack.Segment
	l.ackOffset = ack.Offset

	l.mu.Lock()
	defer l.mu.Unlock()

	if err := l.recoverLocked(); err != nil {
		return nil, err
	}
	return l, nil
}

// recoverLocked reconciles the on-disk segments with the persisted ack pointer.
//
// It walks every live frame once, validating headers and CRCs without
// decompressing, and truncates at the first frame that does not check out. A
// hole makes everything after it unreachable — reads only ever move forward —
// so later segments are removed rather than left to occupy the cap forever.
func (l *Log) recoverLocked() error {
	segs, err := listSegments(l.dir)
	if err != nil {
		return err
	}

	// Segments below the ack pointer are fully consumed.
	live := segs[:0]
	for _, seg := range segs {
		if seg < l.ackSegment {
			if err := os.Remove(segmentPath(l.dir, seg)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			continue
		}
		live = append(live, seg)
	}

	if len(live) == 0 {
		l.liveBytes = 0
		l.recordCount = 0
		// Nothing on disk, so a non-zero offset into a segment that no longer
		// exists would only inflate the usage accounting.
		l.ackOffset = 0
		return l.openSegmentLocked(l.ackSegment)
	}

	// An ack that was persisted after a segment was deleted, then lost, can
	// point below the oldest surviving segment. Resume from what exists.
	if live[0] > l.ackSegment {
		l.ackSegment = live[0]
		l.ackOffset = 0
	}

	buf := make([]byte, scanBufferSize)
	var totalBytes int64
	var totalRecords int
	head := live[len(live)-1]
	headOffset := int64(0)

	for i, seg := range live {
		start := int64(0)
		if seg == l.ackSegment {
			start = l.ackOffset
		}
		valid, bytes, records, err := scanSegment(segmentPath(l.dir, seg), start, buf)
		if err != nil {
			return err
		}
		totalBytes += bytes
		totalRecords += records

		size, err := segmentSize(segmentPath(l.dir, seg))
		if err != nil {
			return err
		}
		if valid < size {
			l.discarded += size - valid
			if err := os.Truncate(segmentPath(l.dir, seg), valid); err != nil {
				return err
			}
			// Everything past the torn frame is unreachable.
			for _, later := range live[i+1:] {
				if laterSize, err := segmentSize(segmentPath(l.dir, later)); err == nil {
					l.discarded += laterSize
				}
				if err := os.Remove(segmentPath(l.dir, later)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return err
				}
			}
			head, headOffset = seg, valid
			break
		}
		head, headOffset = seg, size
	}

	l.liveBytes = totalBytes
	l.recordCount = totalRecords
	l.full = l.usageLocked() >= l.maxBytes

	if err := l.openSegmentLocked(head); err != nil {
		return err
	}
	l.writeOffset = headOffset

	// A crash between deleting a drained segment and persisting the pointer
	// leaves a fully acked segment behind. Reclaim it now rather than letting
	// it hold part of the cap until the next ack.
	return l.maybeDeleteAckedSegmentLocked()
}

// Append writes a block, splitting it so no single frame exceeds
// maxBlockPayload. ErrFull is returned at cap; ENOSPC is treated as full.
//
// Either every frame of the block is written or none is, unless the underlying
// file rejects a write part way through. A partial block only ever means
// duplicate delivery, which the at-least-once contract permits.
func (l *Log) Append(b Block) error {
	if len(b.Lines) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	frames, err := l.enc.encodeChunks(b.Lines)
	if err != nil {
		return err
	}

	var total int64
	for _, f := range frames {
		total += int64(len(f.bytes))
	}
	if l.usageLocked()+total > l.maxBytes {
		l.full = true
		return ErrFull
	}

	// Both counts advance per frame. Totalling the records once at the end left
	// the frames that had already landed out of the count when a later write
	// failed, and PeekBlock stops as soon as the record count reaches zero, so
	// those frames stayed on disk holding the cap with nothing willing to replay
	// them until the next restart rescanned the spool.
	for _, f := range frames {
		if err := l.appendFrameLocked(f.bytes); err != nil {
			if isNoSpace(err) {
				l.full = true
				return ErrFull
			}
			return err
		}
		l.liveBytes += int64(len(f.bytes))
		l.recordCount += f.records
	}
	return nil
}

// PeekBlock returns the next unacked block without consuming it.
func (l *Log) PeekBlock() (Block, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.recordCount == 0 {
		return Block{}, false, nil
	}

	// The pointer can sit at the end of a segment that is still on disk, because
	// deleting a drained segment is allowed to fail and a full or read-only
	// volume is exactly the situation the spool exists for. Reading there gives
	// EOF, so step to the next segment instead of concluding the spool is empty
	// and dropping everything behind it.
	for {
		frame, err := l.readFrameAtLocked(l.ackSegment, l.ackOffset)
		if err == nil {
			block, records, err := l.decodeBlockLocked(frame)
			if err != nil {
				// Open-time recovery already rejects torn frames and CRC
				// mismatches. A valid frame whose payload fails to decode would
				// otherwise be peeked forever and block the whole spool.
				l.pendingFrame = len(frame)
				l.pendingRecords = records
				if l.pendingRecords == 0 {
					if h, ok := parseHeader(frame); ok {
						l.pendingRecords = int(h.records)
					}
				}
				return Block{}, false, ErrCorrupt
			}
			l.pendingFrame = len(frame)
			l.pendingRecords = records
			return block, true, nil
		}
		if !errors.Is(err, io.EOF) {
			return Block{}, false, err
		}
		skipped, err := l.skipExhaustedSegmentLocked()
		if err != nil {
			// Whether anything remains is now unknown, and guessing "nothing"
			// would abandon it. The caller retries.
			return Block{}, false, err
		}
		if !skipped {
			// Nothing else on disk, so the counts are what is wrong. Trust the
			// spool: a stuck non-zero record count makes the run loop peek
			// forever.
			l.liveBytes = 0
			l.recordCount = 0
			l.full = false
			return Block{}, false, nil
		}
	}
}

// skipExhaustedSegmentLocked moves the ack pointer to the oldest segment after
// the current one, reporting whether there was one. Each call strictly advances
// ackSegment, so a caller can loop on it.
func (l *Log) skipExhaustedSegmentLocked() (bool, error) {
	segs, err := listSegments(l.dir)
	if err != nil {
		return false, err
	}
	for _, seg := range segs {
		if seg <= l.ackSegment {
			continue
		}
		stale := segmentPath(l.dir, l.ackSegment)
		if l.readSegment == l.ackSegment {
			l.closeReadLocked()
		}
		l.ackSegment = seg
		l.ackOffset = 0
		// Retry the delete that presumably failed. Best effort: the pointer has
		// already moved past it, and the accounting no longer counts its bytes.
		_ = os.Remove(stale)
		return true, nil
	}
	return false, nil
}

// DropFrame skips the frame last returned by PeekBlock with ErrCorrupt.
//
// The unacknowledged log lines in that frame are lost. The pointer always
// advances, for the same reason AckBlock does.
func (l *Log) DropFrame() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.pendingFrame == 0 {
		return errors.New("wal: no frame to drop")
	}

	l.discarded += int64(l.pendingFrame)
	return l.consumePendingLocked()
}

// AckBlock consumes the block last returned by PeekBlock.
//
// The pointer always advances, even when persisting it or deleting a drained
// segment fails. A caller that treated such a failure as "not consumed" would
// re-deliver the same block forever; losing the pointer only costs a replay,
// which at-least-once delivery already allows for.
func (l *Log) AckBlock() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.pendingFrame == 0 {
		return errors.New("wal: no block to ack")
	}

	return l.consumePendingLocked()
}

func (l *Log) consumePendingLocked() error {
	l.ackOffset += int64(l.pendingFrame)
	l.liveBytes -= int64(l.pendingFrame)
	l.recordCount -= l.pendingRecords
	if l.liveBytes < 0 {
		l.liveBytes = 0
	}
	if l.recordCount < 0 {
		l.recordCount = 0
	}
	l.pendingFrame = 0
	l.pendingRecords = 0

	err := l.maybeDeleteAckedSegmentLocked()
	if l.usageLocked() < l.maxBytes {
		l.full = false
	}
	return err
}

// Sync persists the ack pointer. Call on the same schedule as cursor flush.
//
// It is deliberately not called per ack: an fsync per replayed block would cost
// more than the inserts, and a lost pointer only replays blocks ClickHouse
// already has.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.persistAckLocked()
}

// Bytes reports live on-disk bytes between the ack pointer and the write head.
func (l *Log) Bytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.liveBytes
}

// Records reports unacked line count.
func (l *Log) Records() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.recordCount
}

// Discarded reports the bytes recovery could not replay.
//
// Non-zero means log lines that were never acknowledged are gone: a tail torn by
// a crash, or frames in a format this build does not recognize. It is worth
// surfacing rather than recovering quietly, because it is the one place the
// spool's at-least-once promise is broken.
func (l *Log) Discarded() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.discarded
}

// Full reports whether the spool is at capacity. It is the state behind the
// wal_full gauge, which must reflect the spool rather than the outcome of the
// most recent insert.
func (l *Log) Full() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.full
}

// Close releases open segment files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	err := l.persistAckLocked()
	l.closeReadLocked()
	if l.writeFile != nil {
		if cerr := l.writeFile.Close(); cerr != nil && err == nil {
			err = cerr
		}
		l.writeFile = nil
	}
	return err
}

// usageLocked is the on-disk footprint the cap applies to. It includes the
// acked-but-not-yet-deleted prefix of the oldest live segment, because that
// prefix occupies the volume just as much as an unacked frame does.
func (l *Log) usageLocked() int64 {
	return l.liveBytes + l.ackOffset
}

// encoder holds the scratch buffers block encoding reuses. During a ClickHouse
// outage this is the hottest allocation site in the agent, and it runs at
// exactly the moment there is least heap to spare.
type encoder struct {
	json  bytes.Buffer
	enc   *json.Encoder
	comp  []byte
	index map[string]int
	dict  []containerEntry
	recs  []recordEntry
}

// errTooLarge reports a payload that came out over maxBlockPayload. It is a
// signal to split further, not a failure.
var errTooLarge = errors.New("wal: block payload exceeds the frame bound")

// encodedFrame is one frame ready to append, carrying the record count its
// header records. Append needs the per-frame count, because a multi-frame block
// can fail part way through.
type encodedFrame struct {
	bytes   []byte
	records int
}

// encodeChunks splits lines into frames whose payload stays under
// maxBlockPayload and returns them in order.
//
// The split point is picked from body lengths, then checked against what the
// encoder actually produced, because the estimate can undershoot badly: JSON
// escaping turns one control byte into the six of \u00XX, so a chunk measured at
// the bound can encode to six times it. A frame over the bound is one the reader
// has to reject, and since reads only move forward, that would strand every
// block written after it.
func (e *encoder) encodeChunks(lines []dockerlogs.Line) ([]encodedFrame, error) {
	frames := make([]encodedFrame, 0, 1)

	for start := 0; start < len(lines); {
		end := splitPoint(lines, start)
		for {
			frame, records, err := e.encode(lines[start:end])
			switch {
			case err == nil:
				frames = append(frames, encodedFrame{bytes: frame, records: records})
				start = end
			case !errors.Is(err, errTooLarge):
				return nil, err
			case end-start > 1:
				// Halving rather than recomputing an estimate that has already
				// been shown wrong for this data.
				end = start + (end-start)/2
				continue
			default:
				frame, records, err = e.encodeClipped(lines[start])
				if err != nil {
					return nil, err
				}
				frames = append(frames, encodedFrame{bytes: frame, records: records})
				start++
			}
			break
		}
	}
	return frames, nil
}

// splitPoint is the first guess at how many lines fit in one frame.
func splitPoint(lines []dockerlogs.Line, start int) int {
	size := 0
	end := start
	for end < len(lines) {
		// recordEntry overhead in JSON: keys, quoting, the timestamp and the
		// hash. It only decides where to try splitting; encodeChunks verifies.
		cost := len(lines[end].Body) + 96
		if end > start && size+cost > maxBlockPayload {
			break
		}
		size += cost
		end++
	}
	return end
}

// encodeClipped stores one line that does not fit in a frame even alone, which
// --max-line-bytes permits and escaping can cause on its own.
//
// The body is halved until it fits. Losing the tail of one pathological line is
// the cheapest outcome available here: the alternatives are refusing the append,
// which hands the batch back to a memory queue that is already overflowing, and
// writing a frame the reader rejects, which costs every block behind it.
func (e *encoder) encodeClipped(line dockerlogs.Line) ([]byte, int, error) {
	full := len(line.Body)
	for len(line.Body) > 0 {
		line.Body = line.Body[:len(line.Body)/2]
		frame, records, err := e.encode([]dockerlogs.Line{line})
		if err == nil {
			return frame, records, nil
		}
		if !errors.Is(err, errTooLarge) {
			return nil, 0, err
		}
	}
	return nil, 0, fmt.Errorf("wal: cannot store a %d byte line in a %d byte frame", full, maxBlockPayload)
}

func (e *encoder) encode(lines []dockerlogs.Line) ([]byte, int, error) {
	if e.index == nil {
		e.index = make(map[string]int)
	}
	for k := range e.index {
		delete(e.index, k)
	}
	e.dict = e.dict[:0]
	e.recs = e.recs[:0]

	for i := range lines {
		line := &lines[i]
		ci, ok := e.index[line.Container.ID]
		if !ok {
			ci = len(e.dict)
			e.index[line.Container.ID] = ci
			// The dictionary references the tail's label map directly. It is
			// treated as immutable for a container's lifetime and is only read
			// here, before Marshal returns.
			e.dict = append(e.dict, containerEntry{
				ID:     line.Container.ID,
				Name:   line.Container.Name,
				Labels: line.Container.Labels,
			})
		}
		e.recs = append(e.recs, recordEntry{
			TS:     line.Timestamp.UnixNano(),
			Stream: line.Stream,
			CI:     ci,
			Body:   line.Body,
			Hash:   line.Hash,
		})
	}

	e.json.Reset()
	if e.enc == nil {
		e.enc = json.NewEncoder(&e.json)
	}
	if err := e.enc.Encode(payload{Containers: e.dict, Records: e.recs}); err != nil {
		return nil, 0, err
	}
	// Encode appends a newline that need not be stored.
	e.json.Truncate(e.json.Len() - 1)
	raw := e.json.Bytes()

	// Checked before compressing: the reader bounds the uncompressed length too,
	// since that is what it has to allocate to decompress into.
	if len(raw) > maxBlockPayload {
		return nil, 0, errTooLarge
	}

	if bound := lz4.CompressBlockBound(len(raw)); cap(e.comp) < bound {
		e.comp = make([]byte, bound)
	}
	stored := e.comp[:cap(e.comp)]
	flags := uint32(flagCompressed)
	n, err := lz4.CompressBlock(raw, stored, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("wal: compress: %w", err)
	}
	if n == 0 || n >= len(raw) {
		// LZ4 reports 0 when it cannot beat the input, and a bound-sized
		// destination lets it return a result slightly larger than the input
		// rather than giving up. Store it verbatim either way, and say so in the
		// flags rather than inferring it from equal lengths, which a genuinely
		// compressed payload could also produce.
		n = copy(stored, raw)
		flags = 0
	}
	stored = stored[:n]

	frame := make([]byte, blockHeaderSize+n)
	binary.BigEndian.PutUint32(frame[0:4], blockMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(raw)))
	binary.BigEndian.PutUint32(frame[8:12], uint32(n))
	binary.BigEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(stored))
	binary.BigEndian.PutUint32(frame[16:20], uint32(len(e.recs)))
	binary.BigEndian.PutUint32(frame[20:24], flags)
	copy(frame[blockHeaderSize:], stored)
	return frame, len(e.recs), nil
}

// header is a decoded and validated frame header.
type header struct {
	uncompressedLen uint32
	storedLen       uint32
	crc             uint32
	records         uint32
	flags           uint32
}

func (h header) frameLen() int    { return blockHeaderSize + int(h.storedLen) }
func (h header) compressed() bool { return h.flags&flagCompressed != 0 }

// parseHeader validates a frame header. Every bound here exists to stop a torn
// or hostile header from turning into an allocation the heap limit cannot
// absorb: an unchecked 32-bit length is a four-gigabyte make away from the OOM
// killer.
func parseHeader(b []byte) (header, bool) {
	if len(b) < blockHeaderSize {
		return header{}, false
	}
	if binary.BigEndian.Uint32(b[0:4]) != blockMagic {
		return header{}, false
	}
	h := header{
		uncompressedLen: binary.BigEndian.Uint32(b[4:8]),
		storedLen:       binary.BigEndian.Uint32(b[8:12]),
		crc:             binary.BigEndian.Uint32(b[12:16]),
		records:         binary.BigEndian.Uint32(b[16:20]),
		flags:           binary.BigEndian.Uint32(b[20:24]),
	}
	switch {
	case h.storedLen == 0 || h.uncompressedLen == 0:
		return header{}, false
	case h.uncompressedLen > maxBlockPayload || h.storedLen > maxBlockPayload:
		return header{}, false
	case h.records == 0 || h.records > maxRecordsPerBlock:
		return header{}, false
	case h.flags&^uint32(flagCompressed) != 0:
		return header{}, false
	case !h.compressed() && h.storedLen != h.uncompressedLen:
		return header{}, false
	}
	return h, true
}

func (l *Log) decodeBlockLocked(frame []byte) (Block, int, error) {
	h, ok := parseHeader(frame)
	if !ok {
		return Block{}, 0, errors.New("wal: invalid frame header")
	}
	if h.frameLen() != len(frame) {
		return Block{}, 0, errors.New("wal: frame length mismatch")
	}
	stored := frame[blockHeaderSize:]
	if crc32.ChecksumIEEE(stored) != h.crc {
		return Block{}, 0, errors.New("wal: crc mismatch")
	}

	raw := stored
	if h.compressed() {
		if cap(l.rawBuf) < int(h.uncompressedLen) {
			l.rawBuf = make([]byte, int(h.uncompressedLen))
		}
		raw = l.rawBuf[:int(h.uncompressedLen)]
		n, err := lz4.UncompressBlock(stored, raw)
		if err != nil {
			return Block{}, 0, fmt.Errorf("wal: decompress: %w", err)
		}
		if n != int(h.uncompressedLen) {
			return Block{}, 0, errors.New("wal: decompressed length mismatch")
		}
	}

	block, err := decodePayload(raw)
	if err != nil {
		return Block{}, 0, err
	}
	return block, len(block.Lines), nil
}

func decodePayload(raw []byte) (Block, error) {
	var p payload
	if err := json.Unmarshal(raw, &p); err != nil {
		return Block{}, fmt.Errorf("wal: decode payload: %w", err)
	}

	lines := make([]dockerlogs.Line, 0, len(p.Records))
	for i := range p.Records {
		r := &p.Records[i]
		if r.CI < 0 || r.CI >= len(p.Containers) {
			return Block{}, fmt.Errorf("wal: container index out of range")
		}
		c := &p.Containers[r.CI]
		lines = append(lines, dockerlogs.Line{
			Container: dockerlogs.Container{
				ID:   c.ID,
				Name: c.Name,
				// The dictionary entry outlives the decode, and every line of
				// a container shares it, so there is no reason to copy the map
				// per line.
				Labels: c.Labels,
			},
			Timestamp: time.Unix(0, r.TS).UTC(),
			Stream:    r.Stream,
			Body:      r.Body,
			Hash:      r.Hash,
		})
	}
	return Block{Lines: lines}, nil
}

func (l *Log) appendFrameLocked(frame []byte) error {
	for {
		if l.writeFile == nil {
			if err := l.openSegmentLocked(l.writeSegment); err != nil {
				return err
			}
		}
		if l.writeOffset+int64(len(frame)) > l.segmentSize && l.writeOffset > 0 {
			if err := l.rotateSegmentLocked(); err != nil {
				return err
			}
			continue
		}
		n, err := l.writeFile.WriteAt(frame, l.writeOffset)
		if err != nil {
			return err
		}
		l.writeOffset += int64(n)
		return nil
	}
}

func (l *Log) rotateSegmentLocked() error {
	if l.writeFile != nil {
		if err := l.writeFile.Sync(); err != nil {
			return err
		}
		if err := l.writeFile.Close(); err != nil {
			return err
		}
		l.writeFile = nil
	}
	return l.openSegmentLocked(l.writeSegment + 1)
}

func (l *Log) openSegmentLocked(seg uint32) error {
	path := segmentPath(l.dir, seg)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return fmt.Errorf("wal: open segment %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if l.writeFile != nil {
		_ = l.writeFile.Close()
	}
	l.writeFile = f
	l.writeSegment = seg
	l.writeOffset = info.Size()
	return nil
}

// readFrameAtLocked returns the frame at an offset, reusing both the segment
// handle and the frame buffer across calls. Replaying a full spool would
// otherwise open, stat and close a file per block.
func (l *Log) readFrameAtLocked(seg uint32, off int64) ([]byte, error) {
	f, err := l.readerLocked(seg)
	if err != nil {
		return nil, err
	}

	var hdr [blockHeaderSize]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, io.EOF
		}
		return nil, err
	}
	h, ok := parseHeader(hdr[:])
	if !ok {
		return nil, io.EOF
	}

	if cap(l.frameBuf) < h.frameLen() {
		l.frameBuf = make([]byte, h.frameLen())
	}
	frame := l.frameBuf[:h.frameLen()]
	copy(frame, hdr[:])
	if _, err := f.ReadAt(frame[blockHeaderSize:], off+blockHeaderSize); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, io.EOF
		}
		return nil, err
	}
	return frame, nil
}

func (l *Log) readerLocked(seg uint32) (*os.File, error) {
	if l.readFile != nil && l.readSegment == seg {
		return l.readFile, nil
	}
	l.closeReadLocked()
	f, err := os.Open(segmentPath(l.dir, seg))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, io.EOF
		}
		return nil, err
	}
	l.readFile = f
	l.readSegment = seg
	return f, nil
}

func (l *Log) closeReadLocked() {
	if l.readFile != nil {
		_ = l.readFile.Close()
		l.readFile = nil
	}
}

func (l *Log) maybeDeleteAckedSegmentLocked() error {
	for {
		path := segmentPath(l.dir, l.ackSegment)
		size, err := segmentSize(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if l.ackOffset < size {
			return nil
		}
		if l.readSegment == l.ackSegment {
			l.closeReadLocked()
		}
		if l.writeSegment == l.ackSegment {
			if l.writeFile != nil {
				_ = l.writeFile.Close()
				l.writeFile = nil
			}
			l.writeSegment = l.ackSegment + 1
			l.writeOffset = 0
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		l.ackSegment++
		l.ackOffset = 0
		if err := l.persistAckLocked(); err != nil {
			return err
		}
	}
}

// scanSegment walks frames from start, validating each by CRC without
// decompressing it. It returns the offset just past the last valid frame plus
// the bytes and records it covered.
//
// Memory is the fixed buf regardless of segment size, which is the point:
// recovering a half-gigabyte spool must not need half a gigabyte of heap.
func scanSegment(path string, start int64, buf []byte) (int64, int64, int, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return start, 0, 0, nil
		}
		return 0, 0, 0, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return 0, 0, 0, err
	}
	size := info.Size()
	if start > size {
		start = size
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return 0, 0, 0, err
	}

	br := bufio.NewReaderSize(f, scanBufferSize)
	var hdr [blockHeaderSize]byte
	off := start
	valid := start
	var liveBytes int64
	var records int

	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			break
		}
		h, ok := parseHeader(hdr[:])
		if !ok {
			break
		}
		if off+int64(h.frameLen()) > size {
			break
		}

		sum := uint32(0)
		remaining := int(h.storedLen)
		for remaining > 0 {
			n := len(buf)
			if remaining < n {
				n = remaining
			}
			read, err := io.ReadFull(br, buf[:n])
			sum = crc32.Update(sum, crc32.IEEETable, buf[:read])
			remaining -= read
			if err != nil {
				break
			}
		}
		if remaining != 0 || sum != h.crc {
			break
		}

		off += int64(h.frameLen())
		valid = off
		liveBytes += int64(h.frameLen())
		records += int(h.records)
	}
	return valid, liveBytes, records, nil
}

func segmentSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func loadAck(dir string) (ackState, error) {
	path := filepath.Join(dir, ackFileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return ackState{Segment: 1, Offset: 0}, nil
	}
	if err != nil {
		return ackState{}, fmt.Errorf("wal: read ack: %w", err)
	}
	var ack ackState
	if err := json.Unmarshal(data, &ack); err != nil {
		// A torn ack pointer must not stop the agent. Replaying the whole
		// spool duplicates rows, which at-least-once delivery permits.
		//nolint:nilerr // Discarding the parse error is the recovery.
		return ackState{Segment: 1, Offset: 0}, nil
	}
	if ack.Segment == 0 {
		ack.Segment = 1
	}
	if ack.Offset < 0 {
		ack.Offset = 0
	}
	return ack, nil
}

// persistAckLocked writes the ack pointer atomically. The temp name is fixed
// rather than random because only the owning Log ever writes it, and a stable
// name cannot leak a file per flush.
func (l *Log) persistAckLocked() error {
	data, err := json.Marshal(ackState{Segment: l.ackSegment, Offset: l.ackOffset})
	if err != nil {
		return err
	}
	tmpName := filepath.Join(l.dir, ackTempName)
	tmp, err := os.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return os.Rename(tmpName, filepath.Join(l.dir, ackFileName))
}

func listSegments(dir string) ([]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	segs := make([]uint32, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".wal") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(e.Name(), ".wal"), 10, 32)
		if err != nil {
			continue
		}
		segs = append(segs, uint32(n))
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i] < segs[j] })
	return segs, nil
}

func segmentPath(dir string, seg uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%08d.wal", seg))
}

func isNoSpace(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EFBIG)
}
