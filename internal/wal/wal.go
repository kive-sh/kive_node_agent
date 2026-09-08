// Package wal is a bounded, LZ4-compressed on-disk spool for log lines.
//
// It absorbs lines while ClickHouse is unreachable so Docker tails can keep
// draining log files instead of blocking on a full memory queue. Cursors still
// advance only after ClickHouse acknowledges an insert; a WAL append is not an
// ack.
package wal

import (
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
	blockHeaderSize    = 12 // uncompressedLen, compressedLen, crc32
)

// ErrFull is returned when appending would exceed the configured byte cap.
var ErrFull = errors.New("wal: capacity exceeded")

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

// Log is a segmented append-only WAL. Only one goroutine may mutate it.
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

	liveBytes   int64
	recordCount int

	pendingFrame int // bytes of the block last returned by PeekBlock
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

	if err := l.removeFullyAckedSegments(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if err := l.openWriteHeadLocked(); err != nil {
		return nil, err
	}
	if err := l.truncateTornTailLocked(); err != nil {
		return nil, err
	}
	if err := l.refreshLiveStatsLocked(); err != nil {
		return nil, err
	}
	return l, nil
}

// Append writes a block. ErrFull is returned at cap; ENOSPC is treated as full.
func (l *Log) Append(b Block) error {
	if len(b.Lines) == 0 {
		return nil
	}

	frame, records, err := encodeBlock(b)
	if err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.liveBytes+int64(len(frame)) > l.maxBytes {
		return ErrFull
	}

	if err := l.appendFrameLocked(frame); err != nil {
		if isNoSpace(err) {
			return ErrFull
		}
		return err
	}
	l.liveBytes += int64(len(frame))
	l.recordCount += records
	return nil
}

// PeekBlock returns the next unacked block without consuming it.
func (l *Log) PeekBlock() (Block, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.recordCount == 0 {
		return Block{}, false, nil
	}

	frame, err := l.readFrameAtLocked(l.ackSegment, l.ackOffset)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return Block{}, false, nil
		}
		return Block{}, false, err
	}

	block, err := decodeBlock(frame)
	if err != nil {
		return Block{}, false, err
	}
	l.pendingFrame = len(frame)
	return block, true, nil
}

// AckBlock consumes the block last returned by PeekBlock.
func (l *Log) AckBlock() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.pendingFrame == 0 {
		return errors.New("wal: no block to ack")
	}

	l.ackOffset += int64(l.pendingFrame)
	l.pendingFrame = 0

	if err := l.maybeDeleteAckedSegmentLocked(); err != nil {
		return err
	}
	if err := l.refreshLiveStatsLocked(); err != nil {
		return err
	}
	return persistAck(l.dir, ackState{Segment: l.ackSegment, Offset: l.ackOffset})
}

// Sync persists the ack pointer. Call on the same schedule as cursor flush.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return persistAck(l.dir, ackState{Segment: l.ackSegment, Offset: l.ackOffset})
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

// Close releases open segment files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writeFile == nil {
		return nil
	}
	err := l.writeFile.Close()
	l.writeFile = nil
	return err
}

func encodeBlock(b Block) ([]byte, int, error) {
	index := make(map[string]int)
	containers := make([]containerEntry, 0, 4)
	records := make([]recordEntry, 0, len(b.Lines))

	for _, line := range b.Lines {
		key := line.Container.ID
		ci, ok := index[key]
		if !ok {
			ci = len(containers)
			index[key] = ci
			labels := make(map[string]string, len(line.Container.Labels))
			for k, v := range line.Container.Labels {
				labels[k] = v
			}
			containers = append(containers, containerEntry{
				ID:     line.Container.ID,
				Name:   line.Container.Name,
				Labels: labels,
			})
		}
		records = append(records, recordEntry{
			TS:     line.Timestamp.UnixNano(),
			Stream: line.Stream,
			CI:     ci,
			Body:   line.Body,
			Hash:   line.Hash,
		})
	}

	raw, err := json.Marshal(payload{Containers: containers, Records: records})
	if err != nil {
		return nil, 0, err
	}

	compressed := make([]byte, lz4.CompressBlockBound(len(raw)))
	n, err := lz4.CompressBlock(raw, compressed, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("wal: compress: %w", err)
	}
	compressed = compressed[:n]

	frame := make([]byte, blockHeaderSize+len(compressed))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(raw)))
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(compressed)))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(compressed))
	copy(frame[blockHeaderSize:], compressed)
	return frame, len(records), nil
}

func decodeBlock(frame []byte) (Block, error) {
	if len(frame) < blockHeaderSize {
		return Block{}, fmt.Errorf("wal: frame too short")
	}
	uncompressedLen := binary.BigEndian.Uint32(frame[0:4])
	compressedLen := binary.BigEndian.Uint32(frame[4:8])
	crc := binary.BigEndian.Uint32(frame[8:12])
	if int(compressedLen)+blockHeaderSize != len(frame) {
		return Block{}, fmt.Errorf("wal: frame length mismatch")
	}
	compressed := frame[blockHeaderSize:]
	if crc32.ChecksumIEEE(compressed) != crc {
		return Block{}, fmt.Errorf("wal: crc mismatch")
	}

	raw := make([]byte, uncompressedLen)
	n, err := lz4.UncompressBlock(compressed, raw)
	if err != nil {
		return Block{}, fmt.Errorf("wal: decompress: %w", err)
	}
	if n != int(uncompressedLen) {
		return Block{}, fmt.Errorf("wal: decompressed length mismatch")
	}

	var p payload
	if err := json.Unmarshal(raw, &p); err != nil {
		return Block{}, fmt.Errorf("wal: decode payload: %w", err)
	}

	lines := make([]dockerlogs.Line, 0, len(p.Records))
	for _, r := range p.Records {
		if r.CI < 0 || r.CI >= len(p.Containers) {
			return Block{}, fmt.Errorf("wal: container index out of range")
		}
		c := p.Containers[r.CI]
		labels := make(map[string]string, len(c.Labels))
		for k, v := range c.Labels {
			labels[k] = v
		}
		lines = append(lines, dockerlogs.Line{
			Container: dockerlogs.Container{
				ID:     c.ID,
				Name:   c.Name,
				Labels: labels,
			},
			Timestamp: timeFromNano(r.TS),
			Stream:    r.Stream,
			Body:      r.Body,
			Hash:      r.Hash,
		})
	}
	return Block{Lines: lines}, nil
}

func timeFromNano(n int64) (t time.Time) {
	return time.Unix(0, n).UTC()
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
	l.writeSegment++
	l.writeOffset = 0
	return l.openSegmentLocked(l.writeSegment)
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
	l.writeFile = f
	l.writeSegment = seg
	l.writeOffset = info.Size()
	return nil
}

func (l *Log) openWriteHeadLocked() error {
	segs, err := listSegments(l.dir)
	if err != nil {
		return err
	}
	if len(segs) == 0 {
		return l.openSegmentLocked(1)
	}
	last := segs[len(segs)-1]
	if last < l.ackSegment {
		return l.openSegmentLocked(l.ackSegment)
	}
	return l.openSegmentLocked(last)
}

func (l *Log) truncateTornTailLocked() error {
	path := segmentPath(l.dir, l.writeSegment)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}

	start := int64(0)
	if l.writeSegment == l.ackSegment {
		start = l.ackOffset
	}
	valid := start
	for off := start; off+blockHeaderSize <= int64(len(data)); {
		frameLen, ok, err := frameLength(data[off:])
		if err != nil || !ok {
			break
		}
		end := off + int64(frameLen)
		if end > int64(len(data)) {
			break
		}
		if _, err := decodeBlock(data[off:end]); err != nil {
			break
		}
		valid = end
		off = end
	}

	if valid < int64(len(data)) {
		if err := os.Truncate(path, valid); err != nil {
			return err
		}
	}
	l.writeOffset = valid
	if l.writeFile != nil {
		_ = l.writeFile.Close()
		l.writeFile = nil
	}
	return l.openSegmentLocked(l.writeSegment)
}

func frameLength(headerAndPayload []byte) (int, bool, error) {
	if len(headerAndPayload) < blockHeaderSize {
		return 0, false, nil
	}
	compressedLen := binary.BigEndian.Uint32(headerAndPayload[4:8])
	total := blockHeaderSize + int(compressedLen)
	if total <= blockHeaderSize {
		return 0, false, fmt.Errorf("wal: invalid compressed length")
	}
	return total, true, nil
}

func (l *Log) readFrameAtLocked(seg uint32, off int64) ([]byte, error) {
	path := segmentPath(l.dir, seg)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if off >= info.Size() {
		if seg < l.writeSegment {
			return nil, fmt.Errorf("wal: ack past segment %d end", seg)
		}
		return nil, io.EOF
	}

	header := make([]byte, blockHeaderSize)
	if _, err := f.ReadAt(header, off); err != nil {
		return nil, err
	}
	frameLen, ok, err := frameLength(header)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, io.EOF
	}

	frame := make([]byte, frameLen)
	copy(frame, header)
	if _, err := f.ReadAt(frame[blockHeaderSize:], off+blockHeaderSize); err != nil {
		return nil, err
	}
	return frame, nil
}

func (l *Log) maybeDeleteAckedSegmentLocked() error {
	for {
		path := segmentPath(l.dir, l.ackSegment)
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if l.ackOffset < info.Size() {
			return nil
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		if l.writeSegment == l.ackSegment {
			if l.writeFile != nil {
				_ = l.writeFile.Close()
				l.writeFile = nil
			}
			l.writeSegment = l.ackSegment + 1
			l.writeOffset = 0
		}
		l.ackSegment++
		l.ackOffset = 0
		if err := persistAck(l.dir, ackState{Segment: l.ackSegment, Offset: l.ackOffset}); err != nil {
			return err
		}
	}
}

func (l *Log) removeFullyAckedSegments() error {
	segs, err := listSegments(l.dir)
	if err != nil {
		return err
	}
	for _, seg := range segs {
		if seg < l.ackSegment {
			if err := os.Remove(segmentPath(l.dir, seg)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func (l *Log) refreshLiveStatsLocked() error {
	bytes, records, err := l.scanLiveLocked()
	if err != nil {
		return err
	}
	l.liveBytes = bytes
	l.recordCount = records
	return nil
}

func (l *Log) scanLiveLocked() (int64, int, error) {
	segs, err := listSegments(l.dir)
	if err != nil {
		return 0, 0, err
	}
	var liveBytes int64
	var records int
	for _, seg := range segs {
		if seg < l.ackSegment {
			continue
		}
		path := segmentPath(l.dir, seg)
		data, err := os.ReadFile(path)
		if err != nil {
			return 0, 0, err
		}
		start := int64(0)
		if seg == l.ackSegment {
			start = l.ackOffset
		}
		for off := start; off+blockHeaderSize <= int64(len(data)); {
			frameLen, ok, err := frameLength(data[off:])
			if err != nil || !ok {
				break
			}
			end := off + int64(frameLen)
			if end > int64(len(data)) {
				break
			}
			block, err := decodeBlock(data[off:end])
			if err != nil {
				break
			}
			liveBytes += int64(frameLen)
			records += len(block.Lines)
			off = end
		}
	}
	return liveBytes, records, nil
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
		return ackState{}, fmt.Errorf("wal: parse ack: %w", err)
	}
	if ack.Segment == 0 {
		ack.Segment = 1
	}
	return ack, nil
}

func persistAck(dir string, ack ackState) error {
	data, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".ack-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, filepath.Join(dir, ackFileName))
}

func listSegments(dir string) ([]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var segs []uint32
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
	return errors.Is(err, syscall.ENOSPC)
}
