// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
)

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

func openTestLog(t *testing.T, maxBytes int64) (*Log, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "wal")
	log, err := Open(Options{Dir: dir, MaxBytes: maxBytes, SegmentSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	return log, dir
}

func TestBlockRoundTripMultipleContainers(t *testing.T) {
	l, _ := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	ts := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	block := Block{Lines: []dockerlogs.Line{
		testLine("svc-a", "alpha", ts),
		testLine("svc-b", "beta", ts.Add(time.Second)),
		testLine("svc-a", "gamma", ts.Add(2*time.Second)),
	}}
	if err := l.Append(block); err != nil {
		t.Fatal(err)
	}

	got, ok, err := l.PeekBlock()
	if err != nil || !ok {
		t.Fatalf("PeekBlock = %v, %v", ok, err)
	}
	if len(got.Lines) != 3 {
		t.Fatalf("lines = %d, want 3", len(got.Lines))
	}
	if got.Lines[0].Container.Name != "svc-a" || got.Lines[1].Container.Name != "svc-b" {
		t.Fatalf("container names not preserved: %+v", got.Lines)
	}
	if got.Lines[0].Container.Labels[enrich.LabelJob] != "postgres" {
		t.Fatal("labels not preserved")
	}
}

func TestErrFullAtCap(t *testing.T) {
	l, _ := openTestLog(t, 512)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	var gotFull bool
	for i := 0; i < 100; i++ {
		err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "line with enough payload to consume space quickly "+string(rune('a'+i%26)), ts),
		}})
		if errors.Is(err, ErrFull) {
			gotFull = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !gotFull {
		t.Fatal("expected ErrFull before 100 large appends into a 512-byte cap")
	}
}

func TestReopenAfterAckDoesNotRedeliver(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "one", time.Now())}}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := l.PeekBlock(); err != nil || !ok {
		t.Fatal(err)
	}
	if err := l.AckBlock(); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	l2, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l2.Close() }()

	_, ok, err := l2.PeekBlock()
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("acked block was redelivered after reopen")
	}
}

func TestReopenMidSegmentResumes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "line", time.Now().Add(time.Duration(i))),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	_, ok, err := l.PeekBlock()
	if err != nil || !ok {
		t.Fatal(err)
	}
	if err := l.AckBlock(); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	l2, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l2.Close() }()

	if l2.Records() != 2 {
		t.Fatalf("records = %d, want 2 unacked", l2.Records())
	}
}

func TestTornTailDiscarded(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "good", time.Now())}}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := l.PeekBlock(); err != nil || !ok {
		t.Fatal(err)
	}
	if err := l.AckBlock(); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "bad-tail", time.Now())}}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	segs, err := listSegments(dir)
	if err != nil || len(segs) == 0 {
		t.Fatalf("expected a segment with the corrupt block, segs=%v err=%v", segs, err)
	}
	path := segmentPath(dir, segs[len(segs)-1])
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0, 0, 0, 1}, info.Size()-1); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	l2, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l2.Close() }()

	if l2.Records() != 0 {
		t.Fatalf("corrupt unacked block should be truncated, records=%d", l2.Records())
	}
	_, ok, err := l2.PeekBlock()
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("corrupt block should not be readable")
	}
	// Discarding it is right, doing so quietly is not: this is the one place the
	// spool's at-least-once promise is broken, so it has to be reportable.
	if l2.Discarded() <= 0 {
		t.Fatal("Discarded = 0 after a torn frame was thrown away")
	}
}

// A spool written by a build with a different frame format is indistinguishable
// from a corrupt one, and it is discarded the same way. What must not happen is
// that it goes unreported.
func TestAnUnreadableSpoolReportsWhatItThrewAway(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// 4 KiB of bytes that are not frames in this format.
	if err := os.WriteFile(segmentPath(dir, 1), []byte(strings.Repeat("legacy frame bytes", 256)), 0o644); err != nil {
		t.Fatal(err)
	}

	l, err := Open(Options{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()

	if l.Records() != 0 {
		t.Fatalf("records = %d, want 0 from an unreadable segment", l.Records())
	}
	if got := l.Discarded(); got < 4096 {
		t.Fatalf("Discarded = %d, want the whole unreadable segment", got)
	}
}

func TestAckedSegmentDeletedAndBytesTracked(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l, err := Open(Options{Dir: dir, MaxBytes: 1 << 20, SegmentSize: 512})
	if err != nil {
		t.Fatal(err)
	}

	ts := time.Now()
	for i := 0; i < 20; i++ {
		if err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "payload-"+string(rune('a'+i%26))+"-"+string(rune('0'+i%10)), ts),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	before := l.Bytes()
	if before <= 0 {
		t.Fatal("expected live bytes")
	}

	for l.Records() > 0 {
		if _, ok, err := l.PeekBlock(); err != nil || !ok {
			t.Fatal(err)
		}
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if l.Bytes() != 0 || l.Records() != 0 {
		t.Fatalf("after full ack: bytes=%d records=%d", l.Bytes(), l.Records())
	}
	if _, err := os.Stat(segmentPath(dir, 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("segment 1 should be deleted, stat err=%v", err)
	}
	_ = l.Close()
}

func TestCRCMismatchRejected(t *testing.T) {
	var e encoder
	frame, _, err := e.encode([]dockerlogs.Line{testLine("svc", "x", time.Now())})
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(frame[12:16], binary.BigEndian.Uint32(frame[12:16])^0xffffffff)
	if _, _, err := new(Log).decodeBlockLocked(frame); err == nil {
		t.Fatal("expected crc mismatch")
	}
}

// A frame Open accepted at recovery time can still fail to decode if its payload
// is not valid JSON. PeekBlock must surface ErrCorrupt so the run loop can drop
// it instead of peeking forever.
func TestCorruptFrameReturnsErrCorrupt(t *testing.T) {
	l, _ := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	frame := corruptTestFrame(1)
	if err := appendCorruptTestFrame(l, frame); err != nil {
		t.Fatal(err)
	}

	_, ok, err := l.PeekBlock()
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("PeekBlock err = %v, want ErrCorrupt (ok=%v)", err, ok)
	}
	if ok {
		t.Fatal("PeekBlock should not return a block for a corrupt frame")
	}

	if err := l.DropFrame(); err != nil {
		t.Fatal(err)
	}
	if l.Records() != 0 {
		t.Fatalf("records = %d after drop, want 0", l.Records())
	}
	if l.Discarded() <= 0 {
		t.Fatal("Discarded should count the dropped frame")
	}
}

// The block after a corrupt head frame must still be replayable.
func TestDropFrameUnblocksLaterBlocks(t *testing.T) {
	l, _ := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	if err := appendCorruptTestFrame(l, corruptTestFrame(1)); err != nil {
		t.Fatal(err)
	}
	ts := time.Now()
	if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "after corrupt", ts)}}); err != nil {
		t.Fatal(err)
	}

	_, ok, err := l.PeekBlock()
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("first PeekBlock err = %v, want ErrCorrupt", err)
	}
	if err := l.DropFrame(); err != nil {
		t.Fatal(err)
	}

	block, ok, err := l.PeekBlock()
	if err != nil || !ok {
		t.Fatalf("second PeekBlock = %v, %v", ok, err)
	}
	if len(block.Lines) != 1 || block.Lines[0].Body != "after corrupt" {
		t.Fatalf("block = %+v", block.Lines)
	}
}

// A header is read before its CRC can be checked, so the bounds in parseHeader
// are the only thing standing between a torn write and a four-gigabyte
// allocation inside a 256 MB container.
func TestHeaderBoundsRejectAbsurdLengths(t *testing.T) {
	var e encoder
	frame, _, err := e.encode([]dockerlogs.Line{testLine("svc", "x", time.Now())})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := parseHeader(frame); !ok {
		t.Fatal("a freshly encoded frame should parse")
	}

	cases := map[string]func([]byte){
		"absurd uncompressed length": func(b []byte) { binary.BigEndian.PutUint32(b[4:8], 1<<31) },
		"absurd stored length":       func(b []byte) { binary.BigEndian.PutUint32(b[8:12], 1<<31) },
		"absurd record count":        func(b []byte) { binary.BigEndian.PutUint32(b[16:20], 1<<30) },
		"zero records":               func(b []byte) { binary.BigEndian.PutUint32(b[16:20], 0) },
		"unknown flags":              func(b []byte) { binary.BigEndian.PutUint32(b[20:24], 0xff) },
		"wrong magic":                func(b []byte) { binary.BigEndian.PutUint32(b[0:4], 0xdeadbeef) },
	}
	for name, corrupt := range cases {
		t.Run(name, func(t *testing.T) {
			bad := make([]byte, len(frame))
			copy(bad, frame)
			corrupt(bad)
			if _, ok := parseHeader(bad); ok {
				t.Fatal("parseHeader accepted a header it must reject")
			}
		})
	}
}

// A frame larger than maxBlockPayload could not be read back inside the heap
// limit, so oversized batches must be split on the way in.
func TestOversizedBlockIsSplitIntoBoundedFrames(t *testing.T) {
	l, dir := openTestLog(t, 1<<30)
	l.segmentSize = 1 << 30
	defer func() { _ = l.Close() }()

	ts := time.Now()
	body := strings.Repeat("y", 64<<10)
	lines := make([]dockerlogs.Line, 0, 200)
	for i := 0; i < 200; i++ {
		lines = append(lines, testLine("svc", body+strconv.Itoa(i), ts))
	}
	if err := l.Append(Block{Lines: lines}); err != nil {
		t.Fatal(err)
	}
	if got := l.Records(); got != 200 {
		t.Fatalf("records = %d, want 200", got)
	}

	data, err := os.ReadFile(segmentPath(dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	var frames int
	for off := 0; off+blockHeaderSize <= len(data); {
		h, ok := parseHeader(data[off:])
		if !ok {
			t.Fatalf("frame at %d does not parse", off)
		}
		if int(h.uncompressedLen) > maxBlockPayload {
			t.Fatalf("frame payload = %d, want at most %d", h.uncompressedLen, maxBlockPayload)
		}
		frames++
		off += h.frameLen()
	}
	if frames < 2 {
		t.Fatalf("13 MiB of lines produced %d frame(s); it should have been split", frames)
	}

	// Every line must still come back, in order, across the split frames.
	var replayed int
	for l.Records() > 0 {
		block, ok, err := l.PeekBlock()
		if err != nil || !ok {
			t.Fatalf("PeekBlock = %v, %v", ok, err)
		}
		replayed += len(block.Lines)
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if replayed != 200 {
		t.Fatalf("replayed %d lines, want 200", replayed)
	}
}

// The split point is chosen from the length of each body, but JSON escaping can
// make the encoded payload six times that: every control byte becomes \u00XX.
// A frame built from an estimate that undershot would carry a payload length the
// reader rejects, and because reads only move forward, that would strand every
// block written after it.
func TestSplitSurvivesBodiesThatEscapeIntoSixTimesTheirLength(t *testing.T) {
	l, dir := openTestLog(t, 1<<30)
	l.segmentSize = 1 << 30
	defer func() { _ = l.Close() }()

	ts := time.Now()
	// 1 MiB of control characters by the estimate, ~6 MiB once escaped, so the
	// estimate says one frame and the truth needs two.
	body := strings.Repeat("\x01", 16<<10)
	lines := make([]dockerlogs.Line, 0, 64)
	for i := 0; i < 64; i++ {
		lines = append(lines, testLine("svc", body+strconv.Itoa(i), ts))
	}
	if err := l.Append(Block{Lines: lines}); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(segmentPath(dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off+blockHeaderSize <= len(data); {
		h, ok := parseHeader(data[off:])
		if !ok {
			t.Fatalf("frame at %d does not parse; the reader would stop here and strand the rest", off)
		}
		off += h.frameLen()
	}

	var replayed int
	for l.Records() > 0 {
		block, ok, err := l.PeekBlock()
		if err != nil || !ok {
			t.Fatalf("PeekBlock = %v, %v", ok, err)
		}
		replayed += len(block.Lines)
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if replayed != 64 {
		t.Fatalf("replayed %d lines, want 64", replayed)
	}
}

// A single line can be longer than a frame is allowed to be: --max-line-bytes
// has no upper bound, and escaping multiplies it again. Storing it as one
// unreadable frame would cost the whole spool behind it, so the body is clipped
// to fit instead.
func TestASingleLineTooLargeForAFrameIsClippedNotStranded(t *testing.T) {
	l, dir := openTestLog(t, 1<<30)
	l.segmentSize = 1 << 30
	defer func() { _ = l.Close() }()

	ts := time.Now()
	huge := strings.Repeat("\x02", 12<<20)
	if err := l.Append(Block{Lines: []dockerlogs.Line{
		testLine("svc", huge, ts),
		testLine("svc", "after the huge one", ts.Add(time.Millisecond)),
	}}); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(segmentPath(dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off+blockHeaderSize <= len(data); {
		h, ok := parseHeader(data[off:])
		if !ok {
			t.Fatalf("frame at %d does not parse", off)
		}
		off += h.frameLen()
	}

	var bodies []string
	for l.Records() > 0 {
		block, ok, err := l.PeekBlock()
		if err != nil || !ok {
			t.Fatalf("PeekBlock = %v, %v", ok, err)
		}
		for _, line := range block.Lines {
			bodies = append(bodies, line.Body)
		}
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}

	if len(bodies) != 2 {
		t.Fatalf("replayed %d lines, want 2", len(bodies))
	}
	if len(bodies[0]) == 0 || len(bodies[0]) >= len(huge) {
		t.Fatalf("clipped body is %d bytes, want something shorter than %d and not empty",
			len(bodies[0]), len(huge))
	}
	// The line after it is the one that would have been lost.
	if bodies[1] != "after the huge one" {
		t.Fatalf("second body = %q", bodies[1])
	}
}

// Deleting a drained segment can fail: a full or read-only volume is exactly
// the situation the spool exists for. That leaves the ack pointer at the end of
// a segment that is still on disk, and reading there returns EOF. Treating that
// EOF as "the spool is empty" would discard every block in the segments after
// it.
func TestExhaustedSegmentThatCouldNotBeDeletedDoesNotDiscardTheRest(t *testing.T) {
	l, dir := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	body := strings.Repeat("q", 512)
	for i := 0; i < 40; i++ {
		if err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", body+strconv.Itoa(i), ts.Add(time.Duration(i)))}}); err != nil {
			t.Fatal(err)
		}
	}
	segs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) < 2 {
		t.Fatalf("segments = %v, want the spool to have rolled", segs)
	}

	// Stand in for a failed unlink: the pointer is at the end of segment one and
	// the file is still there.
	size, err := segmentSize(segmentPath(dir, segs[0]))
	if err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	l.ackSegment = segs[0]
	l.ackOffset = size
	l.mu.Unlock()

	block, ok, err := l.PeekBlock()
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("PeekBlock reported the spool empty; every block in the later segments was just dropped")
	}
	if len(block.Lines) == 0 {
		t.Fatal("PeekBlock returned an empty block")
	}
	if err := l.AckBlock(); err != nil {
		t.Fatal(err)
	}
}

// A block large enough to split is several writes, and the later ones can fail
// on their own. The frames that did land are on disk and have to be counted,
// because PeekBlock stops as soon as the record count reaches zero: a count that
// skipped them would leave them unreplayable until the next restart rescan.
func TestAPartiallyWrittenBlockStillCountsWhatLanded(t *testing.T) {
	l, dir := openTestLog(t, 1<<30)
	defer func() { _ = l.Close() }()

	ts := time.Now()

	// Rotate on every frame, so which segment a frame lands in is not a
	// question of how well it compressed.
	l.segmentSize = 1
	if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "first", ts)}}); err != nil {
		t.Fatal(err)
	}

	// Segment three cannot be opened as a file, so the second frame of the next
	// block fails after the first has been written. A directory in the way is
	// the one injection that does not depend on the test's uid.
	if err := os.Mkdir(segmentPath(dir, 3), 0o755); err != nil {
		t.Fatal(err)
	}

	// Over maxBlockPayload by the split estimate, so this is at least two frames.
	body := strings.Repeat("z", 32<<10)
	lines := make([]dockerlogs.Line, 0, 200)
	for i := 0; i < 200; i++ {
		lines = append(lines, testLine("svc", body+strconv.Itoa(i), ts.Add(time.Duration(i))))
	}
	if err := l.Append(Block{Lines: lines}); err == nil {
		t.Fatal("Append succeeded; the injected failure did not take")
	}

	// Whatever landed has to be reachable, and the two counts have to agree
	// about it: bytes without records is a spool that holds its cap but reports
	// nothing to replay.
	if l.Bytes() > 0 && l.Records() == 0 {
		t.Fatalf("wal holds %d bytes but reports 0 records; those frames can never be replayed",
			l.Bytes())
	}

	var replayed int
	for l.Records() > 0 {
		block, ok, err := l.PeekBlock()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("Records() = %d but PeekBlock found nothing", l.Records())
		}
		replayed += len(block.Lines)
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if replayed < 2 {
		t.Fatalf("replayed %d lines; the first line plus the frame that landed should both be there", replayed)
	}
}

// Acking used to rescan and decode every live segment, which made replay
// quadratic and allocated the whole spool. The counts must be maintained by
// arithmetic instead.
func TestAckAccountingIsIncremental(t *testing.T) {
	l, _ := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	for i := 0; i < 30; i++ {
		if err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "payload-"+strconv.Itoa(i), ts),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.Records(); got != 30 {
		t.Fatalf("records = %d, want 30", got)
	}

	for want := 29; want >= 0; want-- {
		if _, ok, err := l.PeekBlock(); err != nil || !ok {
			t.Fatalf("PeekBlock = %v, %v", ok, err)
		}
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
		if got := l.Records(); got != want {
			t.Fatalf("records after ack = %d, want %d", got, want)
		}
	}
	if got := l.Bytes(); got != 0 {
		t.Fatalf("bytes = %d, want 0 once every block is acked", got)
	}
}

// A failure to persist the pointer or unlink a drained segment must not leave
// the block unconsumed: the run loop would re-deliver it forever.
func TestAckAlwaysConsumesTheBlock(t *testing.T) {
	l, dir := openTestLog(t, 1<<20)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	for i := 0; i < 2; i++ {
		if err := l.Append(Block{Lines: []dockerlogs.Line{testLine("svc", "line"+strconv.Itoa(i), ts)}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok, err := l.PeekBlock(); err != nil || !ok {
		t.Fatal(err)
	}

	// Make the ack file unwritable so persisting fails.
	if err := os.WriteFile(filepath.Join(dir, ackFileName), []byte("{}"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Skipf("cannot make the wal directory read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	_ = l.AckBlock()
	if got := l.Records(); got != 1 {
		t.Fatalf("records = %d, want 1: the acked block must be consumed even when persisting fails", got)
	}
}

func TestFullTracksCapacity(t *testing.T) {
	l, _ := openTestLog(t, 4096)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	if l.Full() {
		t.Fatal("a fresh spool is not full")
	}
	for i := 0; i < 500; i++ {
		err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "filler "+strings.Repeat("q", 200)+strconv.Itoa(i), ts),
		}})
		if errors.Is(err, ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !l.Full() {
		t.Fatal("Full should report the spool at capacity")
	}

	for l.Records() > 0 {
		if _, ok, err := l.PeekBlock(); err != nil || !ok {
			t.Fatal(err)
		}
		if err := l.AckBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if l.Full() {
		t.Fatal("Full should clear once the spool drains")
	}
}

// The cap is a promise about disk, so it has to count the acked prefix still
// occupying the oldest segment, not just the unacked frames.
func TestCapCountsTheUndeletedAckedPrefix(t *testing.T) {
	l, dir := openTestLog(t, 2048)
	defer func() { _ = l.Close() }()

	ts := time.Now()
	for i := 0; i < 200; i++ {
		err := l.Append(Block{Lines: []dockerlogs.Line{
			testLine("svc", "body "+strings.Repeat("w", 150)+strconv.Itoa(i), ts),
		}})
		if errors.Is(err, ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	var onDisk int64
	segs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, seg := range segs {
		size, err := segmentSize(segmentPath(dir, seg))
		if err != nil {
			t.Fatal(err)
		}
		onDisk += size
	}
	if onDisk > 2048+l.segmentSize {
		t.Fatalf("wal occupies %d bytes against a 2048-byte cap", onDisk)
	}
}

func corruptTestFrame(records uint32) []byte {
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

func appendCorruptTestFrame(l *Log, frame []byte) error {
	h, ok := parseHeader(frame)
	if !ok {
		return errors.New("invalid test frame")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.appendFrameLocked(frame); err != nil {
		return err
	}
	l.liveBytes += int64(len(frame))
	l.recordCount += int(h.records)
	return nil
}
