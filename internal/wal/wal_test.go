package wal

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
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
	frame, _, err := encodeBlock(Block{Lines: []dockerlogs.Line{testLine("svc", "x", time.Now())}})
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(frame[8:12], binary.BigEndian.Uint32(frame[8:12])^0xffffffff)
	if _, err := decodeBlock(frame); err == nil {
		t.Fatal("expected crc mismatch")
	}
}
