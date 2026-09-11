// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type delivered struct {
	stream    string
	ts        time.Time
	body      string
	truncated bool
}

func collectMultiline(t *testing.T, cfg multilineConfig, lines []struct {
	stream    string
	ts        time.Time
	body      string
	truncated bool
}) []delivered {
	t.Helper()

	var out []delivered
	s := newMultilineSession(multilineConfig{
		enabled:   cfg.enabled,
		maxBytes:  cfg.maxBytes,
		flushWait: cfg.flushWait,
		deliver: func(_ context.Context, stream string, ts time.Time, body string, truncated bool) error {
			out = append(out, delivered{stream, ts, body, truncated})
			return nil
		},
	})

	ctx := context.Background()
	for _, line := range lines {
		if err := s.add(ctx, line.stream, line.ts, line.body, line.truncated); err != nil {
			t.Fatalf("add: %v", err)
		}
	}
	if err := s.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return out
}

func TestLooksLikeRecordStart(t *testing.T) {
	tests := []struct {
		body string
		want bool
	}{
		{"2026-09-08 17:55:37,313 [myid:] - WARN msg", true},
		{"2026-09-08T17:55:37.313Z level=error", true},
		{"2026/09/08 17:55:37 startup", true},
		{"Sep  8 17:55:37 host systemd: started", true},
		{`{"level":"info","msg":"ok"}`, true},
		{"  { \"x\": 1 }", true},
		{"java.lang.InterruptedException: null", false},
		{"at org.apache.zookeeper.server.quorum.QuorumCnxManager.run(QuorumCnxManager.java:1274)", false},
		{"Traceback (most recent call last):", false},
		{"goroutine 1 [running]:", false},
		{"plain status line", false},
	}
	for _, tc := range tests {
		if got := looksLikeRecordStart(tc.body); got != tc.want {
			t.Errorf("looksLikeRecordStart(%q) = %v, want %v", tc.body, got, tc.want)
		}
	}
}

func TestMultilineZooKeeperSequence(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	lines := []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStderr, ts, "java.lang.InterruptedException: null", false},
		{StreamStderr, ts, "at org.apache.zookeeper.server.quorum.QuorumCnxManager$SendWorker.run(QuorumCnxManager.java:1274)", false},
		{StreamStderr, ts, "at org.apache.zookeeper.util.CircularBlockingQueue.poll(CircularBlockingQueue.java:185)", false},
		{StreamStderr, ts.Add(time.Millisecond), "2026-09-08 17:55:37,313 [myid:] - WARN [SendWorker:3] - Send worker leaving thread", false},
	}

	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 16384}, lines)
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2: %#v", len(got), got)
	}
	if !strings.Contains(got[0].body, "InterruptedException") || !strings.Contains(got[0].body, "CircularBlockingQueue") {
		t.Errorf("first event body = %q, want exception and stack joined", got[0].body)
	}
	if got[0].ts != ts {
		t.Errorf("first event ts = %v, want first line ts %v", got[0].ts, ts)
	}
	if got[1].body != lines[3].body {
		t.Errorf("second event body = %q, want WARN header alone", got[1].body)
	}
}

func TestMultilinePythonTraceback(t *testing.T) {
	ts := time.Unix(100, 0).UTC()
	lines := []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStderr, ts, "2026-09-08 10:00:00,000 ERROR root: boom", false},
		{StreamStderr, ts, "Traceback (most recent call last):", false},
		{StreamStderr, ts, `  File "app.py", line 1, in <module>`, false},
		{StreamStderr, ts, "ValueError: boom", false},
	}

	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 16384}, lines)
	if len(got) != 1 {
		t.Fatalf("delivered %d events, want 1: %#v", len(got), got)
	}
	for _, part := range []string{"ERROR root", "Traceback", "File \"app.py\"", "ValueError"} {
		if !strings.Contains(got[0].body, part) {
			t.Errorf("body missing %q: %s", part, got[0].body)
		}
	}
}

func TestMultilineGoPanicAfterHeader(t *testing.T) {
	ts := time.Unix(200, 0).UTC()
	var out []delivered
	s := newMultilineSession(multilineConfig{
		enabled:   true,
		maxBytes:  16384,
		flushWait: 20 * time.Millisecond,
		deliver: func(_ context.Context, stream string, ts time.Time, body string, truncated bool) error {
			out = append(out, delivered{stream, ts, body, truncated})
			return nil
		},
	})

	ctx := context.Background()
	if err := s.add(ctx, StreamStderr, ts, "2026-09-08 10:00:00 INFO starting", false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	for _, body := range []string{
		"panic: boom",
		"goroutine 1 [running]:",
		"main.main()",
	} {
		if err := s.add(ctx, StreamStderr, ts.Add(time.Second), body, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("delivered %d events, want 2: %#v", len(out), out)
	}
	if out[0].body != "2026-09-08 10:00:00 INFO starting" {
		t.Errorf("first event = %q", out[0].body)
	}
	if !strings.Contains(out[1].body, "panic: boom") || !strings.Contains(out[1].body, "goroutine 1") {
		t.Errorf("second event = %q, want panic block", out[1].body)
	}
}

func TestMultilineJSONLinesStaySeparate(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	lines := []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStdout, ts, `{"level":"info","msg":"one"}`, false},
		{StreamStdout, ts, `{"level":"error","msg":"two"}`, false},
	}

	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 16384}, lines)
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2", len(got))
	}
}

func TestMultilineTimestampedOneLinersUnchanged(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	lines := []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStdout, ts, "2026-09-08 10:00:00 INFO first", false},
		{StreamStdout, ts.Add(time.Second), "2026-09-08 10:00:01 INFO second", false},
	}

	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 16384}, lines)
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2: %#v", len(got), got)
	}
}

func TestMultilineStdoutStderrNotMerged(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	lines := []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStdout, ts, "stdout header", false},
		{StreamStderr, ts, "stderr header", false},
	}

	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 16384}, lines)
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2", len(got))
	}
	if got[0].stream == got[1].stream {
		t.Fatalf("streams merged: %#v", got)
	}
}

func TestMultilineSizeCap(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	got := collectMultiline(t, multilineConfig{enabled: true, maxBytes: 40}, []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStdout, ts, "short header line", false},
		{StreamStdout, ts, strings.Repeat("x", 100), false},
	})
	if len(got) != 1 {
		t.Fatalf("delivered %d events, want 1", len(got))
	}
	if len(got[0].body) > 40 {
		t.Errorf("body length = %d, want <= 40", len(got[0].body))
	}
	if !got[0].truncated {
		t.Error("expected truncated flag")
	}
}

func TestMultilineTimeoutFlushesHeader(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	var out []delivered
	s := newMultilineSession(multilineConfig{
		enabled:   true,
		maxBytes:  16384,
		flushWait: 20 * time.Millisecond,
		deliver: func(_ context.Context, stream string, ts time.Time, body string, truncated bool) error {
			out = append(out, delivered{stream, ts, body, truncated})
			return nil
		},
	})

	ctx := context.Background()
	if err := s.add(ctx, StreamStdout, ts, "2026-09-08 10:00:00 INFO lone header", false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if err := s.add(ctx, StreamStdout, ts.Add(time.Second), "orphan continuation", false); err != nil {
		t.Fatal(err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("delivered %d events, want 2: %#v", len(out), out)
	}
	if out[0].body != "2026-09-08 10:00:00 INFO lone header" {
		t.Errorf("first event = %q", out[0].body)
	}
	if out[1].body != "orphan continuation" {
		t.Errorf("second event = %q", out[1].body)
	}
}

func TestMultilineFlushOnClose(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	var out []delivered
	s := newMultilineSession(multilineConfig{
		enabled:  true,
		maxBytes: 16384,
		deliver: func(_ context.Context, stream string, ts time.Time, body string, truncated bool) error {
			out = append(out, delivered{stream, ts, body, truncated})
			return nil
		},
	})
	ctx := context.Background()
	if err := s.add(ctx, StreamStdout, ts, "java.lang.RuntimeException: eof", false); err != nil {
		t.Fatal(err)
	}
	if err := s.add(ctx, StreamStdout, ts, "at main.run(main.java:1)", false); err != nil {
		t.Fatal(err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("delivered %d events, want 1 on close flush", len(out))
	}
}

func TestMultilineIdleFlushRetriesAfterDeliverFailure(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	var (
		out    []delivered
		fail   int
		failMu sync.Mutex
	)
	s := newMultilineSession(multilineConfig{
		enabled:   true,
		maxBytes:  16384,
		flushWait: 20 * time.Millisecond,
		deliver: func(_ context.Context, stream string, ts time.Time, body string, truncated bool) error {
			failMu.Lock()
			defer failMu.Unlock()
			if fail == 0 {
				fail++
				return errors.New("queue full")
			}
			out = append(out, delivered{stream, ts, body, truncated})
			return nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	if err := s.add(ctx, StreamStdout, ts, "2026-09-08 10:00:00 INFO lone header", false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	cancel()
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("delivered %d events, want 1 after close retry; %#v", len(out), out)
	}
	if out[0].body != "2026-09-08 10:00:00 INFO lone header" {
		t.Errorf("body = %q", out[0].body)
	}
}

func TestMultilineDisabledPassthrough(t *testing.T) {
	ts := time.Unix(0, 0).UTC()
	got := collectMultiline(t, multilineConfig{enabled: false, maxBytes: 16384}, []struct {
		stream    string
		ts        time.Time
		body      string
		truncated bool
	}{
		{StreamStdout, ts, "java.lang.RuntimeException: x", false},
		{StreamStdout, ts, "at main.run(main.java:1)", false},
	})
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want passthrough of 2 lines", len(got))
	}
}
