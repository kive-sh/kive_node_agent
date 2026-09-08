// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"testing"
	"time"
)

// Every timestamp the daemon can emit has to come back as the same instant: the
// cursor watermark is compared against it, and a mismatch turns into either a
// replayed range or a skipped one.
func TestSplitTimestampAcceptsEveryDaemonForm(t *testing.T) {
	prefixes := []string{
		"2026-01-02T03:04:05.123456789Z",
		"2026-01-02T03:04:05.000000001Z",
		"2026-01-02T03:04:05.1Z",
		"2026-01-02T03:04:05.123Z",
		"2026-01-02T03:04:05Z",
		"2026-12-31T23:59:59.999999999Z",
		"2026-01-02T03:04:05.5+02:00",
		"2026-01-02T03:04:05-05:30",
	}
	for _, prefix := range prefixes {
		t.Run(prefix, func(t *testing.T) {
			want, err := time.Parse(time.RFC3339Nano, prefix)
			if err != nil {
				t.Fatalf("the fixture itself does not parse: %v", err)
			}
			got, body, ok := splitTimestamp([]byte(prefix + " hello world"))
			if !ok {
				t.Fatal("splitTimestamp rejected a valid prefix")
			}
			if !got.Equal(want) {
				t.Errorf("timestamp = %v, want %v", got.UTC(), want.UTC())
			}
			if body != "hello world" {
				t.Errorf("body = %q", body)
			}
		})
	}
}

// A line the daemon did not stamp keeps its whole text as the body, because the
// caller substitutes read time rather than dropping the line.
func TestSplitTimestampKeepsUnparsableLinesWhole(t *testing.T) {
	cases := []string{
		"no-space-at-all",
		"notatimestamp hello",
		"2026-01-02 03:04:05 hello",
		"2026-13-02T03:04:05Z hello",
		"2026-01-02T03:04:60Z hello",
		"2026-01-02T03:04:05+0200 hello",
		" leading space",
	}
	for _, line := range cases {
		t.Run(line, func(t *testing.T) {
			ts, body, ok := splitTimestamp([]byte(line))
			if ok {
				t.Fatalf("accepted %q as timestamped, giving ts=%v body=%q", line, ts, body)
			}
			if body != line {
				t.Errorf("body = %q, want the whole line %q", body, line)
			}
		})
	}
}

func BenchmarkSplitTimestamp(b *testing.B) {
	line := []byte("2026-01-02T03:04:05.123456789Z 10.0.0.4 - - \"GET /health HTTP/1.1\" 200 12")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		splitTimestamp(line)
	}
}
