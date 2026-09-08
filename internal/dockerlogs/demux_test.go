// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"
)

type captured struct {
	stream    string
	line      string
	truncated bool
}

func collect(t *testing.T, r io.Reader, maxLine int, multiplexed bool) []captured {
	t.Helper()
	var got []captured
	emit := func(stream string, line []byte, truncated bool) error {
		got = append(got, captured{stream: stream, line: string(line), truncated: truncated})
		return nil
	}

	var err error
	if multiplexed {
		err = readMultiplexed(r, maxLine, emit)
	} else {
		err = readRaw(r, maxLine, emit)
	}
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return got
}

// frame builds one Docker multiplexed frame.
func frame(streamType byte, payload string) []byte {
	header := make([]byte, frameHeaderLen)
	header[0] = streamType
	binary.BigEndian.PutUint32(header[4:8], uint32(len(payload)))
	return append(header, payload...)
}

func TestMultiplexedSingleLinePerFrame(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "first\n"))
	buf.Write(frame(2, "second\n"))

	got := collect(t, &buf, 1024, true)
	want := []captured{
		{stream: StreamStdout, line: "first"},
		{stream: StreamStderr, line: "second"},
	}
	assertLines(t, got, want)
}

// A frame is a chunk of the stream, not a line, so one frame routinely carries
// several lines.
func TestMultiplexedManyLinesPerFrame(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "one\ntwo\nthree\n"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{
		{stream: StreamStdout, line: "one"},
		{stream: StreamStdout, line: "two"},
		{stream: StreamStdout, line: "three"},
	})
}

// The counterpart: a line can also straddle frames, which is why splitting has
// to happen across frames rather than inside one.
func TestMultiplexedLineSplitAcrossFrames(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "start-"))
	buf.Write(frame(1, "middle-"))
	buf.Write(frame(1, "end\n"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "start-middle-end"}})
}

// This is the case stdcopy.StdCopy cannot express: interleaved partial lines on
// both streams must each keep their own attribution.
func TestMultiplexedInterleavedStreamsKeepAttribution(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "out-part-"))
	buf.Write(frame(2, "err-part-"))
	buf.Write(frame(1, "out-done\n"))
	buf.Write(frame(2, "err-done\n"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{
		{stream: StreamStdout, line: "out-part-out-done"},
		{stream: StreamStderr, line: "err-part-err-done"},
	})
}

func TestMultiplexedTruncatesOversizedLine(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, strings.Repeat("x", 100)+"\nshort\n"))

	got := collect(t, &buf, 16, true)
	if len(got) != 2 {
		t.Fatalf("got %d lines, want 2", len(got))
	}
	if len(got[0].line) != 16 {
		t.Errorf("truncated line length = %d, want 16", len(got[0].line))
	}
	if !got[0].truncated {
		t.Error("the oversized line must be flagged as truncated")
	}
	// The discarded remainder must not bleed into the next line.
	if got[1].line != "short" || got[1].truncated {
		t.Errorf("line after truncation = %+v, want an intact \"short\"", got[1])
	}
}

// A stream that ends mid-line still holds real output; dropping it would lose
// exactly the last thing a crashing container said.
func TestMultiplexedFlushesTrailingPartialLine(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "no trailing newline"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "no trailing newline"}})
}

func TestMultiplexedTruncatedHeaderIsCleanEOF(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "complete\n"))
	buf.Write([]byte{1, 0, 0}) // a header cut short by a dropped connection

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "complete"}})
}

func TestMultiplexedStdinFramesCountAsStdout(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(0, "echoed\n"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "echoed"}})
}

func TestMultiplexedRejectsUnknownStreamByte(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(9, "bogus\n"))

	err := readMultiplexed(&buf, 1024, func(string, []byte, bool) error { return nil })
	if err == nil {
		t.Fatal("an unrecognized stream byte means the framing is lost; it must be reported")
	}
}

func TestMultiplexedSkipsEmptyLines(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "\n\nreal\n\n"))

	got := collect(t, &buf, 1024, true)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "real"}})
}

func TestRawStreamForTTYContainers(t *testing.T) {
	got := collect(t, strings.NewReader("one\ntwo\n"), 1024, false)
	assertLines(t, got, []captured{
		{stream: StreamStdout, line: "one"},
		{stream: StreamStdout, line: "two"},
	})
}

// A pty turns \n into \r\n, so the carriage return has to come off or every
// body ends with a stray control character.
func TestRawStreamStripsCarriageReturn(t *testing.T) {
	got := collect(t, strings.NewReader("one\r\ntwo\r\n"), 1024, false)
	assertLines(t, got, []captured{
		{stream: StreamStdout, line: "one"},
		{stream: StreamStdout, line: "two"},
	})
}

func TestRawStreamFlushesTrailingPartialLine(t *testing.T) {
	got := collect(t, strings.NewReader("dangling"), 1024, false)
	assertLines(t, got, []captured{{stream: StreamStdout, line: "dangling"}})
}

// The reader must reassemble across arbitrary read boundaries, not just the
// convenient ones a single Read produces.
func TestMultiplexedHandlesShortReads(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(frame(1, "alpha\nbeta\n"))

	got := collect(t, oneByteReader{r: bytes.NewReader(buf.Bytes())}, 1024, true)
	assertLines(t, got, []captured{
		{stream: StreamStdout, line: "alpha"},
		{stream: StreamStdout, line: "beta"},
	})
}

type oneByteReader struct{ r io.Reader }

func (o oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestSplitTimestamp(t *testing.T) {
	cases := []struct {
		name     string
		line     string
		wantTS   string
		wantBody string
		wantOK   bool
	}{
		{
			name:     "rfc3339 nano",
			line:     "2026-01-02T03:04:05.123456789Z hello world",
			wantTS:   "2026-01-02T03:04:05.123456789Z",
			wantBody: "hello world",
			wantOK:   true,
		},
		{
			name:     "offset timezone",
			line:     "2026-01-02T03:04:05.000000001+05:30 hi",
			wantTS:   "2026-01-02T03:04:05.000000001+05:30",
			wantBody: "hi",
			wantOK:   true,
		},
		{
			name:     "body containing spaces is preserved whole",
			line:     "2026-01-02T03:04:05Z a b  c",
			wantTS:   "2026-01-02T03:04:05Z",
			wantBody: "a b  c",
			wantOK:   true,
		},
		{
			name:     "empty body",
			line:     "2026-01-02T03:04:05Z ",
			wantTS:   "2026-01-02T03:04:05Z",
			wantBody: "",
			wantOK:   true,
		},
		// An unparseable prefix keeps the whole line as the body. Discarding it
		// would turn a formatting oddity into data loss.
		{name: "no space", line: "unparseable", wantBody: "unparseable"},
		{name: "bad timestamp", line: "not-a-time hello", wantBody: "not-a-time hello"},
		{name: "leading space", line: " hello", wantBody: " hello"},
		{name: "empty line", line: "", wantBody: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts, body, ok := splitTimestamp([]byte(tc.line))
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if body != tc.wantBody {
				t.Errorf("body = %q, want %q", body, tc.wantBody)
			}
			if tc.wantOK {
				want, err := time.Parse(time.RFC3339Nano, tc.wantTS)
				if err != nil {
					t.Fatal(err)
				}
				if !ts.Equal(want) {
					t.Errorf("timestamp = %v, want %v", ts, want)
				}
			}
		})
	}
}

// Nanosecond precision must survive the round trip, because the cursor's
// equality-based dedupe window depends on it.
func TestSplitTimestampKeepsNanosecondPrecision(t *testing.T) {
	ts, _, ok := splitTimestamp([]byte("2026-01-02T03:04:05.123456789Z body"))
	if !ok {
		t.Fatal("expected a parseable timestamp")
	}
	if ts.Nanosecond() != 123456789 {
		t.Fatalf("nanoseconds = %d, want 123456789", ts.Nanosecond())
	}
}

func assertLines(t *testing.T, got, want []captured) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d lines %+v, want %d %+v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i].stream != want[i].stream || got[i].line != want[i].line {
			t.Errorf("line %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}
