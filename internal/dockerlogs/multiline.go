// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"context"
	"strings"
	"sync"
	"time"
)

const defaultMultilineFlushWait = 250 * time.Millisecond

type multilineConfig struct {
	enabled   bool
	maxBytes  int
	flushWait time.Duration
	deliver   func(ctx context.Context, stream string, ts time.Time, body string, truncated bool) error
}

// multilineSession joins continuation lines into one logical record before
// delivery. Each stdout/stderr stream keeps its own open group.
type multilineSession struct {
	mu       sync.Mutex
	enabled  bool
	maxBytes int
	deliver  func(ctx context.Context, stream string, ts time.Time, body string, truncated bool) error
	ctx      context.Context

	stdout streamCoalesce
	stderr streamCoalesce
	closed bool
}

type streamCoalesce struct {
	parent     *multilineSession
	streamName string
	flushWait  time.Duration

	pending   bool
	ts        time.Time
	body      strings.Builder
	truncated bool
	timer     *time.Timer
}

func newMultilineSession(cfg multilineConfig) *multilineSession {
	wait := cfg.flushWait
	if wait <= 0 {
		wait = defaultMultilineFlushWait
	}
	s := &multilineSession{
		enabled:  cfg.enabled,
		maxBytes: cfg.maxBytes,
		deliver:  cfg.deliver,
	}
	s.stdout = streamCoalesce{
		parent:     s,
		streamName: StreamStdout,
		flushWait:  wait,
	}
	s.stderr = streamCoalesce{
		parent:     s,
		streamName: StreamStderr,
		flushWait:  wait,
	}
	return s
}

func (s *multilineSession) add(ctx context.Context, stream string, ts time.Time, body string, truncated bool) error {
	if !s.enabled {
		return s.deliver(ctx, stream, ts, body, truncated)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.ctx = ctx

	sc := s.stream(stream)
	if looksLikeRecordStart(body) {
		if err := sc.flushLocked(ctx); err != nil {
			return err
		}
		sc.startLocked(ts, body, truncated)
		sc.resetTimerLocked()
		return nil
	}

	if !sc.pending {
		sc.startLocked(ts, body, truncated)
	} else {
		sc.appendLocked(body, truncated)
	}
	sc.resetTimerLocked()
	return nil
}

func (s *multilineSession) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true

	flushCtx := context.Background()
	if s.ctx != nil {
		flushCtx = context.WithoutCancel(s.ctx)
	}

	var err error
	if e := s.stdout.flushLocked(flushCtx); e != nil {
		err = e
	}
	if e := s.stderr.flushLocked(flushCtx); e != nil && err == nil {
		err = e
	}
	return err
}

func (s *multilineSession) stream(name string) *streamCoalesce {
	if name == StreamStderr {
		return &s.stderr
	}
	return &s.stdout
}

func (sc *streamCoalesce) startLocked(ts time.Time, body string, truncated bool) {
	sc.pending = true
	sc.ts = ts
	sc.body.Reset()
	sc.body.WriteString(body)
	sc.truncated = truncated
}

func (sc *streamCoalesce) appendLocked(body string, truncated bool) {
	max := sc.parent.maxBytes
	cur := sc.body.Len()
	need := len(body)
	if cur > 0 {
		need++
	}

	if cur+need <= max {
		if cur > 0 {
			sc.body.WriteByte('\n')
		}
		sc.body.WriteString(body)
		sc.truncated = sc.truncated || truncated
		return
	}

	room := max - cur
	if room > 0 && cur > 0 {
		sc.body.WriteByte('\n')
		room--
	}
	if room > 0 {
		if len(body) > room {
			sc.body.WriteString(body[:room])
		} else {
			sc.body.WriteString(body)
		}
	}
	sc.truncated = true
}

func (sc *streamCoalesce) flushLocked(ctx context.Context) error {
	if !sc.pending {
		return nil
	}
	sc.stopTimerLocked()

	body := sc.body.String()
	ts := sc.ts
	truncated := sc.truncated

	if err := sc.parent.deliver(ctx, sc.streamName, ts, body, truncated); err != nil {
		sc.resetTimerLocked()
		return err
	}

	sc.pending = false
	sc.body.Reset()
	sc.truncated = false
	return nil
}

func (sc *streamCoalesce) resetTimerLocked() {
	if sc.timer == nil {
		sc.timer = time.AfterFunc(sc.flushWait, func() {
			sc.parent.mu.Lock()
			defer sc.parent.mu.Unlock()
			if sc.parent.closed {
				return
			}
			flushCtx := sc.parent.ctx
			if flushCtx == nil {
				flushCtx = context.Background()
			}
			_ = sc.flushLocked(flushCtx)
		})
		return
	}
	if !sc.timer.Stop() {
		select {
		case <-sc.timer.C:
		default:
		}
	}
	sc.timer.Reset(sc.flushWait)
}

func (sc *streamCoalesce) stopTimerLocked() {
	if sc.timer != nil {
		sc.timer.Stop()
		sc.timer = nil
	}
}

// looksLikeRecordStart reports whether a log body begins a fresh application
// record rather than continuing a multiline block such as a stack trace.
func looksLikeRecordStart(body string) bool {
	i := skipLeadingSpace(body)
	if i >= len(body) {
		return false
	}
	switch body[i] {
	case '{':
		return true
	}
	rest := body[i:]
	if looksLikeNumericDate(rest) {
		return true
	}
	return looksLikeSyslogDate(rest)
}

func skipLeadingSpace(s string) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t':
			continue
		default:
			return i
		}
	}
	return len(s)
}

func looksLikeNumericDate(s string) bool {
	if len(s) < 10 {
		return false
	}
	for _, pos := range []int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[pos] < '0' || s[pos] > '9' {
			return false
		}
	}
	sep := s[4]
	if sep != '-' && sep != '/' {
		return false
	}
	return s[7] == sep
}

func looksLikeSyslogDate(s string) bool {
	if len(s) < 5 {
		return false
	}
	if !isMonthPrefix(s[:3]) {
		return false
	}
	i := 3
	for i < len(s) && s[i] == ' ' {
		i++
	}
	return i < len(s) && s[i] >= '0' && s[i] <= '9'
}

func isMonthPrefix(prefix string) bool {
	if len(prefix) != 3 {
		return false
	}
	a, b, c := asciiLower(prefix[0]), asciiLower(prefix[1]), asciiLower(prefix[2])
	switch a {
	case 'j':
		return (b == 'a' && c == 'n') || (b == 'u' && (c == 'n' || c == 'l'))
	case 'f':
		return b == 'e' && c == 'b'
	case 'm':
		return (b == 'a' && c == 'r') || (b == 'a' && c == 'y')
	case 'a':
		return (b == 'p' && c == 'r') || (b == 'u' && c == 'g')
	case 's':
		return b == 'e' && c == 'p'
	case 'o':
		return b == 'c' && c == 't'
	case 'n':
		return b == 'o' && c == 'v'
	case 'd':
		return b == 'e' && c == 'c'
	default:
		return false
	}
}

func asciiLower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}
