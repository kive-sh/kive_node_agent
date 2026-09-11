// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
	"golang.org/x/time/rate"

	"github.com/kive-sh/kive_node_agent/internal/backoff"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

// errUnsupportedDriver marks a container whose log driver cannot be read, so
// the supervisor stops reconsidering it on every resync.
var errUnsupportedDriver = errors.New("dockerlogs: log driver does not support reading")

type tail struct {
	cli       client.APIClient
	container Container
	cfg       Config
	cur       *cursor.Store
	sink      Sink
	m         *metrics.Metrics
	log       *slog.Logger
	limiter   *rate.Limiter

	// observed is the newest timestamp this tail has read, acknowledged or not.
	// Only the run goroutine touches it.
	observed time.Time
}

// run follows one container until its context is cancelled or the container is
// gone for good. It never gives up on a running container, and it never
// restarts from "now": every reconnect resumes from the committed cursor.
func (t *tail) run(ctx context.Context) error {
	delay := backoff.Min

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		since, tailArg, resumeTS := t.resumePosition()
		stream, err := t.open(ctx, since, tailArg, true)
		if err != nil {
			if isUnsupportedDriver(err) {
				return errUnsupportedDriver
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			t.log.Warn("opening log stream failed", "error", err)
			if !backoff.Sleep(ctx, backoff.Jitter(delay)) {
				return ctx.Err()
			}
			delay = backoff.Next(delay)
			t.m.TailReconnects.Inc()
			continue
		}
		delay = backoff.Min

		consumeErr := t.consume(ctx, stream, resumeTS)
		_ = stream.Close()

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if consumeErr != nil && !errors.Is(consumeErr, io.EOF) {
			t.log.Warn("log stream ended with error", "error", consumeErr)
		}

		// The stream ended. Either the container stopped, or the connection
		// broke while it kept running. Inspect to tell the two apart.
		if !t.isRunning(ctx) {
			// Read anything the container wrote between the stream ending and
			// now, so a stopping container does not lose its final lines.
			t.drain(ctx)
			return nil
		}

		t.m.TailReconnects.Inc()
		if !backoff.Sleep(ctx, backoff.Jitter(delay)) {
			return ctx.Err()
		}
		delay = backoff.Next(delay)
	}
}

// resumePosition decides where to start reading.
//
// With a cursor, resume from the last acknowledged timestamp. Docker's `since`
// filter is inclusive, so this re-delivers the boundary line; consume drops it
// via the dedupe window.
//
// Without a cursor but with lines already read, fall back to the newest
// timestamp this tail saw. Nothing is acknowledged yet — ClickHouse has been
// unreachable since the tail started, or the cursor volume is read-only — so
// there is no dedupe window and the boundary line arrives twice. That is the
// right trade: Tail="0" here would silently skip everything the container wrote
// while the stream was down, and a repeated line beats a gap.
//
// With neither, this is a genuine first start. Tail="0" means "new lines only",
// which needs no clock agreement with the daemon and stops a fresh agent from
// ingesting the entire retained history of every container on the host.
func (t *tail) resumePosition() (since, tailArg string, resumeTS time.Time) {
	if c, ok := t.cur.Get(t.container.Name); ok && !c.LastTS.IsZero() {
		return formatSince(c.LastTS), "all", c.LastTS
	}
	if !t.observed.IsZero() {
		return formatSince(t.observed), "all", time.Time{}
	}
	return "", "0", time.Time{}
}

func (t *tail) open(ctx context.Context, since, tailArg string, follow bool) (io.ReadCloser, error) {
	return t.cli.ContainerLogs(ctx, t.container.ID, container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Timestamps: true,
		Follow:     follow,
		Since:      since,
		Tail:       tailArg,
	})
}

func (t *tail) consume(ctx context.Context, stream io.ReadCloser, resumeTS time.Time) error {
	// Deduplication only applies across the resume boundary. Once a line newer
	// than the cursor arrives, the overlap is behind us and the check stops.
	checking := !resumeTS.IsZero()

	// A resuming tail is replaying history, so the live rate limiter stays off
	// until it reaches the present. Queue backpressure already bounds memory
	// during catch-up; rate limiting there would discard exactly the backlog
	// the cursor exists to recover.
	catchup := checking
	if catchup {
		t.m.Catchup.Inc()
	}
	defer func() {
		if catchup {
			t.m.Catchup.Dec()
		}
	}()

	ml := newMultilineSession(multilineConfig{
		enabled:  t.cfg.Multiline,
		maxBytes: t.cfg.MaxLineBytes,
		deliver: func(ctx context.Context, streamName string, ts time.Time, body string, truncated bool) error {
			if truncated {
				t.m.LinesTruncated.Inc()
				body += truncationMarker
			}

			hash := cursor.HashLine(body)
			if checking {
				if ts.After(resumeTS) {
					checking = false
				} else if t.cur.Seen(t.container.Name, ts, hash) {
					t.m.LinesDuplicate.Inc()
					return nil
				}
			}

			if catchup && time.Since(ts) < liveThreshold {
				catchup = false
				t.m.Catchup.Dec()
			}
			if !catchup && !t.limiter.Allow() {
				t.m.LinesDropped.WithLabelValues("rate_limit").Inc()
				return nil
			}

			return t.sink.Write(ctx, Line{
				Container: t.container,
				Timestamp: ts,
				Stream:    streamName,
				Body:      body,
				Hash:      hash,
			})
		},
	})
	defer func() { _ = ml.close() }()

	emit := func(streamName string, line []byte, truncated bool) error {
		ts, body, ok := splitTimestamp(line)
		if !ok {
			t.m.ParseErrors.Inc()
			ts = time.Now()
		} else if ts.After(t.observed) {
			// Advanced for every line read, including ones dropped below: this
			// records how far the stream was consumed, not how far it was
			// delivered. A substituted read time is deliberately excluded, since
			// resuming from it could skip past lines the daemon still holds.
			t.observed = ts
		}
		if body == "" {
			return nil
		}
		t.m.LinesRead.Inc()

		return ml.add(ctx, streamName, ts, body, truncated)
	}

	if t.container.Tty {
		return readRaw(stream, t.cfg.MaxLineBytes, emit)
	}
	return readMultiplexed(stream, t.cfg.MaxLineBytes, emit)
}

// drain performs a final non-following read of a container that has stopped.
// It is bounded so a shutdown cannot block on a large backlog.
func (t *tail) drain(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	since, tailArg, resumeTS := t.resumePosition()

	drainCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	stream, err := t.open(drainCtx, since, tailArg, false)
	if err != nil {
		if !isUnsupportedDriver(err) {
			t.log.Debug("final drain could not open log stream", "error", err)
		}
		return
	}
	defer func() { _ = stream.Close() }()

	if err := t.consume(drainCtx, stream, resumeTS); err != nil {
		t.log.Debug("final drain ended with error", "error", err)
	}
}

// isRunning reports whether the container is still alive.
//
// An inspect failure counts as "not running". In practice it means the
// container was removed, and treating it as alive would leave a tail
// reconnecting forever to something that no longer exists.
func (t *tail) isRunning(ctx context.Context) bool {
	info, err := t.cli.ContainerInspect(ctx, t.container.ID)
	if err != nil {
		t.log.Debug("container is no longer inspectable, treating it as stopped", "error", err)
		return false
	}
	return info.State != nil && info.State.Running
}

// formatSince renders a timestamp the way the daemon's ParseTimestamps expects.
// The "<seconds>.<nanoseconds>" form keeps full precision and sidesteps any
// timezone interpretation, unlike an RFC3339 string.
func formatSince(ts time.Time) string {
	return fmt.Sprintf("%d.%09d", ts.Unix(), ts.Nanosecond())
}

// isUnsupportedDriver recognizes the daemon's ErrReadLogsNotSupported. Drivers
// like syslog, fluentd, gelf and "none" cannot be read back; json-file and
// local both can.
func isUnsupportedDriver(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "does not support reading")
}
