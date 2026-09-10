// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package dockerlogs discovers containers and streams their logs.
//
// Everything is read through the Docker Engine API rather than by tailing log
// files. That choice matters: file tailing only works for the json-file driver,
// while the API also serves the `local` driver that the kive observability jobs
// use for themselves.
package dockerlogs

import (
	"bytes"
	"context"
	"regexp"
	"time"
	"unsafe"
)

// Container is the minimal metadata retained per tailed container. Inspect
// responses are deliberately not kept: at a few hundred containers the JSON
// would dwarf everything else the agent holds.
type Container struct {
	ID      string
	Name    string
	Labels  map[string]string
	Tty     bool
	Started time.Time
}

// ResourceID is the identifier matched by --container-allowlist.
//
// kive job templates use patterns like `^/docker/<bucket_id>-`, so the
// `/docker/` prefix is kept for allowlist matching even though the ClickHouse
// Container column stores the bare name.
func (c Container) ResourceID() string { return "/docker/" + c.Name }

// Line is one log line handed to the sink.
type Line struct {
	Container Container
	Timestamp time.Time
	Stream    string
	Body      string
	// Hash fingerprints Body for the resume dedupe window.
	Hash uint64
}

// Sink consumes log lines. Write is expected to block when its queue is full:
// backpressure is how the agent stays inside its memory budget without
// discarding data.
type Sink interface {
	Write(ctx context.Context, line Line) error
}

// Config controls discovery and reading.
type Config struct {
	// Allowlist matches against ResourceID (/docker/<name>). Nil matches all.
	Allowlist      *regexp.Regexp
	MaxTails       int
	ResyncInterval time.Duration
	MaxLineBytes   int
	LogPerSecond   int
	LogBurst       int
	// MaxLabelLength bounds each Docker label value a tail retains. Zero keeps
	// them whole.
	MaxLabelLength int
	// Multiline joins stack traces and other wrapped records into one Body.
	Multiline bool
}

// truncationMarker is appended to a line clipped at MaxLineBytes so the
// consumer can tell truncation from a genuinely short line.
const truncationMarker = "…[truncated]"

// liveThreshold decides when a resuming tail has caught up with the present.
// Rate limiting stays off until then, so a restart backlog is never discarded
// merely for arriving quickly.
const liveThreshold = 5 * time.Second

// splitTimestamp separates Docker's RFC3339Nano prefix from the log body.
//
// A line that fails to parse is never discarded: the whole text becomes the
// body and the caller substitutes read time, because an odd timestamp is a much
// smaller problem than a missing log line.
func splitTimestamp(line []byte) (time.Time, string, bool) {
	i := bytes.IndexByte(line, ' ')
	if i <= 0 {
		return time.Time{}, string(line), false
	}
	ts, err := time.Parse(time.RFC3339Nano, bytesToString(line[:i]))
	if err != nil {
		return time.Time{}, string(line), false
	}
	return ts, string(line[i+1:]), true
}

func bytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}
