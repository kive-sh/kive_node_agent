// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package enrich turns container metadata into ClickHouse row fields.
//
// The agent reads Docker labels directly for kive.bucket, kive.job, and
// kive.allocation. Observe's guided query filters on Job and Allocation and
// selects SourceIP from the worker address stamped on every row.
package enrich

import (
	"strings"
	"unicode/utf8"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
)

// Well-known Docker label keys.
const (
	LabelBucket     = "kive.bucket"
	LabelJob        = "kive.job"
	LabelAllocation = "kive.allocation"
)

// Options carries the per-agent values stamped onto every row.
type Options struct {
	HostName      string
	ClientAddress string
	// MaxValueLength bounds field values. Docker labels are attacker- and
	// accident-controlled, so they cannot be trusted to be short.
	MaxValueLength int
}

// Fields holds the native ClickHouse columns derived from a container.
type Fields struct {
	Bucket     string
	Job        string
	Allocation string
	Host       string
	Container  string
	SourceIP   string
}

// FieldsFor builds the typed columns written for a container.
func FieldsFor(c dockerlogs.Container, o Options) Fields {
	return Fields{
		Bucket:     o.clip(c.Labels[LabelBucket]),
		Job:        o.clip(c.Labels[LabelJob]),
		Allocation: o.clip(c.Labels[LabelAllocation]),
		Host:       o.clip(o.HostName),
		Container:  o.clip(c.Name),
		SourceIP:   o.clip(o.ClientAddress),
	}
}

// WALLabels returns only the kive labels stored in the on-disk spool.
func WALLabels(c dockerlogs.Container) map[string]string {
	labels := make(map[string]string, 3)
	for _, pair := range []struct{ k, v string }{
		{LabelBucket, c.Labels[LabelBucket]},
		{LabelJob, c.Labels[LabelJob]},
		{LabelAllocation, c.Labels[LabelAllocation]},
	} {
		if pair.v != "" {
			labels[pair.k] = pair.v
		}
	}
	return labels
}

// Identity extracts the bucket and job labels used for kive_log_errors_total.
func Identity(c dockerlogs.Container) (bucket, job string) {
	return c.Labels[LabelBucket], c.Labels[LabelJob]
}

// clip bounds a field value.
//
// Truncation copies rather than reslicing: a substring shares the original
// string's bytes, so clipping a megabyte-long label to 512 bytes would still
// hold the megabyte for as long as the row lives. It also backs off to a rune
// boundary, so a clipped value stays valid UTF-8.
func (o Options) clip(s string) string {
	if o.MaxValueLength <= 0 || len(s) <= o.MaxValueLength {
		return s
	}
	end := o.MaxValueLength
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return strings.Clone(s[:end])
}
