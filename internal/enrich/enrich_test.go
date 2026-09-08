// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package enrich

import (
	"strings"
	"testing"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
)

func testOptions() Options {
	return Options{HostName: "worker-1", ClientAddress: "10.0.0.8", MaxValueLength: 512}
}

func TestFieldsForCarriesObserveContract(t *testing.T) {
	c := dockerlogs.Container{
		ID:   "abc123",
		Name: "bkt7-postgres",
		Labels: map[string]string{
			LabelBucket:     "bkt7",
			LabelJob:        "postgres",
			LabelAllocation: "alloc-9",
		},
	}

	fields := FieldsFor(c, testOptions())

	if fields.Job != "postgres" {
		t.Errorf("Job = %q, want postgres", fields.Job)
	}
	if fields.Allocation != "alloc-9" {
		t.Errorf("Allocation = %q, want alloc-9", fields.Allocation)
	}
	if fields.Bucket != "bkt7" {
		t.Errorf("Bucket = %q, want bkt7", fields.Bucket)
	}
	if fields.Container != "bkt7-postgres" {
		t.Errorf("Container = %q, want bkt7-postgres", fields.Container)
	}
	if fields.Host != "worker-1" {
		t.Errorf("Host = %q", fields.Host)
	}
	if fields.SourceIP != "10.0.0.8" {
		t.Errorf("SourceIP = %q, want 10.0.0.8", fields.SourceIP)
	}
}

func TestFieldsForUsesLabelsDirectly(t *testing.T) {
	c := dockerlogs.Container{
		Name: "bkt7-otel_collector-clickhouse",
		Labels: map[string]string{
			LabelBucket: "bkt7",
			LabelJob:    "otel_collector",
		},
	}
	fields := FieldsFor(c, testOptions())
	if fields.Job != "otel_collector" {
		t.Fatalf("Job = %q, want otel_collector (the label, not the parsed name)", fields.Job)
	}
}

func TestFieldsForTruncatesLongValues(t *testing.T) {
	long := strings.Repeat("x", 4096)
	c := dockerlogs.Container{Name: "svc", Labels: map[string]string{LabelJob: long}}

	fields := FieldsFor(c, testOptions())
	if got := len(fields.Job); got != 512 {
		t.Fatalf("Job length = %d, want 512", got)
	}
}

func TestWALLabelsKeepsOnlyKiveLabels(t *testing.T) {
	c := dockerlogs.Container{
		Name: "svc",
		Labels: map[string]string{
			LabelBucket:     "bkt7",
			LabelJob:        "postgres",
			LabelAllocation: "alloc-9",
			"com.example":   "ignored",
			LabelJob + ".x": "",
		},
	}
	labels := WALLabels(c)
	if len(labels) != 3 {
		t.Fatalf("WALLabels = %v, want three kive labels", labels)
	}
	if labels[LabelJob] != "postgres" {
		t.Errorf("kive.job = %q", labels[LabelJob])
	}
	if _, ok := labels["com.example"]; ok {
		t.Error("non-kive labels should not be spooled")
	}
}

func TestIdentity(t *testing.T) {
	c := dockerlogs.Container{Labels: map[string]string{LabelBucket: "b1", LabelJob: "j1"}}
	bucket, job := Identity(c)
	if bucket != "b1" || job != "j1" {
		t.Fatalf("Identity() = (%q, %q), want (b1, j1)", bucket, job)
	}

	bucket, job = Identity(dockerlogs.Container{})
	if bucket != "" || job != "" {
		t.Fatalf("Identity() on an unlabelled container = (%q, %q), want empty", bucket, job)
	}
}
