package enrich

import (
	"strings"
	"testing"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
)

func testOptions() Options {
	return Options{HostName: "worker-1", ClientAddress: "10.0.0.8", MaxValueLength: 512}
}

func TestResourceCarriesObserveContract(t *testing.T) {
	c := dockerlogs.Container{
		ID:   "abc123",
		Name: "bkt7-postgres",
		Labels: map[string]string{
			LabelBucket:     "bkt7",
			LabelJob:        "postgres",
			LabelAllocation: "alloc-9",
		},
	}

	attrs := Resource(c, testOptions())

	// Observe filters on these two directly; if they move, the guided query
	// silently returns nothing.
	if attrs[LabelJob] != "postgres" {
		t.Errorf("ResourceAttributes['kive.job'] = %q, want postgres", attrs[LabelJob])
	}
	if attrs[LabelAllocation] != "alloc-9" {
		t.Errorf("ResourceAttributes['kive.allocation'] = %q, want alloc-9", attrs[LabelAllocation])
	}
	if attrs[LabelBucket] != "bkt7" {
		t.Errorf("ResourceAttributes['kive.bucket'] = %q, want bkt7", attrs[LabelBucket])
	}
	if attrs[AttrContainerID] != "/docker/bkt7-postgres" {
		t.Errorf("container.id = %q, want /docker/bkt7-postgres", attrs[AttrContainerID])
	}
	if attrs[AttrContainerName] != "bkt7-postgres" {
		t.Errorf("container.name = %q", attrs[AttrContainerName])
	}
	if attrs[AttrHostName] != "worker-1" {
		t.Errorf("host.name = %q", attrs[AttrHostName])
	}
}

// The collector derived kive.job by regex-matching the container id and then
// stripping "-server"/"-clickhouse" suffixes. Reading the label keeps the real
// job name for exactly the containers that hack used to mangle.
func TestResourcePrefersLabelsOverNameDerivation(t *testing.T) {
	c := dockerlogs.Container{
		Name: "bkt7-otel_collector-clickhouse",
		Labels: map[string]string{
			LabelBucket: "bkt7",
			LabelJob:    "otel_collector",
		},
	}
	attrs := Resource(c, testOptions())
	if attrs[LabelJob] != "otel_collector" {
		t.Fatalf("kive.job = %q, want otel_collector (the label, not the parsed name)", attrs[LabelJob])
	}
}

func TestResourceSkipsEmptyLabels(t *testing.T) {
	c := dockerlogs.Container{
		Name:   "svc",
		Labels: map[string]string{"empty.value": "", "": "empty-key", "kept": "yes"},
	}
	attrs := Resource(c, testOptions())

	if _, ok := attrs["empty.value"]; ok {
		t.Error("empty label values should be skipped rather than stored as empty strings")
	}
	if _, ok := attrs[""]; ok {
		t.Error("empty label keys should be skipped")
	}
	if attrs["kept"] != "yes" {
		t.Error("non-empty labels should be copied verbatim")
	}
}

// Docker labels can hold an entire compose config or command line, so values
// must be clipped before they reach a row.
func TestResourceTruncatesLongValues(t *testing.T) {
	long := strings.Repeat("x", 4096)
	c := dockerlogs.Container{Name: "svc", Labels: map[string]string{"big": long}}

	attrs := Resource(c, testOptions())
	if got := len(attrs["big"]); got != 512 {
		t.Fatalf("label value length = %d, want 512", got)
	}
}

func TestLogAttrs(t *testing.T) {
	for _, stream := range []string{dockerlogs.StreamStdout, dockerlogs.StreamStderr} {
		attrs := LogAttrs(stream, testOptions())
		if attrs[AttrIOStream] != stream {
			t.Errorf("log.iostream = %q, want %q", attrs[AttrIOStream], stream)
		}
		// Observe selects this as source_ip.
		if attrs[AttrClientAddress] != "10.0.0.8" {
			t.Errorf("client.address = %q, want 10.0.0.8", attrs[AttrClientAddress])
		}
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
