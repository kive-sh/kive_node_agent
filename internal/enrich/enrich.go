// Package enrich turns container metadata into ClickHouse row attributes.
//
// This is the work the otel_collector's transform/enrich processor used to do.
// The collector had to recover kive.bucket and kive.job by regex-matching the
// container id back into its parts, and then strip "-server" / "-clickhouse"
// suffixes to undo sidecar naming. The agent reads the Docker labels directly,
// so the derivation and its suffix special-cases are gone.
//
// The attribute names here are a contract with Observe, whose guided query
// selects ResourceAttributes['kive.job'] and LogAttributes['client.address']
// and filters on ResourceAttributes['kive.allocation'].
package enrich

import (
	"strings"
	"unicode/utf8"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
)

// Well-known attribute keys.
const (
	AttrContainerID   = "container.id"
	AttrContainerName = "container.name"
	AttrHostName      = "host.name"
	AttrIOStream      = "log.iostream"
	AttrClientAddress = "client.address"

	LabelBucket     = "kive.bucket"
	LabelJob        = "kive.job"
	LabelAllocation = "kive.allocation"
)

// Options carries the per-agent values stamped onto every row.
type Options struct {
	HostName string
	// ClientAddress becomes LogAttributes["client.address"], which Observe
	// displays as source_ip. The collector filled this from the OTLP peer
	// address, which was only ever the agent's own host; the agent sets it
	// directly.
	ClientAddress string
	// MaxValueLength bounds attribute values. Docker labels are attacker- and
	// accident-controlled (a compose config hash, an entire command line), so
	// they cannot be trusted to be short.
	MaxValueLength int
}

// Resource builds the ResourceAttributes map for a container.
func Resource(c dockerlogs.Container, o Options) map[string]string {
	attrs := make(map[string]string, len(c.Labels)+3)

	attrs[AttrContainerID] = o.clip(c.ResourceID())
	attrs[AttrContainerName] = o.clip(c.Name)
	if o.HostName != "" {
		attrs[AttrHostName] = o.clip(o.HostName)
	}

	// Labels are copied verbatim so kive.bucket / kive.job / kive.allocation
	// arrive exactly as Observe expects, and any other label a job sets comes
	// along for free.
	for k, v := range c.Labels {
		if k == "" || v == "" {
			continue
		}
		attrs[k] = o.clip(v)
	}
	return attrs
}

// LogAttrs builds the per-record LogAttributes map.
func LogAttrs(stream string, o Options) map[string]string {
	attrs := make(map[string]string, 2)
	if stream != "" {
		attrs[AttrIOStream] = stream
	}
	if o.ClientAddress != "" {
		attrs[AttrClientAddress] = o.clip(o.ClientAddress)
	}
	return attrs
}

// Identity extracts the bucket and job labels used for the collector-compatible
// kive_log_errors_total counter.
func Identity(c dockerlogs.Container) (bucket, job string) {
	return c.Labels[LabelBucket], c.Labels[LabelJob]
}

// clip bounds an attribute value.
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
