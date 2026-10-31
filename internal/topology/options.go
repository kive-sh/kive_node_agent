// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"log/slog"
	"regexp"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/docker/docker/client"

	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

// Options configures the process and connection collector.
type Options struct {
	Docker     *client.Client
	Conn       driver.Conn
	Allowlist  *regexp.Regexp
	ProcRoot   string
	CgroupRoot string
	Interval   time.Duration
	Resync     time.Duration
	Timeout    time.Duration
	Database   string
	Host       string
	SourceIP   string
	MaxLabel   int
	Metrics    *metrics.Metrics
	Log        *slog.Logger
}
