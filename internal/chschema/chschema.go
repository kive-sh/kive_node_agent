// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package chschema owns the ClickHouse connection and the kive logs table.
//
// The agent creates and verifies a native `kive.logs` schema with typed
// columns for the fields Observe queries, rather than the OTel exporter's
// Map-based layout.
package chschema

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Config describes the ClickHouse target.
type Config struct {
	Addr     string
	Database string
	Table    string
	User     string
	Password string

	CAFile             string
	CertFile           string
	KeyFile            string
	InsecureSkipVerify bool

	Timeout      time.Duration
	CreateSchema bool
	TTL          time.Duration
}

// QualifiedTable renders the backtick-quoted table reference. Identifiers are
// validated during config parsing, which is what makes this safe to
// interpolate: ClickHouse has no bind syntax for identifiers.
func (c Config) QualifiedTable() string {
	return fmt.Sprintf("`%s`.`%s`", c.Database, c.Table)
}

// Connect opens a pooled connection over ClickHouse's HTTP interface.
//
// HTTP rather than the native protocol is deliberate. The kive ClickHouse
// exposes HTTPS only; native TCP, plain HTTP, MySQL, and PostgreSQL ports are
// all disabled in its composable-protocols config.
func Connect(ctx context.Context, cfg Config) (driver.Conn, error) {
	opts, err := buildOptions(cfg)
	if err != nil {
		return nil, err
	}

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open %s: %w", cfg.Addr, err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	if err := conn.Ping(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("clickhouse: ping %s: %w", cfg.Addr, err)
	}
	return conn, nil
}

func buildOptions(cfg Config) (*clickhouse.Options, error) {
	tlsConfig, err := buildTLS(cfg)
	if err != nil {
		return nil, err
	}

	return &clickhouse.Options{
		Addr:     []string{cfg.Addr},
		Protocol: clickhouse.HTTP,
		TLS:      tlsConfig,
		Auth: clickhouse.Auth{
			// Deliberately not bound to cfg.Database. The agent creates that
			// database, so binding the session to it makes the connection fail
			// with UNKNOWN_DATABASE on a fresh ClickHouse before Ensure ever
			// gets to run. Nothing needs the binding: every statement the agent
			// issues names the database explicitly, via QualifiedTable or an
			// explicit filter on system.columns.
			Username: cfg.User,
			Password: cfg.Password,
		},
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
		Settings: clickhouse.Settings{
			// One agent per worker means many small concurrent writers, which
			// would otherwise produce far too many parts. Server-side batching
			// absorbs that; waiting for the flush keeps the acknowledgement
			// durable enough to advance a cursor against.
			"async_insert":          1,
			"wait_for_async_insert": 1,
		},
		DialTimeout: 5 * time.Second,
		// The server caps max_concurrent_insert_queries at 8 across all
		// clients, so a single node agent stays modest.
		MaxOpenConns:    2,
		MaxIdleConns:    1,
		ConnMaxLifetime: 10 * time.Minute,
	}, nil
}

func buildTLS(cfg Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.InsecureSkipVerify {
		tlsCfg.InsecureSkipVerify = true
	} else {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if cfg.CAFile != "" {
			pem, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("clickhouse: read CA %s: %w", cfg.CAFile, err)
			}
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("clickhouse: CA %s contains no usable certificate", cfg.CAFile)
			}
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: load client cert %s: %w", cfg.CertFile, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	// ServerName is intentionally left unset. kive issues certificates with IP
	// SANs and the agent connects by worker IP, so Go verifies against the IP.
	return tlsCfg, nil
}

// Ensure creates the database and table when asked, then verifies that the
// columns the agent writes actually exist with usable types.
//
// Verification runs even with CreateSchema disabled. Inserting into a table
// that merely happens to share a name is far worse than refusing to start.
func Ensure(ctx context.Context, conn driver.Conn, cfg Config) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	if cfg.CreateSchema {
		createDB := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", cfg.Database)
		if err := conn.Exec(ctx, createDB); err != nil {
			return fmt.Errorf("clickhouse: create database %s: %w", cfg.Database, err)
		}
		// Every agent on every worker runs this. IF NOT EXISTS makes it
		// race-safe, so no leader election is needed.
		if err := conn.Exec(ctx, LogsDDL(cfg)); err != nil {
			return fmt.Errorf("clickhouse: create table %s: %w", cfg.QualifiedTable(), err)
		}
	}
	return verify(ctx, conn, cfg)
}

// LogsDDL renders the logs table definition.
//
// The ORDER BY keys match Observe's guided query: a time window plus filters
// on Allocation and Job. LowCardinality keeps the sort key compact.
func LogsDDL(cfg Config) string {
	var ttl string
	if cfg.TTL > 0 {
		ttl = fmt.Sprintf("\nTTL toDateTime(Timestamp) + toIntervalSecond(%d)", int64(cfg.TTL.Seconds()))
	}

	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
	`+"`Timestamp`"+` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
	`+"`SeverityText`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`SeverityNumber`"+` UInt8,
	`+"`Bucket`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Job`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Allocation`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Host`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Container`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`SourceIP`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Stream`"+` LowCardinality(String) CODEC(ZSTD(1)),
	`+"`Body`"+` String CODEC(ZSTD(1))
) ENGINE = MergeTree
PARTITION BY toDate(Timestamp)
ORDER BY (Allocation, Job, Timestamp)%s
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1`, cfg.QualifiedTable(), ttl)
}

// requiredColumn describes a column the agent writes and what types are usable.
type requiredColumn struct {
	name   string
	accept func(string) bool
	expect string
}

func requiredColumns() []requiredColumn {
	isDateTime64 := func(t string) bool { return strings.HasPrefix(t, "DateTime64") }
	isString := func(t string) bool { return t == "String" || t == "LowCardinality(String)" }
	isUint := func(t string) bool { return strings.HasPrefix(t, "UInt") }
	return []requiredColumn{
		{"Timestamp", isDateTime64, "DateTime64"},
		{"SeverityText", isString, "String or LowCardinality(String)"},
		{"SeverityNumber", isUint, "UInt8"},
		{"Bucket", isString, "String or LowCardinality(String)"},
		{"Job", isString, "String or LowCardinality(String)"},
		{"Allocation", isString, "String or LowCardinality(String)"},
		{"Host", isString, "String or LowCardinality(String)"},
		{"Container", isString, "String or LowCardinality(String)"},
		{"SourceIP", isString, "String or LowCardinality(String)"},
		{"Stream", isString, "String or LowCardinality(String)"},
		{"Body", isString, "String"},
	}
}

func verify(ctx context.Context, conn driver.Conn, cfg Config) error {
	rows, err := conn.Query(ctx,
		"SELECT name, type FROM system.columns WHERE database = ? AND table = ?",
		cfg.Database, cfg.Table)
	if err != nil {
		return fmt.Errorf("clickhouse: inspect %s: %w", cfg.QualifiedTable(), err)
	}
	defer func() { _ = rows.Close() }()

	actual := make(map[string]string)
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return fmt.Errorf("clickhouse: read column metadata: %w", err)
		}
		actual[name] = typ
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("clickhouse: read column metadata: %w", err)
	}
	if len(actual) == 0 {
		return fmt.Errorf("clickhouse: table %s does not exist (run with --clickhouse-create-schema)", cfg.QualifiedTable())
	}

	var problems []string
	for _, col := range requiredColumns() {
		typ, ok := actual[col.name]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s is missing (want %s)", col.name, col.expect))
			continue
		}
		if !col.accept(typ) {
			problems = append(problems, fmt.Sprintf("%s is %s (want %s)", col.name, typ, col.expect))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("clickhouse: table %s is not compatible: %s",
			cfg.QualifiedTable(), strings.Join(problems, "; "))
	}
	return nil
}
