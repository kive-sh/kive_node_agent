//go:build integration

// Package integration exercises the schema and write path against a real
// ClickHouse.
//
// Run with a server available:
//
//	docker run -d --rm -p 8123:8123 --name ch clickhouse/clickhouse-server:24.8
//	KIVE_TEST_CLICKHOUSE_ADDR=127.0.0.1:8123 go test -tags integration ./test/integration/...
//
// The connection here is plain HTTP because a throwaway server has no
// certificates. Production is HTTPS-only; chschema.Connect owns that and its
// TLS construction is unit tested separately. What needs a real server is the
// DDL, the column verification, the insert encoding, and above all the query
// Observe actually runs.
package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/kive-sh/kive_node_agent/internal/chschema"
	"github.com/kive-sh/kive_node_agent/internal/chwriter"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

const testDatabase = "otel_agent_it"

func connect(t *testing.T) driver.Conn {
	t.Helper()

	addr := os.Getenv("KIVE_TEST_CLICKHOUSE_ADDR")
	if addr == "" {
		t.Skip("set KIVE_TEST_CLICKHOUSE_ADDR to run the ClickHouse integration tests")
	}

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:     []string{addr},
		Protocol: clickhouse.HTTP,
		Auth: clickhouse.Auth{
			Database: "default",
			Username: envOr("KIVE_TEST_CLICKHOUSE_USER", "default"),
			Password: os.Getenv("KIVE_TEST_CLICKHOUSE_PASSWORD"),
		},
		Settings: clickhouse.Settings{
			"async_insert":          1,
			"wait_for_async_insert": 1,
		},
		MaxOpenConns: 2,
		DialTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open clickhouse at %s: %v", addr, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("ping clickhouse at %s: %v", addr, err)
	}

	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// freshTable gives each test its own table and removes it afterwards.
func freshTable(t *testing.T, conn driver.Conn, name string) chschema.Config {
	t.Helper()
	cfg := chschema.Config{
		Database:     testDatabase,
		Table:        name,
		Timeout:      30 * time.Second,
		CreateSchema: true,
	}

	ctx := context.Background()
	if err := conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", testDatabase)); err != nil {
		t.Fatal(err)
	}
	if err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+cfg.QualifiedTable()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+cfg.QualifiedTable())
	})
	return cfg
}

func TestEnsureCreatesTheSchema(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_create")

	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatalf("Ensure: %v", err)
	}

	// Every agent on every worker runs the same statement at startup, so a
	// second one must be a harmless no-op rather than a conflict.
	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatalf("second Ensure should be a no-op: %v", err)
	}
}

func TestEnsureVerifiesWithoutCreating(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_verify")

	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatal(err)
	}

	// Verification still runs when DDL is managed elsewhere.
	cfg.CreateSchema = false
	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatalf("verification of a valid table failed: %v", err)
	}
}

func TestMissingTableIsReported(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_absent")
	cfg.CreateSchema = false

	err := chschema.Ensure(context.Background(), conn, cfg)
	if err == nil {
		t.Fatal("a missing table should be reported rather than discovered at the first insert")
	}
	if !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("error should explain the table is missing, got: %v", err)
	}
}

// Writing into a table that merely shares a name produces rows Observe cannot
// query, which is far harder to notice than a refusal to start.
func TestIncompatibleTableFailsClosed(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_wrong_types")

	ddl := fmt.Sprintf(`CREATE TABLE %s (
		Timestamp DateTime64(9),
		SeverityText String,
		SeverityNumber UInt8,
		ServiceName String,
		Body UInt64,
		ResourceAttributes Map(String, String),
		LogAttributes Map(String, String)
	) ENGINE = MergeTree ORDER BY Timestamp`, cfg.QualifiedTable())
	if err := conn.Exec(context.Background(), ddl); err != nil {
		t.Fatal(err)
	}

	cfg.CreateSchema = false
	err := chschema.Ensure(context.Background(), conn, cfg)
	if err == nil {
		t.Fatal("a Body column of the wrong type should fail verification")
	}
	if !strings.Contains(err.Error(), "Body") {
		t.Errorf("error should name the offending column, got: %v", err)
	}
}

// This is the regression test that matters most: rows written by the agent must
// be returned by the query kive-go already ships, with no change to kive-go.
func TestObserveGuidedQueryReturnsAgentRows(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_observe")
	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatal(err)
	}

	cursors, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}

	writer := chwriter.New(conn, chwriter.Config{
		Table:        cfg.QualifiedTable(),
		QueueSize:    64,
		BatchSize:    8,
		BatchTimeout: 50 * time.Millisecond,
		Timeout:      30 * time.Second,
		RetryMin:     10 * time.Millisecond,
		RetryMax:     100 * time.Millisecond,
		Enrich: enrich.Options{
			HostName:       "worker-1",
			ClientAddress:  "10.0.0.8",
			MaxValueLength: 512,
		},
	}, cursors, nil, metrics.New(), slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = writer.Run(ctx)
	}()

	container := dockerlogs.Container{
		ID:   "abc123",
		Name: "bkt7-postgres",
		Labels: map[string]string{
			"kive.bucket":     "bkt7",
			"kive.job":        "postgres",
			"kive.allocation": "alloc-9",
		},
	}

	base := time.Now().UTC().Add(-time.Minute)
	writes := []struct {
		body   string
		stream string
	}{
		{"[ERROR] connection refused by upstream", dockerlogs.StreamStderr},
		{"[ERROR] disk pressure detected", dockerlogs.StreamStderr},
		{"everything is fine", dockerlogs.StreamStdout},
		{"[WARN] retrying", dockerlogs.StreamStdout},
	}
	for i, w := range writes {
		line := dockerlogs.Line{
			Container: container,
			Timestamp: base.Add(time.Duration(i) * time.Second),
			Stream:    w.stream,
			Body:      w.body,
			Hash:      cursor.HashLine(w.body),
		}
		if err := writer.Write(context.Background(), line); err != nil {
			t.Fatal(err)
		}
	}

	writer.Close()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("writer did not flush")
	}

	// Verbatim from kive-go's Observe guided query, with the errors preset, the
	// job and allocation filters, and a body search all active.
	query := fmt.Sprintf(`SELECT Timestamp,
       ResourceAttributes['kive.job'] AS job,
       LogAttributes['client.address'] AS source_ip,
       Body
FROM %s
WHERE 1
  AND lowerUTF8(SeverityText) = 'error'
  AND ResourceAttributes['kive.job'] = {job:String}
  AND ResourceAttributes['kive.allocation'] = {allocation:String}
  AND positionCaseInsensitiveUTF8(Body, {search:String}) > 0
  AND Timestamp >= {from_ts:String} AND Timestamp < {to_ts:String}
ORDER BY Timestamp DESC
LIMIT 200`, cfg.QualifiedTable())

	rows, err := conn.Query(context.Background(), query,
		clickhouse.Named("job", "postgres"),
		clickhouse.Named("allocation", "alloc-9"),
		clickhouse.Named("search", "CONNECTION"), // case-insensitive on purpose
		clickhouse.Named("from_ts", base.Add(-time.Hour).Format("2006-01-02 15:04:05")),
		clickhouse.Named("to_ts", base.Add(time.Hour).Format("2006-01-02 15:04:05")),
	)
	if err != nil {
		t.Fatalf("Observe's guided query failed against agent-written rows: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type result struct {
		ts       time.Time
		job      string
		sourceIP string
		body     string
	}
	var got []result
	for rows.Next() {
		var r result
		if err := rows.Scan(&r.ts, &r.job, &r.sourceIP, &r.body); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	if len(got) != 1 {
		t.Fatalf("guided query returned %d rows, want 1 (the error line matching the search)", len(got))
	}
	if got[0].job != "postgres" {
		t.Errorf("job = %q, want postgres", got[0].job)
	}
	// source_ip used to come from the OTLP connection peer; the agent now sets
	// it directly, and it must still arrive at the same column.
	if got[0].sourceIP != "10.0.0.8" {
		t.Errorf("source_ip = %q, want 10.0.0.8", got[0].sourceIP)
	}
	if got[0].body != "[ERROR] connection refused by upstream" {
		t.Errorf("body = %q", got[0].body)
	}

	// The errors preset alone should see both error rows and neither the info
	// nor the warning one.
	var errorCount uint64
	if err := conn.QueryRow(context.Background(),
		fmt.Sprintf("SELECT count() FROM %s WHERE lowerUTF8(SeverityText) = 'error'", cfg.QualifiedTable()),
	).Scan(&errorCount); err != nil {
		t.Fatal(err)
	}
	if errorCount != 2 {
		t.Errorf("errors preset matched %d rows, want 2", errorCount)
	}

	// Cursors advance only on acknowledgement, so a committed cursor here also
	// proves the insert really landed.
	c, ok := cursors.Get("bkt7-postgres")
	if !ok {
		t.Fatal("no cursor was committed after a successful insert")
	}
	if !c.LastTS.Equal(base.Add(3 * time.Second)) {
		t.Errorf("cursor = %v, want the newest timestamp in the batch", c.LastTS)
	}
}

// Nanosecond precision has to survive the round trip, because the dedupe window
// matches timestamps for equality.
func TestTimestampPrecisionSurvivesTheRoundTrip(t *testing.T) {
	conn := connect(t)
	cfg := freshTable(t, conn, "logs_precision")
	if err := chschema.Ensure(context.Background(), conn, cfg); err != nil {
		t.Fatal(err)
	}

	cursors, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}
	writer := chwriter.New(conn, chwriter.Config{
		Table:        cfg.QualifiedTable(),
		QueueSize:    16,
		BatchSize:    4,
		BatchTimeout: 50 * time.Millisecond,
		Timeout:      30 * time.Second,
	}, cursors, nil, metrics.New(), slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = writer.Run(ctx)
	}()

	ts := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	if err := writer.Write(context.Background(), dockerlogs.Line{
		Container: dockerlogs.Container{ID: "c1", Name: "svc"},
		Timestamp: ts,
		Stream:    dockerlogs.StreamStdout,
		Body:      "precise",
	}); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	<-done

	var stored time.Time
	if err := conn.QueryRow(context.Background(),
		"SELECT Timestamp FROM "+cfg.QualifiedTable()+" WHERE Body = 'precise'").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if !stored.Equal(ts) {
		t.Fatalf("stored timestamp = %v, want %v", stored, ts)
	}
}
