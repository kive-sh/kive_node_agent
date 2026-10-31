// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package chschema

import (
	"strings"
	"testing"
	"time"
)

func testConfig() Config {
	return Config{Database: "kive", Table: "logs"}
}

// Binding the session to the target database deadlocks the bootstrap: on a
// fresh ClickHouse the agent cannot connect to create the database it is
// connecting to. Every statement names its database explicitly instead.
func TestConnectionIsNotBoundToTheTargetDatabase(t *testing.T) {
	cfg := testConfig()
	cfg.User = "default"
	opts, err := buildOptions(cfg)
	if err != nil {
		t.Fatalf("buildOptions: %v", err)
	}
	if opts.Auth.Database != "" {
		t.Errorf("connection is bound to database %q; a fresh server would reject the ping "+
			"with UNKNOWN_DATABASE before the schema could be created", opts.Auth.Database)
	}
	if opts.Auth.Username != "default" {
		t.Errorf("Auth.Username = %q, want default", opts.Auth.Username)
	}
}

func TestQualifiedTableIsQuoted(t *testing.T) {
	if got, want := testConfig().QualifiedTable(), "`kive`.`logs`"; got != want {
		t.Fatalf("QualifiedTable = %s, want %s", got, want)
	}
}

// Observe's guided query selects these columns by name. If the DDL drifts, the
// UI silently returns nothing.
func TestLogsDDLCarriesTheObserveContract(t *testing.T) {
	ddl := LogsDDL(testConfig())

	for _, column := range []string{
		"`Timestamp` DateTime64(9)",
		"`Body` String",
		"`SeverityText` LowCardinality(String)",
		"`SeverityNumber` UInt8",
		"`Bucket` LowCardinality(String)",
		"`Job` LowCardinality(String)",
		"`Allocation` LowCardinality(String)",
		"`Host` LowCardinality(String)",
		"`Container` LowCardinality(String)",
		"`SourceIP` LowCardinality(String)",
		"`Stream` LowCardinality(String)",
	} {
		if !strings.Contains(ddl, column) {
			t.Errorf("DDL is missing %q", column)
		}
	}
}

func TestLogsDDLUsesNativeMergeTreeLayout(t *testing.T) {
	ddl := LogsDDL(testConfig())

	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS `kive`.`logs`",
		"ENGINE = MergeTree",
		"PARTITION BY toDate(Timestamp)",
		"ORDER BY (Allocation, Job, Timestamp)",
		"index_granularity = 8192",
		"ttl_only_drop_parts = 1",
	} {
		if !strings.Contains(ddl, fragment) {
			t.Errorf("DDL is missing %q", fragment)
		}
	}

	// No OTel exporter baggage.
	for _, absent := range []string{
		"`TraceId`",
		"`SpanId`",
		"`ServiceName`",
		"`ResourceAttributes`",
		"`LogAttributes`",
		"INDEX idx_",
		"tokenbf_v1",
	} {
		if strings.Contains(ddl, absent) {
			t.Errorf("DDL should not contain %q", absent)
		}
	}
}

func TestLogsDDLTTL(t *testing.T) {
	if strings.Contains(LogsDDL(testConfig()), "TTL ") {
		t.Error("no TTL clause should be rendered when none is configured")
	}

	cfg := testConfig()
	cfg.TTL = 168 * time.Hour
	ddl := LogsDDL(cfg)
	if !strings.Contains(ddl, "TTL toDateTime(Timestamp) + toIntervalSecond(604800)") {
		t.Fatalf("TTL clause missing or wrong:\n%s", ddl)
	}
}

func TestLogsDDLHonoursCustomNames(t *testing.T) {
	cfg := Config{Database: "logs_db", Table: "app_logs"}
	if !strings.Contains(LogsDDL(cfg), "CREATE TABLE IF NOT EXISTS `logs_db`.`app_logs`") {
		t.Fatal("custom database and table names should be honoured")
	}
}

func TestTopologyDDLCarriesProcessAndConnectionColumns(t *testing.T) {
	cfg := testConfig()
	cfg.TTL = time.Hour
	procs := ProcessesDDL(cfg)
	conns := ConnectionsDDL(cfg)
	for _, column := range []string{
		"`Timestamp` DateTime64(9)",
		"`Bucket` LowCardinality(String)",
		"`Container` LowCardinality(String)",
		"`CgroupID` UInt64",
		"`PID` UInt32",
		"`PPID` UInt32",
		"`Comm` LowCardinality(String)",
		"CREATE TABLE IF NOT EXISTS `kive`.`processes`",
		"TTL toDateTime(Timestamp) + toIntervalSecond(3600)",
	} {
		if !strings.Contains(procs, column) {
			t.Errorf("processes DDL is missing %q", column)
		}
	}
	for _, column := range []string{
		"CREATE TABLE IF NOT EXISTS `kive`.`connections`",
		"`SrcPID` UInt32",
		"`DstPID` UInt32",
		"`SrcIP` String",
		"`DstPort` UInt16",
		"`Proto` LowCardinality(String)",
		"`Host` LowCardinality(String)",
	} {
		if !strings.Contains(conns, column) {
			t.Errorf("connections DDL is missing %q", column)
		}
	}
}

// Verification exists to fail closed. Writing into a table that merely shares a
// name produces rows Observe cannot query, which is far harder to notice.
func TestRequiredColumnAcceptance(t *testing.T) {
	accept := make(map[string]func(string) bool)
	for _, c := range requiredColumns() {
		accept[c.name] = c.accept
	}

	good := map[string][]string{
		"Timestamp":      {"DateTime64(9)", "DateTime64(9, 'UTC')", "DateTime64(3)"},
		"SeverityText":   {"String", "LowCardinality(String)"},
		"SeverityNumber": {"UInt8", "UInt16"},
		"Bucket":         {"String", "LowCardinality(String)"},
		"Job":            {"String", "LowCardinality(String)"},
		"Allocation":     {"String", "LowCardinality(String)"},
		"Host":           {"String", "LowCardinality(String)"},
		"Container":      {"String", "LowCardinality(String)"},
		"SourceIP":       {"String", "LowCardinality(String)"},
		"Stream":         {"String", "LowCardinality(String)"},
		"Body":           {"String", "LowCardinality(String)"},
	}
	for name, types := range good {
		for _, typ := range types {
			if !accept[name](typ) {
				t.Errorf("%s should accept %s", name, typ)
			}
		}
	}

	bad := map[string][]string{
		"Timestamp":      {"DateTime", "String", "UInt64"},
		"SeverityNumber": {"String", "Int8"},
		"Body":           {"UInt64", "Map(String, String)"},
		"Job":            {"Array(String)"},
	}
	for name, types := range bad {
		for _, typ := range types {
			if accept[name](typ) {
				t.Errorf("%s must reject %s", name, typ)
			}
		}
	}
}

func TestRequiredColumnsCoverTheInsertList(t *testing.T) {
	// These are exactly the columns chwriter appends, in order.
	want := []string{
		"Timestamp", "SeverityText", "SeverityNumber",
		"Bucket", "Job", "Allocation", "Host", "Container",
		"SourceIP", "Stream", "Body",
	}
	got := make(map[string]bool)
	for _, c := range requiredColumns() {
		got[c.name] = true
	}
	for _, name := range want {
		if !got[name] {
			t.Errorf("verification does not check %s, which the agent writes", name)
		}
	}
	if len(got) != len(want) {
		t.Errorf("verification checks %d columns, want %d", len(got), len(want))
	}
}

func TestBuildTLSInsecureSkipsVerification(t *testing.T) {
	cfg := Config{InsecureSkipVerify: true}
	tlsCfg, err := buildTLS(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !tlsCfg.InsecureSkipVerify {
		t.Error("the development escape hatch should disable verification")
	}
}

func TestBuildTLSRejectsAnUnusableCA(t *testing.T) {
	// A file that exists but holds no certificate is a misconfiguration worth
	// reporting, not one to silently fall back from.
	_, err := buildTLS(Config{CAFile: "chschema_test.go"})
	if err == nil {
		t.Fatal("a CA file with no certificate should be rejected")
	}
}

// kive issues certificates with IP SANs and the agent connects by worker IP, so
// ServerName must stay unset for Go to verify against the address.
func TestBuildTLSLeavesServerNameUnset(t *testing.T) {
	tlsCfg, err := buildTLS(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if tlsCfg.ServerName != "" {
		t.Fatalf("ServerName = %q, want empty so verification uses the IP SAN", tlsCfg.ServerName)
	}
	if tlsCfg.MinVersion != 0x0303 {
		t.Errorf("MinVersion = %x, want TLS 1.2", tlsCfg.MinVersion)
	}
}
