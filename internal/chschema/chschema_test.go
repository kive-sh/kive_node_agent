package chschema

import (
	"strings"
	"testing"
	"time"
)

func testConfig() Config {
	return Config{Database: "otel", Table: "otel_logs"}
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
	if got, want := testConfig().QualifiedTable(), "`otel`.`otel_logs`"; got != want {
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
		"`ServiceName` LowCardinality(String)",
		"`ResourceAttributes` Map(LowCardinality(String), String)",
		"`LogAttributes` Map(LowCardinality(String), String)",
	} {
		if !strings.Contains(ddl, column) {
			t.Errorf("DDL is missing %q", column)
		}
	}
}

// Reusing the exporter's exact schema is what makes an existing table, created
// by the old collector, a no-op rather than a conflict.
func TestLogsDDLMatchesTheExporterSchema(t *testing.T) {
	ddl := LogsDDL(testConfig())

	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS `otel`.`otel_logs`",
		"ENGINE = MergeTree",
		"PARTITION BY toDate(Timestamp)",
		"ORDER BY (toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp)",
		"index_granularity = 8192",
		"ttl_only_drop_parts = 1",
		"`TraceId` String",
		"`SpanId` String",
		"`ScopeName` String",
		"`EventName` String",
	} {
		if !strings.Contains(ddl, fragment) {
			t.Errorf("DDL is missing %q", fragment)
		}
	}
}

// Full-text indexes are still experimental, so the bloom filter variant is the
// one that works on a stock server.
func TestLogsDDLUsesNonExperimentalIndexes(t *testing.T) {
	ddl := LogsDDL(testConfig())

	for _, index := range []string{
		"INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01)",
		"INDEX idx_log_attr_value mapValues(LogAttributes) TYPE bloom_filter(0.01)",
		"INDEX idx_lower_body lower(Body) TYPE tokenbf_v1(32768, 3, 0)",
	} {
		if !strings.Contains(ddl, index) {
			t.Errorf("DDL is missing %q", index)
		}
	}
	if strings.Contains(ddl, "tokenizer") {
		t.Error("DDL should not use the experimental text index type")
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

// Verification exists to fail closed. Writing into a table that merely shares a
// name produces rows Observe cannot query, which is far harder to notice.
func TestRequiredColumnAcceptance(t *testing.T) {
	accept := make(map[string]func(string) bool)
	for _, c := range requiredColumns() {
		accept[c.name] = c.accept
	}

	good := map[string][]string{
		"Timestamp":          {"DateTime64(9)", "DateTime64(9, 'UTC')", "DateTime64(3)"},
		"SeverityText":       {"String", "LowCardinality(String)"},
		"SeverityNumber":     {"UInt8", "UInt16"},
		"ServiceName":        {"String", "LowCardinality(String)"},
		"Body":               {"String", "LowCardinality(String)"},
		"ResourceAttributes": {"Map(LowCardinality(String), String)", "Map(String, String)"},
		"LogAttributes":      {"Map(LowCardinality(String), String)"},
	}
	for name, types := range good {
		for _, typ := range types {
			if !accept[name](typ) {
				t.Errorf("%s should accept %s", name, typ)
			}
		}
	}

	bad := map[string][]string{
		"Timestamp":          {"DateTime", "String", "UInt64"},
		"SeverityNumber":     {"String", "Int8"},
		"Body":               {"UInt64", "Map(String, String)"},
		"ResourceAttributes": {"String", "Array(String)"},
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
		"ServiceName", "Body", "ResourceAttributes", "LogAttributes",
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
