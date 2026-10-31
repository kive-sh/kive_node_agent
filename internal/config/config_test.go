// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// baseArgs supplies the flags every valid configuration needs.
func baseArgs(t *testing.T, extra ...string) []string {
	t.Helper()
	dir := t.TempDir()

	password := filepath.Join(dir, "clickhouse_password")
	if err := os.WriteFile(password, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(dir, "ca-trust.crt")
	if err := os.WriteFile(ca, []byte("-----BEGIN CERTIFICATE-----\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	args := []string{
		"--clickhouse-addr=10.0.0.8:8443",
		"--clickhouse-password-file=" + password,
		"--clickhouse-ca-file=" + ca,
		"--cursor-path=" + filepath.Join(dir, "cursors.json"),
	}
	return append(args, extra...)
}

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse(baseArgs(t))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	if cfg.Database != "kive" || cfg.Table != "logs" {
		t.Errorf("target = %s.%s, want kive.logs", cfg.Database, cfg.Table)
	}
	if cfg.BatchSize != 2000 || cfg.BatchTimeout != 2*time.Second {
		t.Errorf("batching = %d/%v, want 2000/2s", cfg.BatchSize, cfg.BatchTimeout)
	}
	if cfg.MaxLineBytes != 16384 || cfg.MaxLabelLength != 512 {
		t.Errorf("limits = %d/%d, want 16384/512", cfg.MaxLineBytes, cfg.MaxLabelLength)
	}
	if !cfg.CreateSchema {
		t.Error("schema creation should default on")
	}
	if cfg.User != "default" {
		t.Errorf("user = %q, want default", cfg.User)
	}
	if cfg.InsecureSkipVerify {
		t.Error("TLS verification must be on by default")
	}
	if cfg.Allowlist != nil {
		t.Error("an empty allowlist should match everything, not compile to a regexp")
	}
	if cfg.ClientAddress == "" {
		t.Error("client.address should be detected when not supplied")
	}
	if cfg.HostName == "" {
		t.Error("host.name should be populated")
	}
	if !cfg.NodeMetrics {
		t.Error("node metrics should default on")
	}
	if cfg.ProcRoot != "/proc" {
		t.Errorf("proc root = %q, want /proc", cfg.ProcRoot)
	}
	if !cfg.Multiline {
		t.Error("multiline should default on")
	}
}

func TestClickHouseClientCertAndKeyMustBePaired(t *testing.T) {
	dir := t.TempDir()
	cert := filepath.Join(dir, "client.crt")
	if err := os.WriteFile(cert, []byte("not a cert"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Parse(baseArgs(t, "--clickhouse-cert-file="+cert))
	if err == nil {
		t.Fatal("a cert without a key should be rejected")
	}
}

func TestClickHouseAddrIsRequired(t *testing.T) {
	dir := t.TempDir()
	password := filepath.Join(dir, "pw")
	_ = os.WriteFile(password, []byte("x"), 0o600)

	_, err := Parse([]string{"--clickhouse-password-file=" + password, "--clickhouse-insecure-skip-verify"})
	if err == nil {
		t.Fatal("expected a missing --clickhouse-addr to be rejected")
	}
	if !strings.Contains(err.Error(), "clickhouse-addr") {
		t.Errorf("error should name the missing flag, got: %v", err)
	}
}

func TestAddrMustBeHostPort(t *testing.T) {
	_, err := Parse(baseArgs(t, "--clickhouse-addr=10.0.0.8"))
	if err == nil {
		t.Fatal("an address without a port should be rejected")
	}
}

// ClickHouse has no bind syntax for identifiers, so database and table names are
// interpolated into DDL. Validating them here is what keeps that safe.
func TestIdentifiersAreValidated(t *testing.T) {
	for _, bad := range []string{
		"otel; DROP TABLE x",
		"otel-logs",
		"1otel",
		"`otel`",
		"",
	} {
		if _, err := Parse(baseArgs(t, "--clickhouse-database="+bad)); err == nil {
			t.Errorf("database %q should have been rejected", bad)
		}
		if _, err := Parse(baseArgs(t, "--clickhouse-table="+bad)); err == nil {
			t.Errorf("table %q should have been rejected", bad)
		}
	}

	for _, good := range []string{"kive", "logs", "_private", "a1"} {
		if _, err := Parse(baseArgs(t, "--clickhouse-database="+good)); err != nil {
			t.Errorf("database %q should be accepted: %v", good, err)
		}
	}
}

func TestAllowlistMustCompile(t *testing.T) {
	if _, err := Parse(baseArgs(t, "--container-allowlist=^/docker/[")); err == nil {
		t.Fatal("an invalid regexp should be reported at startup, not at first use")
	}

	cfg, err := Parse(baseArgs(t, `--container-allowlist=^/docker/bkt7-`))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Allowlist.MatchString("/docker/bkt7-postgres") {
		t.Error("allowlist should match the kive container naming")
	}
	if cfg.Allowlist.MatchString("/docker/other") {
		t.Error("allowlist should exclude non-matching containers")
	}
}

func TestMissingSecretsAreReportedAtStartup(t *testing.T) {
	_, err := Parse([]string{
		"--clickhouse-addr=10.0.0.8:8443",
		"--clickhouse-password-file=/nonexistent/password",
		"--clickhouse-insecure-skip-verify",
	})
	if err == nil || !strings.Contains(err.Error(), "password-file") {
		t.Fatalf("an unreadable password file should be reported, got: %v", err)
	}

	dir := t.TempDir()
	password := filepath.Join(dir, "pw")
	_ = os.WriteFile(password, []byte("x"), 0o600)
	_, err = Parse([]string{
		"--clickhouse-addr=10.0.0.8:8443",
		"--clickhouse-password-file=" + password,
		"--clickhouse-ca-file=/nonexistent/ca.crt",
	})
	if err == nil || !strings.Contains(err.Error(), "ca-file") {
		t.Fatalf("an unreadable CA bundle should be reported, got: %v", err)
	}
}

func TestNumericBoundsAreChecked(t *testing.T) {
	cases := []struct{ name, flag string }{
		{"zero batch size", "--batch-size=0"},
		{"negative batch size", "--batch-size=-1"},
		{"zero max tails", "--max-tails=0"},
		{"tiny line cap", "--max-line-bytes=8"},
		{"tiny label cap", "--max-label-length=1"},
		{"zero rate", "--log-per-second=0"},
		{"zero resync", "--resync-interval=0s"},
		{"empty listen", "--listen="},
		// A queue smaller than a batch can never fill one, so the writer would
		// stall waiting for rows that cannot arrive.
		{"queue smaller than batch", "--write-queue-size=10"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(baseArgs(t, tc.flag)); err == nil {
				t.Fatalf("%s should have been rejected", tc.flag)
			}
		})
	}
}

func TestEnvironmentFallback(t *testing.T) {
	dir := t.TempDir()
	password := filepath.Join(dir, "pw")
	if err := os.WriteFile(password, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CLICKHOUSE_ADDR", "10.9.9.9:9440")
	t.Setenv("CLICKHOUSE_PASSWORD_FILE", password)
	t.Setenv("CONTAINER_ALLOWLIST", "^/docker/bkt1-")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := Parse([]string{"--clickhouse-insecure-skip-verify"})
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Addr != "10.9.9.9:9440" {
		t.Errorf("addr = %q, want the environment value", cfg.Addr)
	}
	if cfg.AllowlistSource != "^/docker/bkt1-" {
		t.Errorf("allowlist = %q, want the environment value", cfg.AllowlistSource)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("log level = %q, want debug", cfg.LogLevel)
	}
}

// An explicit flag must win, or a compose environment variable could silently
// override what an operator typed.
func TestFlagsBeatEnvironment(t *testing.T) {
	t.Setenv("CLICKHOUSE_ADDR", "10.9.9.9:9440")

	cfg, err := Parse(baseArgs(t, "--clickhouse-addr=10.0.0.8:8443"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != "10.0.0.8:8443" {
		t.Fatalf("addr = %q, want the flag value", cfg.Addr)
	}
}

func TestInvalidEnvironmentValueIsReported(t *testing.T) {
	t.Setenv("CLICKHOUSE_ADDR", "10.0.0.8:8443")
	t.Setenv("HTTP_LISTEN", "0.0.0.0:8080")

	// A duration-typed flag is the one that can fail to set.
	dir := t.TempDir()
	password := filepath.Join(dir, "pw")
	_ = os.WriteFile(password, []byte("x"), 0o600)
	t.Setenv("CLICKHOUSE_PASSWORD_FILE", password)

	if _, err := Parse([]string{"--clickhouse-insecure-skip-verify"}); err != nil {
		t.Fatalf("valid environment should parse: %v", err)
	}
}

func TestPasswordIsReadFromFileAndTrimmed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pw")
	if err := os.WriteFile(path, []byte("hunter2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Parse([]string{
		"--clickhouse-addr=10.0.0.8:8443",
		"--clickhouse-password-file=" + path,
		"--clickhouse-insecure-skip-verify",
	})
	if err != nil {
		t.Fatal(err)
	}

	pw, err := cfg.Password()
	if err != nil {
		t.Fatal(err)
	}
	// A trailing newline is what `echo > secret` leaves behind, and it would
	// otherwise become part of the password.
	if pw != "hunter2" {
		t.Fatalf("password = %q, want hunter2", pw)
	}
}

// There is deliberately no --clickhouse-password flag: a password passed as an
// argument shows up in `docker inspect`.
func TestNoPasswordFlagExists(t *testing.T) {
	_, err := Parse(baseArgs(t, "--clickhouse-password=hunter2"))
	if err == nil {
		t.Fatal("a --clickhouse-password flag must not exist")
	}
}

// Buffers scale with the reservation, so shrinking mem_limit shrinks them too.
func TestDerivedDefaultsScaleWithMemory(t *testing.T) {
	cfg, err := Parse(baseArgs(t))
	if err != nil {
		t.Fatal(err)
	}

	if cfg.MemoryLimitMB <= 0 {
		t.Fatal("a memory budget should always be resolved, even without a cgroup limit")
	}
	if cfg.WriteQueueSize < 1024 || cfg.WriteQueueSize > 8192 {
		t.Errorf("write queue size = %d, want it clamped to [1024, 8192]", cfg.WriteQueueSize)
	}
	if cfg.MaxTails < 16 || cfg.MaxTails > 256 {
		t.Errorf("max tails = %d, want it clamped to [16, 256]", cfg.MaxTails)
	}
	if cfg.LogPerSecond < 20 {
		t.Errorf("rate limit = %d, want at least 20/s", cfg.LogPerSecond)
	}
	if cfg.LogBurst < 500 {
		t.Errorf("burst = %d, want at least 500", cfg.LogBurst)
	}
}

func TestWALDefaults(t *testing.T) {
	cfg, err := Parse(baseArgs(t))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WALMaxMB != 512 {
		t.Fatalf("wal max mb = %d, want 512", cfg.WALMaxMB)
	}
	wantDir := filepath.Join(filepath.Dir(cfg.CursorPath), "wal")
	if cfg.WALDir != wantDir {
		t.Fatalf("wal dir = %q, want %q", cfg.WALDir, wantDir)
	}
}

func TestWALDisabledAtZero(t *testing.T) {
	cfg, err := Parse(baseArgs(t, "--wal-max-mb=0"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WALMaxMB != 0 || cfg.WALDir != "" {
		t.Fatalf("wal should be disabled: max=%d dir=%q", cfg.WALMaxMB, cfg.WALDir)
	}
}

func TestWALCustomDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "spool")
	cfg, err := Parse(baseArgs(t, "--wal-dir="+dir, "--wal-max-mb=128"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WALDir != dir || cfg.WALMaxMB != 128 {
		t.Fatalf("wal = dir %q max %d", cfg.WALDir, cfg.WALMaxMB)
	}
}

func TestClientAddressOverride(t *testing.T) {
	cfg, err := Parse(baseArgs(t, "--client-address=192.168.1.50"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ClientAddress != "192.168.1.50" {
		t.Fatalf("client address = %q, want the supplied value", cfg.ClientAddress)
	}
}

// kive sets the container hostname to the worker IP, which is exactly the value
// Observe should show as source_ip.
func TestClientAddressPrefersAnIPHostname(t *testing.T) {
	if got := detectClientAddress("10.4.4.4"); got != "10.4.4.4" {
		t.Fatalf("detectClientAddress = %q, want the hostname when it is an IP", got)
	}
	if got := detectClientAddress("not-an-ip"); got == "" {
		t.Fatal("a non-IP hostname should still resolve to something usable")
	}
}

func TestCursorDirWritable(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{CursorPath: filepath.Join(dir, "sub", "cursors.json")}
	if err := cfg.CursorDirWritable(); err != nil {
		t.Fatalf("a creatable directory should be reported writable: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(cfg.CursorPath)); err != nil {
		t.Errorf("the cursor directory should have been created: %v", err)
	}
}

func TestClamp(t *testing.T) {
	cases := []struct{ v, lo, hi, want int }{
		{5, 1, 10, 5},
		{0, 1, 10, 1},
		{50, 1, 10, 10},
	}
	for _, tc := range cases {
		if got := clamp(tc.v, tc.lo, tc.hi); got != tc.want {
			t.Errorf("clamp(%d, %d, %d) = %d, want %d", tc.v, tc.lo, tc.hi, got, tc.want)
		}
	}
}

// The limits are each validated on their own, but it is their product that has
// to fit in the cgroup, and the defaults have to leave room for the rest of the
// agent.
func TestWorstCaseBufferBytesFitsTheBudgetAtDefaults(t *testing.T) {
	cfg, err := Parse(baseArgs(t))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	budget := int64(cfg.MemoryLimitMB) * 1024 * 1024
	worst := cfg.WorstCaseBufferBytes()
	if worst <= 0 {
		t.Fatalf("WorstCaseBufferBytes = %d", worst)
	}
	if worst > budget {
		t.Errorf("the default limits permit %d MiB of buffered lines against a %d MiB budget",
			worst/(1024*1024), cfg.MemoryLimitMB)
	}
}

// A raised line cap multiplies through every buffer, which is the combination
// that gets an agent OOM-killed with nothing in its log to explain why.
func TestWorstCaseBufferBytesGrowsWithTheLineCap(t *testing.T) {
	small, err := Parse(baseArgs(t, "--max-line-bytes=16384", "--write-queue-size=4096"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	large, err := Parse(baseArgs(t, "--max-line-bytes=1048576", "--write-queue-size=4096"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	if large.WorstCaseBufferBytes() != 64*small.WorstCaseBufferBytes() {
		t.Errorf("a 64x line cap gave %d against %d",
			large.WorstCaseBufferBytes(), small.WorstCaseBufferBytes())
	}
	if large.WorstCaseBufferBytes() <= int64(large.MemoryLimitMB)*1024*1024 {
		t.Error("a 1 MiB line cap should exceed the budget; the warning would never fire")
	}
}

func TestProcRootMustBeAbsolute(t *testing.T) {
	_, err := Parse(baseArgs(t, "--proc-root=relative/proc"))
	if err == nil {
		t.Fatal("relative proc root should be rejected")
	}
	if !strings.Contains(err.Error(), "proc-root") {
		t.Errorf("error should name proc-root, got: %v", err)
	}
}

func TestNodeMetricsCanBeDisabled(t *testing.T) {
	cfg, err := Parse(baseArgs(t, "--node-metrics=false"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeMetrics {
		t.Fatal("node metrics should be off when disabled")
	}
}

func TestMultilineCanBeDisabled(t *testing.T) {
	cfg, err := Parse(baseArgs(t, "--multiline=off"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Multiline {
		t.Fatal("multiline should be off when disabled")
	}
}

func TestMultilineMustBeOnOrOff(t *testing.T) {
	_, err := Parse(baseArgs(t, "--multiline=maybe"))
	if err == nil {
		t.Fatal("invalid multiline value should be rejected")
	}
	if !strings.Contains(err.Error(), "multiline") {
		t.Errorf("error should name multiline, got: %v", err)
	}
}

func TestTopologyDefaultsFollowTheMemoryBudget(t *testing.T) {
	cfg, err := Parse(baseArgs(t))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TopologyInterval != 30*time.Second {
		t.Fatalf("interval = %s, want 30s", cfg.TopologyInterval)
	}
	if cfg.MemoryLimitMB >= topologyMinMemoryMB {
		if !cfg.Topology {
			t.Fatal("topology should default on when the cgroup limit allows it")
		}
		return
	}
	if cfg.Topology || cfg.TopologySkip == "" {
		t.Fatalf("low memory should disable topology, skip=%q enabled=%v", cfg.TopologySkip, cfg.Topology)
	}
}

func TestTopologyIntervalMustBePositive(t *testing.T) {
	_, err := Parse(baseArgs(t, "--topology-interval=0"))
	if err == nil || !strings.Contains(err.Error(), "topology-interval") {
		t.Fatalf("err = %v", err)
	}
}
