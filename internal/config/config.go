// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package config parses the agent's flags and environment.
//
// Flags are primary; every flag has an environment fallback for compose-only
// deployments.
package config

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Config is the validated agent configuration.
type Config struct {
	// ClickHouse target.
	Addr               string
	Database           string
	Table              string
	User               string
	PasswordFile       string
	CAFile             string
	CertFile           string
	KeyFile            string
	InsecureSkipVerify bool
	CreateSchema       bool
	TTL                time.Duration
	CHTimeout          time.Duration

	// Write path.
	BatchSize      int
	BatchTimeout   time.Duration
	WriteQueueSize int

	// Docker source.
	DockerHost      string
	Allowlist       *regexp.Regexp
	AllowlistSource string
	MaxTails        int
	ResyncInterval  time.Duration

	// Line handling.
	MaxLineBytes   int
	MaxLabelLength int
	LogPerSecond   int
	LogBurst       int
	Multiline      bool

	// Identity stamped onto every row.
	HostName      string
	ClientAddress string

	// Cursor.
	CursorPath          string
	CursorFlushInterval time.Duration

	// WAL overflow spool.
	WALDir   string
	WALMaxMB int

	// Process.
	Listen          string
	LogLevel        string
	ShutdownTimeout time.Duration

	// Host resource metrics (procfs).
	NodeMetrics bool
	ProcRoot    string

	// Container resource metrics (cgroupfs + Docker).
	ContainerMetrics bool
	CgroupfsRoot     string

	// MetricsInterval is how often node and container resource metrics are
	// sampled off the /metrics request path.
	MetricsInterval time.Duration

	// Topology enables the eBPF process and connection map. It is turned off
	// when the cgroup limit is below topologyMinMemoryMB.
	Topology         bool
	TopologyInterval time.Duration
	TopologySkip     string

	// MemoryLimitMB is the detected cgroup budget that derived defaults came
	// from. Reported at startup so an operator can see what the agent sized
	// itself against.
	MemoryLimitMB int
}

// Parse reads flags and environment into a validated Config.
func Parse(args []string) (*Config, error) {
	fs := flag.NewFlagSet("kive-node-agent", flag.ContinueOnError)

	memMB := detectMemoryLimitMB()
	defMaxTails := clamp(memMB, 16, 256)
	defQueue := clamp(memMB*16, 1024, 8192)
	defPerSecond := max(20, memMB/16)
	defBurst := max(500, memMB*4)

	var (
		addr         = fs.String("clickhouse-addr", "", "ClickHouse HTTPS listener as host:port (required)")
		database     = fs.String("clickhouse-database", "kive", "ClickHouse database")
		table        = fs.String("clickhouse-table", "logs", "ClickHouse logs table")
		user         = fs.String("clickhouse-user", "default", "ClickHouse user")
		passwordFile = fs.String("clickhouse-password-file", "/secrets/clickhouse_password", "File holding the ClickHouse password")
		caFile       = fs.String("clickhouse-ca-file", "/certs/ca-trust.crt", "CA bundle used to verify the ClickHouse certificate")
		certFile     = fs.String("clickhouse-cert-file", "", "Client certificate for ClickHouse mTLS (optional)")
		keyFile      = fs.String("clickhouse-key-file", "", "Client key for ClickHouse mTLS (optional)")
		insecure     = fs.Bool("clickhouse-insecure-skip-verify", false, "Skip TLS verification (development only)")
		createSchema = fs.Bool("clickhouse-create-schema", true, "Run CREATE DATABASE/TABLE IF NOT EXISTS at startup")
		ttl          = fs.Duration("clickhouse-ttl", 0, "Table TTL applied at creation, e.g. 168h (0 disables)")
		chTimeout    = fs.Duration("clickhouse-timeout", 30*time.Second, "ClickHouse query and insert timeout")

		batchSize    = fs.Int("batch-size", 2000, "Maximum rows per insert batch")
		batchTimeout = fs.Duration("batch-timeout", 2*time.Second, "Flush a partial batch after this long")
		queueSize    = fs.Int("write-queue-size", defQueue, "Bounded write queue depth in rows")

		dockerHost = fs.String("docker-host", "unix:///var/run/docker.sock", "Docker endpoint")
		allowlist  = fs.String("container-allowlist", "", "Regex matched against /docker/<name>; empty matches all")
		maxTails   = fs.Int("max-tails", defMaxTails, "Maximum concurrent container log tails")
		resync     = fs.Duration("resync-interval", 60*time.Second, "Full container list reconcile interval")

		maxLine     = fs.Int("max-line-bytes", 16384, "Maximum log line length before truncation")
		maxLabelLen = fs.Int("max-label-length", 512, "Maximum attribute value length")
		perSecond   = fs.Int("log-per-second", defPerSecond, "Per-container live line rate limit")
		burst       = fs.Int("log-burst", defBurst, "Per-container live line burst")
		multiline   = fs.String("multiline", "on", "Multiline log joining: on joins wrapped records; off passes each line through")

		clientAddr = fs.String("client-address", "", "Value for SourceIP; defaults to the detected worker IP")

		cursorPath  = fs.String("cursor-path", "/data/cursors.json", "Cursor file path")
		cursorFlush = fs.Duration("cursor-flush-interval", time.Second, "Maximum cursor persistence interval")

		walDir   = fs.String("wal-dir", "", "WAL directory (default: <cursor-dir>/wal)")
		walMaxMB = fs.Int("wal-max-mb", 512, "Maximum WAL size in megabytes (0 disables)")

		listen   = fs.String("listen", "0.0.0.0:8080", "Address for /healthz and /metrics")
		logLevel = fs.String("log-level", "info", "Log level: debug, info, warn, error")
		shutdown = fs.Duration("shutdown-timeout", 15*time.Second, "Bound on each graceful shutdown stage")

		nodeMetrics = fs.Bool("node-metrics", true, "Expose host node_resources_* metrics from procfs")
		procRoot    = fs.String("proc-root", "/proc", "Procfs root for host metrics (use /host/proc with a bind mount)")

		containerMetrics = fs.Bool("container-metrics", true, "Expose container_resources_* metrics from cgroupfs")
		cgroupfsRoot     = fs.String("cgroupfs-root", "/sys/fs/cgroup", "Cgroupfs root (use /host/sys/fs/cgroup with a bind mount)")
		metricsInterval  = fs.Duration("metrics-interval", 5*time.Second, "Background sampling interval for node and container resource metrics")

		topology         = fs.Bool("topology", true, "Record process membership and TCP connections for allowlisted containers; kive.processes and kive.connections are created either way")
		topologyInterval = fs.Duration("topology-interval", 30*time.Second, "How often a changed process and connection snapshot is inserted")
	)

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := applyEnv(fs, map[string]string{
		"clickhouse-addr":          "CLICKHOUSE_ADDR",
		"clickhouse-database":      "CLICKHOUSE_DATABASE",
		"clickhouse-table":         "CLICKHOUSE_TABLE",
		"clickhouse-user":          "CLICKHOUSE_USER",
		"clickhouse-password-file": "CLICKHOUSE_PASSWORD_FILE",
		"clickhouse-ca-file":       "CLICKHOUSE_CA_FILE",
		"clickhouse-cert-file":     "CLICKHOUSE_CERT_FILE",
		"clickhouse-key-file":      "CLICKHOUSE_KEY_FILE",
		"container-allowlist":      "CONTAINER_ALLOWLIST",
		"docker-host":              "DOCKER_HOST",
		"cursor-path":              "CURSOR_PATH",
		"wal-dir":                  "WAL_DIR",
		"wal-max-mb":               "WAL_MAX_MB",
		"listen":                   "HTTP_LISTEN",
		"log-level":                "LOG_LEVEL",
		"client-address":           "CLIENT_ADDRESS",
		"node-metrics":             "NODE_METRICS",
		"proc-root":                "PROC_ROOT",
		"container-metrics":        "CONTAINER_METRICS",
		"cgroupfs-root":            "CGROUPFS_ROOT",
		"metrics-interval":         "METRICS_INTERVAL",
		"multiline":                "MULTILINE",
		"topology":                 "TOPOLOGY",
		"topology-interval":        "TOPOLOGY_INTERVAL",
	}); err != nil {
		return nil, err
	}
	mlMode := strings.TrimSpace(*multiline)
	if !strings.EqualFold(mlMode, "on") && !strings.EqualFold(mlMode, "off") {
		return nil, fmt.Errorf("--multiline %q must be on or off", mlMode)
	}

	cfg := &Config{
		Addr:                strings.TrimSpace(*addr),
		Database:            strings.TrimSpace(*database),
		Table:               strings.TrimSpace(*table),
		User:                strings.TrimSpace(*user),
		PasswordFile:        *passwordFile,
		CAFile:              *caFile,
		CertFile:            strings.TrimSpace(*certFile),
		KeyFile:             strings.TrimSpace(*keyFile),
		InsecureSkipVerify:  *insecure,
		CreateSchema:        *createSchema,
		TTL:                 *ttl,
		CHTimeout:           *chTimeout,
		BatchSize:           *batchSize,
		BatchTimeout:        *batchTimeout,
		WriteQueueSize:      *queueSize,
		DockerHost:          strings.TrimSpace(*dockerHost),
		AllowlistSource:     strings.TrimSpace(*allowlist),
		MaxTails:            *maxTails,
		ResyncInterval:      *resync,
		MaxLineBytes:        *maxLine,
		MaxLabelLength:      *maxLabelLen,
		LogPerSecond:        *perSecond,
		LogBurst:            *burst,
		Multiline:           strings.EqualFold(mlMode, "on"),
		ClientAddress:       strings.TrimSpace(*clientAddr),
		CursorPath:          *cursorPath,
		CursorFlushInterval: *cursorFlush,
		WALDir:              strings.TrimSpace(*walDir),
		WALMaxMB:            *walMaxMB,
		Listen:              strings.TrimSpace(*listen),
		LogLevel:            *logLevel,
		ShutdownTimeout:     *shutdown,
		NodeMetrics:         *nodeMetrics,
		ProcRoot:            strings.TrimSpace(*procRoot),
		ContainerMetrics:    *containerMetrics,
		CgroupfsRoot:        strings.TrimSpace(*cgroupfsRoot),
		MetricsInterval:     *metricsInterval,
		Topology:            *topology,
		TopologyInterval:    *topologyInterval,
		MemoryLimitMB:       memMB,
	}

	if err := cfg.finalize(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// finalize validates the configuration and fills in detected values. Everything
// that can fail is checked here, before any goroutine starts, so a bad flag is
// an immediate non-zero exit rather than a half-running agent.
func (c *Config) finalize() error {
	if c.Addr == "" {
		return errors.New("--clickhouse-addr is required (host:port of the ClickHouse HTTPS listener)")
	}
	if _, _, err := net.SplitHostPort(c.Addr); err != nil {
		return fmt.Errorf("--clickhouse-addr %q must be host:port: %w", c.Addr, err)
	}
	if !identifier.MatchString(c.Database) {
		return fmt.Errorf("--clickhouse-database %q must match %s", c.Database, identifier)
	}
	if !identifier.MatchString(c.Table) {
		return fmt.Errorf("--clickhouse-table %q must match %s", c.Table, identifier)
	}
	if c.User == "" {
		return errors.New("--clickhouse-user must not be empty")
	}
	if c.TTL < 0 {
		return errors.New("--clickhouse-ttl must not be negative")
	}
	if c.BatchSize <= 0 {
		return errors.New("--batch-size must be positive")
	}
	if c.BatchTimeout <= 0 {
		return errors.New("--batch-timeout must be positive")
	}
	if c.WriteQueueSize < c.BatchSize {
		return fmt.Errorf("--write-queue-size (%d) must be at least --batch-size (%d)", c.WriteQueueSize, c.BatchSize)
	}
	if c.MaxTails <= 0 {
		return errors.New("--max-tails must be positive")
	}
	if c.MaxLineBytes < 256 {
		return errors.New("--max-line-bytes must be at least 256")
	}
	if c.MaxLabelLength < 16 {
		return errors.New("--max-label-length must be at least 16")
	}
	if c.LogPerSecond <= 0 || c.LogBurst <= 0 {
		return errors.New("--log-per-second and --log-burst must be positive")
	}
	if c.ResyncInterval <= 0 || c.CursorFlushInterval <= 0 || c.ShutdownTimeout <= 0 || c.CHTimeout <= 0 {
		return errors.New("interval and timeout flags must be positive")
	}
	if c.MetricsInterval <= 0 {
		return errors.New("--metrics-interval must be positive")
	}
	if c.TopologyInterval <= 0 {
		return errors.New("--topology-interval must be positive")
	}
	if c.Topology && c.MemoryLimitMB < topologyMinMemoryMB {
		c.Topology = false
		c.TopologySkip = "cgroup memory limit is below 192 MB"
	}
	if c.Listen == "" {
		return errors.New("--listen must not be empty")
	}
	if c.CursorPath == "" {
		return errors.New("--cursor-path must not be empty")
	}
	if c.WALMaxMB < 0 {
		return errors.New("--wal-max-mb must not be negative")
	}
	if c.WALMaxMB > 0 && c.WALDir == "" {
		c.WALDir = filepath.Join(filepath.Dir(c.CursorPath), "wal")
	}
	if c.ProcRoot == "" {
		return errors.New("--proc-root must not be empty")
	}
	if !filepath.IsAbs(c.ProcRoot) {
		return fmt.Errorf("--proc-root %q must be an absolute path", c.ProcRoot)
	}
	if c.CgroupfsRoot == "" {
		return errors.New("--cgroupfs-root must not be empty")
	}
	if !filepath.IsAbs(c.CgroupfsRoot) {
		return fmt.Errorf("--cgroupfs-root %q must be an absolute path", c.CgroupfsRoot)
	}

	if c.AllowlistSource != "" {
		re, err := regexp.Compile(c.AllowlistSource)
		if err != nil {
			return fmt.Errorf("--container-allowlist %q is not a valid regexp: %w", c.AllowlistSource, err)
		}
		c.Allowlist = re
	}

	if !c.InsecureSkipVerify && c.CAFile != "" {
		if _, err := os.Stat(c.CAFile); err != nil {
			return fmt.Errorf("--clickhouse-ca-file %s is not readable: %w", c.CAFile, err)
		}
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New("--clickhouse-cert-file and --clickhouse-key-file must be set together")
	}
	if c.CertFile != "" {
		if _, err := os.Stat(c.CertFile); err != nil {
			return fmt.Errorf("--clickhouse-cert-file %s is not readable: %w", c.CertFile, err)
		}
		if _, err := os.Stat(c.KeyFile); err != nil {
			return fmt.Errorf("--clickhouse-key-file %s is not readable: %w", c.KeyFile, err)
		}
	}
	if _, err := os.Stat(c.PasswordFile); err != nil {
		return fmt.Errorf("--clickhouse-password-file %s is not readable: %w", c.PasswordFile, err)
	}

	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	c.HostName = host
	if c.ClientAddress == "" {
		c.ClientAddress = detectClientAddress(host)
	}
	return nil
}

// topologyMinMemoryMB is the cgroup budget below which the process map stays
// off so log buffers keep the memory.
const topologyMinMemoryMB = 192

// identifier restricts database and table names to characters that are safe to
// interpolate into DDL. ClickHouse has no placeholder syntax for identifiers,
// so this check is what keeps the schema statements injection-free.
var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// WorstCaseBufferBytes is how much log data the bounded buffers can hold if
// every line arrives at the maximum length.
//
// It is a ceiling, not a forecast: real lines are a few hundred bytes, so the
// steady state is a small fraction of this. It is worth computing anyway because
// the limits do not constrain each other, and their product is what decides
// whether the agent fits in its cgroup. --write-queue-size 8192 with
// --max-line-bytes 1048576 permits an eight gigabyte queue, which no memory
// budget absorbs, and nothing else would tell the operator before the OOM killer
// did.
func (c *Config) WorstCaseBufferBytes() int64 {
	rows := int64(c.WriteQueueSize) + // queued and waiting for an insert
		2*int64(c.BatchSize) + // the batch in flight, and the carry behind it
		2*int64(c.MaxTails) // one line accumulator per stream per tail
	return rows * int64(c.MaxLineBytes)
}

// Password reads the ClickHouse password from disk. It is deliberately not a
// flag or environment variable: those show up in `docker inspect`.
func (c *Config) Password() (string, error) {
	data, err := os.ReadFile(c.PasswordFile)
	if err != nil {
		return "", fmt.Errorf("read password file %s: %w", c.PasswordFile, err)
	}
	return strings.TrimRight(string(data), "\r\n"), nil
}

// CursorDirWritable reports whether cursors can be persisted. A read-only
// volume is a warning rather than a fatal error: the agent still ships logs, it
// just cannot resume precisely after a restart.
func (c *Config) CursorDirWritable() error {
	dir := filepath.Dir(c.CursorPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("cursor directory %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, ".writetest-*")
	if err != nil {
		return fmt.Errorf("cursor directory %s is not writable: %w", dir, err)
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return nil
}

// WALDirWritable reports whether the WAL can be persisted.
func (c *Config) WALDirWritable() error {
	if c.WALMaxMB <= 0 {
		return nil
	}
	dir := c.WALDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("wal directory %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, ".writetest-*")
	if err != nil {
		return fmt.Errorf("wal directory %s is not writable: %w", dir, err)
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return nil
}

func applyEnv(fs *flag.FlagSet, mapping map[string]string) error {
	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	for name, env := range mapping {
		if explicit[name] {
			continue
		}
		v, ok := os.LookupEnv(env)
		if !ok || v == "" {
			continue
		}
		if err := fs.Set(name, v); err != nil {
			return fmt.Errorf("environment %s=%q is not valid for --%s: %w", env, v, name, err)
		}
	}
	return nil
}

// detectMemoryLimitMB reads the container's memory ceiling so queue and rate
// defaults scale with the reservation instead of being fixed constants.
func detectMemoryLimitMB() int {
	const fallback = 256
	candidates := []string{
		"/sys/fs/cgroup/memory.max",                   // cgroup v2
		"/sys/fs/cgroup/memory/memory.limit_in_bytes", // cgroup v1
	}
	for _, path := range candidates {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		text := strings.TrimSpace(string(data))
		if text == "" || text == "max" {
			continue
		}
		var bytes int64
		if _, err := fmt.Sscanf(text, "%d", &bytes); err != nil || bytes <= 0 {
			continue
		}
		mb := int(bytes / (1024 * 1024))
		// An unconstrained cgroup reports a value near the host's RAM. Treat
		// anything implausibly large as "no limit set" and use the documented
		// default rather than sizing buffers against the whole machine.
		if mb <= 0 || mb > 16384 {
			continue
		}
		return mb
	}
	return fallback
}

// detectClientAddress resolves the worker IP stamped onto every row. kive sets
// the container hostname to the worker IP, so that is checked first; otherwise
// the outbound interface address is used. No packets are sent by the UDP dial.
func detectClientAddress(hostname string) string {
	if ip := net.ParseIP(hostname); ip != nil {
		return ip.String()
	}
	conn, err := net.Dial("udp", "192.0.2.1:9")
	if err == nil {
		defer func() { _ = conn.Close() }()
		if addr, ok := conn.LocalAddr().(*net.UDPAddr); ok && addr.IP != nil && !addr.IP.IsUnspecified() {
			return addr.IP.String()
		}
	}
	return hostname
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
