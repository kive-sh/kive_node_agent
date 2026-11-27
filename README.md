SPDX-License-Identifier: Apache-2.0

# Kive Node Agent

[![CI](https://github.com/kive-sh/kive_node_agent/actions/workflows/ci.yml/badge.svg)](https://github.com/kive-sh/kive_node_agent/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![GHCR](https://img.shields.io/badge/ghcr.io-kive--sh%2Fkive__node__agent-blue)](https://ghcr.io/kive-sh/kive_node_agent)

One container per kive worker that tails allowlisted Docker jobs, ships logs into
ClickHouse, and exposes Coroot-compatible host and container resource metrics on
the same `/metrics` endpoint.

| Capability | What you get | Default |
|---|---|---|
| **Logs** | Docker Engine API → `kive.logs` in ClickHouse (Observe contract) | on |
| **Host metrics** | `node_resources_*` from worker procfs | on (`--node-metrics`) |
| **Container metrics** | `container_resources_*` from cgroupfs | on (`--container-metrics`) |
| **Process topology** | CO-RE eBPF → `kive.processes` and `kive.connections` | on (`--topology`) |
| **Health** | `/healthz` and `/metrics` on `--listen` | `:8080` |

```mermaid
flowchart LR
  subgraph sources [Worker]
    Docker[Docker API]
    Procfs[procfs]
    Cgroup[cgroupfs]
  end

  Agent[kive_node_agent]

  subgraph sinks [Downstream]
    CH[(ClickHouse kive.logs)]
    Prom[Prometheus scrape]
  end

  Docker --> Agent
  Procfs --> Agent
  Cgroup --> Agent
  Agent -->|HTTPS INSERT| CH
  Agent -->|GET /metrics| Prom
```

## Run

Pull the published image:

```sh
docker pull ghcr.io/kive-sh/kive_node_agent:latest
```

Every push to `main` publishes `latest` and a commit SHA tag. Version tags
(`v1.2.3`) also publish `1.2.3`, `1.2`, and `1`.

### Production-shaped deploy

Three hard requirements:

1. **Docker socket** — tail container logs through the Engine API
2. **Host PID namespace** — `pid: host`, or bind-mount `/proc:/host/proc:ro` with `--proc-root=/host/proc`
3. **Cgroup bind mount** — `/sys/fs/cgroup:/host/sys/fs/cgroup:ro` with `--cgroupfs-root=/host/sys/fs/cgroup`

```yaml
services:
  kive_node_agent:
    image: ghcr.io/kive-sh/kive_node_agent:latest
    network_mode: host
    pid: host
    restart: unless-stopped
    init: true
    user: "0:0"
    stop_grace_period: 20s
    read_only: true
    security_opt: ["no-new-privileges:true"]
    cap_drop: ["ALL"]
    pids_limit: 256

    mem_limit: 256m
    memswap_limit: 256m
    oom_score_adj: 500

    environment:
      GOMEMLIMIT: 204MiB
      GOMAXPROCS: "1"

    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - /sys/fs/cgroup:/host/sys/fs/cgroup:ro
      - /path/to/ca-trust.crt:/certs/ca-trust.crt:ro
      - /path/to/clickhouse_password:/secrets/clickhouse_password:ro
      - /path/to/data:/data:z

    command:
      - --clickhouse-addr=10.0.0.1:8443
      - --listen=0.0.0.0:8080
      - --cgroupfs-root=/host/sys/fs/cgroup
      # - --container-allowlist='^/docker/my-job-'

    logging:
      driver: local
      options:
        max-size: "10m"
        max-file: "3"
```

`network_mode: host` is recommended so the worker IP written to `SourceIP` is
the address ClickHouse and Prometheus actually reach, and so
`node_net_interface_ip` resolves correctly.

Taskstats (CPU and block I/O delay) needs `user: "0:0"`. No `privileged: true`
is required.

### Rootless Podman (manual compose)

Point the Docker socket at the user API, run as the deploy user, and disable
topology (eBPF needs host capabilities). Taskstats delays stay off without host
root.

```yaml
services:
  kive_node_agent:
    image: ghcr.io/kive-sh/kive_node_agent:latest
    network_mode: host
    pid: host
    user: "1000:1000"
    environment:
      GOMEMLIMIT: 204MiB
      TOPOLOGY: "false"
    volumes:
      - /run/user/1000/podman/podman.sock:/var/run/docker.sock:ro
      - /sys/fs/cgroup:/host/sys/fs/cgroup:ro
```

If `pid: host` is unavailable, bind-mount host `/proc` at `/host/proc` and set
`--proc-root=/host/proc`. Expect `topology_up` 0 and no
`container_resources_*_delay_seconds_total`.

## Prove it

**Readiness.** `GET /healthz` on `--listen` (default `0.0.0.0:8080`) returns
`200` once startup has finished and neither Docker nor ClickHouse is in a
fatal error state (bad credentials, unknown table, and the like). A retryable
ClickHouse outage does **not** fail readiness; alert on
`kive_node_agent_clickhouse_up`, `kive_node_agent_write_stalled_seconds`, and
`kive_node_agent_wal_full` instead. Returns `503` while starting or when a
check fails.

```sh
curl -sf http://127.0.0.1:8080/healthz && echo ok
```

**Logs in ClickHouse.**

```sh
curl -sk 'https://default:<password>@<clickhouse>:8443/' --data-binary \
  'SELECT Timestamp, Job, Body FROM kive.logs ORDER BY Timestamp DESC LIMIT 10'
```

**Metrics scrape.**

```sh
curl -sf http://127.0.0.1:8080/metrics | head
```

## Configure

Flags are primary; each has an environment fallback for compose-only deployments.
Validation runs before anything starts, so a bad value is an immediate non-zero
exit.

| Flag | Env | Default | Notes |
|---|---|---|---|
| `--clickhouse-addr` | `CLICKHOUSE_ADDR` | — | required, `host:port` of the HTTPS listener |
| `--clickhouse-database` | `CLICKHOUSE_DATABASE` | `kive` | |
| `--clickhouse-table` | `CLICKHOUSE_TABLE` | `logs` | |
| `--clickhouse-user` | `CLICKHOUSE_USER` | `default` | job template uses `kive_agent` |
| `--clickhouse-cert-file` | `CLICKHOUSE_CERT_FILE` | empty | optional mTLS client cert |
| `--clickhouse-key-file` | `CLICKHOUSE_KEY_FILE` | empty | optional mTLS client key |
| `--clickhouse-password-file` | `CLICKHOUSE_PASSWORD_FILE` | `/secrets/clickhouse_password` | file only, never a flag value, so it stays out of `docker inspect` |
| `--clickhouse-ca-file` | `CLICKHOUSE_CA_FILE` | `/certs/ca-trust.crt` | |
| `--clickhouse-insecure-skip-verify` | — | `false` | development only |
| `--clickhouse-create-schema` | — | `true` | verification runs either way |
| `--clickhouse-ttl` | — | `0` | e.g. `168h`; applied only at creation |
| `--batch-size` / `--batch-timeout` | — | `2000` / `2s` | |
| `--container-allowlist` | `CONTAINER_ALLOWLIST` | empty | regex against `/docker/<name>` |
| `--max-tails`, `--write-queue-size`, `--log-per-second`, `--log-burst` | — | derived | scale with the cgroup limit |
| `--max-line-bytes` / `--max-label-length` | — | `16384` / `512` | raising the line cap multiplies through every buffer; see **Memory** |
| `--multiline` | `MULTILINE` | `on` | join wrapped records into one row; `off` passes each Docker line through |
| `--client-address` | `CLIENT_ADDRESS` | detected worker IP | becomes `SourceIP` |
| `--cursor-path` | `CURSOR_PATH` | `/data/cursors.json` | |
| `--wal-dir` | `WAL_DIR` | `<cursor-dir>/wal` | on-disk overflow spool |
| `--wal-max-mb` | `WAL_MAX_MB` | `512` | `0` disables the WAL |
| `--resync-interval` | — | `60s` | heals gaps in the Docker event stream |
| `--shutdown-timeout` | — | `15s` | |
| `--listen` | `HTTP_LISTEN` | `0.0.0.0:8080` | `/healthz` and `/metrics` |
| `--log-level` | `LOG_LEVEL` | `info` | |
| `--docker-host` | `DOCKER_HOST` | `unix:///var/run/docker.sock` | |
| `--node-metrics` | `NODE_METRICS` | `true` | expose host `node_resources_*` from procfs |
| `--proc-root` | `PROC_ROOT` | `/proc` | procfs root; use `/host/proc` with a bind mount |
| `--container-metrics` | `CONTAINER_METRICS` | `true` | expose `container_resources_*` for allowlisted containers |
| `--cgroupfs-root` | `CGROUPFS_ROOT` | `/sys/fs/cgroup` | cgroupfs root; use `/host/sys/fs/cgroup` with a bind mount |
| `--metrics-interval` | `METRICS_INTERVAL` | `5s` | background sampling interval for host and container resource metrics |
| `--topology` | `TOPOLOGY` | `true` | `--topology=false` turns collection off. `kive.processes` and `kive.connections` are created either way. Collection also stays off below a 192 MB cgroup limit |
| `--topology-interval` | `TOPOLOGY_INTERVAL` | `30s` | snapshot interval; a tick with no change writes nothing |

Connections use the worker IP with `ServerName` unset, because kive issues
certificates carrying IP SANs.

Each limit is validated on its own, but what has to fit in the cgroup is their
product: `--max-line-bytes` multiplies the write queue, the in-flight batch and
every tail's line accumulator. The startup log reports the resulting ceiling as
`worst_case_buffer_mb` and warns when it exceeds the memory budget. It is a
ceiling rather than a forecast — real lines are a few hundred bytes, so the
steady state is a small fraction of it — which is why the agent warns instead of
refusing to start.

## Metrics

The agent exposes three metric families on the same `/metrics` endpoint:
pipeline (`kive_node_agent_*`), host (`node_resources_*`), and container
(`container_resources_*`).

`GET /metrics` on `--listen` (default `0.0.0.0:8080`), from a private registry,
including the Go and process collectors so heap can be compared against
`GOMEMLIMIT`. Host and container resource series are sampled on a background
ticker and served from the last snapshot, so scrapes do not run Docker or
cgroup I/O on the request path. Freshness is controlled by
`--metrics-interval` (default `5s`). Pipeline counters remain live.

### Agent pipeline (`kive_node_agent_*`)

Agent series are prefixed `kive_node_agent_` and carry **no per-container
labels**.

Counters: `log_lines_read_total`, `log_lines_written_total`,
`log_lines_dropped_total{reason}`, `log_lines_truncated_total`,
`log_lines_duplicate_total`, `log_lines_parse_errors_total`,
`write_batches_total`, `write_errors_total{kind}`, `write_rows_retried_total`,
`tail_starts_total`, `tail_reconnects_total`, `containers_refused_total`,
`docker_events_total{type}`, `docker_event_stream_errors_total`,
`cursor_persist_errors_total`, `wal_records_written_total`,
`wal_records_replayed_total`, `wal_errors_total`,
`own_log_records_dropped_total`.

`own_log_records_dropped_total` counts the agent's *own* log records that its
output rate limiter discarded. A non-zero rate means the agent is being noisier
than its budget allows and you are not seeing all of it.

Gauges: `tails`, `containers_unsupported`, `catchup`, `write_queue_length`,
`write_queue_capacity`, `write_queue_blocked`, `write_stalled_seconds`,
`cursors`, `docker_up`, `clickhouse_up`, `wal_bytes`, `wal_capacity_bytes`,
`wal_records`, `wal_full`, `build_info`, `node_metrics_up`, `container_metrics_up`,
`topology_up`, `topology_processes`, `topology_connections`, `topology_ring_drops`,
`topology_insert_errors`.

`topology_*` has no per-pid series. `topology_up` is 0 when eBPF did not load
or the cgroup limit is under 192 MB. Logs and `container_resources_*` keep
running in that case.

Histogram: `write_duration_seconds`.

Plus `kive_log_errors_total{source_bucket, source_job}`.

### Host resources (`node_resources_*`)

With `--node-metrics` (default), the agent reads the **host** procfs and emits
Coroot-compatible node resource series for existing kive dashboards and alerts:

- `node_resources_cpu_usage_seconds_total{mode}` — `user`, `nice`, `system`,
  `idle`, `iowait`, `irq`, `softirq`, `steal`
- `node_resources_cpu_logical_cores`
- `node_resources_memory_{total,free,available,cached}_bytes`
- `node_resources_disk_{reads,writes,read_bytes,written_bytes,read_time_seconds,write_time_seconds,io_time_seconds}_total{device}`
- `node_net_{received,transmitted}_{bytes,packets}_total{interface}` — host network counters
- `node_net_interface_up{interface}` — 1 when up, 0 when down
- `node_net_interface_ip{interface,ip}` — gauge `1` per global address on filtered interfaces
- `node_info{hostname,kernel_version,machine_id,agent_version}` — gauge `1` on every
  scrape; unknown host fields are empty strings so dashboard joins stay stable

**Prerequisites.** Host metrics require the container to see the worker's
`/proc`. Use **`pid: host`** (recommended) or bind-mount `/proc:/host/proc:ro`
with `--proc-root=/host/proc`. Without that, the collector reports
`kive_node_agent_node_metrics_up=0` and the values reflect the container
namespace instead of the worker.

Network counters are read from the host net namespace via pid 1's
`/proc/net/dev` (same requirement as other host metrics). Production deploys
use **`network_mode: host`** so interface addresses resolve correctly for
`node_net_interface_ip`.

### Container resources (`container_resources_*`)

With `--container-metrics` (default), the agent reads cgroup statistics for
**allowlisted running containers** and emits Coroot-compatible container
resource series:

- `container_resources_cpu_{usage,throttled,delay,limit}_*` — usage and throttling
  from cgroup cpu/cpuacct (v1) or `cpu.stat`/`cpu.max` (v2); CPU delay from
  taskstats when available
- `container_resources_memory_{rss,cache,limit}_bytes`
- `container_resources_disk_{size,used,reads,writes,read_bytes,written_bytes,delay}_*`
  — per mount point where statfs succeeds; I/O counters from blkio (v1) or
  `io.stat` (v2)
- `container_oom_kills_total`
- `container_info{container_id,image,systemd_triggered_by,systemd_type}` — gauge
  `1` when the container is running and has an image; systemd labels are empty
  for Docker jobs
- `container_restarts_total` — cumulative restarts detected from Docker
  `RestartCount` and forward moves of `State.StartedAt` (covers manual restarts)

On cgroup v2 hosts, PSI counters are also emitted:
`container_resources_{cpu,memory,io}_pressure_waiting_seconds_total{kind=some|full}`.

**Prerequisites.** Container metrics require **`pid: host`**, the Docker socket,
and a read-only cgroup bind mount:
`-v /sys/fs/cgroup:/host/sys/fs/cgroup:ro` with
`--cgroupfs-root=/host/sys/fs/cgroup`. Taskstats (CPU and block I/O delay) needs
root inside the container (`user: "0:0"`). No `privileged: true` is required.

The collector auto-detects cgroup v1 vs v2 per container. Hybrid hosts prefer v1
controller paths when present.

## Delivery

Delivery is **at-least-once**.

- A line is never dropped to make room. When the write queue fills, the Docker
  reader blocks and Docker's own log file becomes the backlog.
- A cursor advances only after ClickHouse acknowledges the insert.
- Duplicates are possible and acceptable. Nothing downstream deduplicates, and
  a rare repeated line beats a gap.
- The only intentional drops are live-traffic rate limiting and per-line
  truncation. Both are counted, and neither applies while catching up after a
  restart.

**On-disk WAL.** While ClickHouse is unreachable, failed batches spill to a
bounded LZ4-compressed WAL under `/data/wal` (by default). Tails keep draining
Docker's log files instead of blocking on a full memory queue. Cursors still
advance only after ClickHouse acknowledges a replayed batch; a WAL append is
not an ack. With the default `--wal-max-mb=512`, the spool holds roughly 2.5–5
GB of raw log text after compression — comfortably past aggregate Docker
retention on a typical worker.

**Remaining loss window.** Once the WAL is full (`kive_node_agent_wal_full=1`),
behaviour falls back to the blocking queue and Docker's own log files. Lines
are still never dropped to make room; the bound is then the smaller of the WAL
cap times its compression ratio and each container's `max-size` × `max-file`
retention. Alert on `wal_full`.

### Restarts and cursors

The agent persists a cursor per container name — never log bodies.

| Situation | Behaviour |
|---|---|
| First sight of a container | `Tail=0`: new lines only, so a fresh agent does not ingest days of history |
| `docker restart`, same ID | Reconnect with `Since` = last acknowledged timestamp |
| Recreated with a new ID | Cursor is keyed by name, so the watermark survives; the new container's lines are all newer than it |
| Agent restart | Cursors reload from `/data/cursors.json` and every tail resumes; unacked WAL blocks replay first |
| Container stops | The tail drains to EOF before exiting, so final lines are not lost |

Docker's `since` filter is **inclusive** — the daemon skips only lines strictly
`Before(since)` — so resuming always re-delivers the boundary line. Each cursor
therefore carries FNV fingerprints of the lines sharing its timestamp, and those
exact repeats are dropped. Anything else passes through, honouring at-least-once.

`since` is sent as `<seconds>.<nanoseconds>`, which the daemon parses at full
precision with no timezone ambiguity.

### Multiline joining

Multiline records such as stack traces are joined into one `Body` before insert:
a line that starts with a datetime or `{` begins a new record, and following
lines are appended until the next header, end of stream, or 250ms without
further output on that stream. The joined record is capped at `--max-line-bytes`.
Disable joining with `--multiline=off` when a job emits timestamp-less one-liners
that must stay separate.

Enrichment reads `kive.bucket`, `kive.job`, and `kive.allocation` from Docker
labels into native columns. With `--clickhouse-create-schema` (the default), the
agent creates `kive.logs` — a typed MergeTree table sized for Observe's guided
query, not the OTel exporter layout.

## Memory

The ladder is cgroup limit → Go soft limit → fixed in-process caps. With a 256
MB budget:

| Control | Value |
|---|---|
| `mem_limit` = `memswap_limit` | 256m — no swapping around the heap limit |
| `GOMEMLIMIT` | 204MiB (80%) |
| `oom_score_adj` | 500 — reclaim this observer before Postgres or Vault |
| Write queue | `--write-queue-size` rows, blocking rather than growing |
| WAL spool | `--wal-max-mb` (default 512), LZ4-compressed under `/data/wal` |
| Max line | 16 KiB, truncated and counted |
| ClickHouse connections | 2, LZ4 on the wire |
| Topology maps | fixed: 4096 processes, 8192 flows, 4096 NAT entries, 2048 closed flows, 256 KiB ring |

Queue, rate-limit and max-tail defaults are derived from the detected cgroup
limit, so shrinking `mem_limit` shrinks the buffers with it. If `GOMEMLIMIT` is
not set in the environment, the agent derives one rather than letting the heap
grow until the OOM killer fires. The startup log adds the fixed topology map
budget to `worst_case_buffer_mb`. Below 192 MB, `--topology` stays off so the
log buffers keep that budget.

## Process and connection map

`--topology` (default on) loads a CO-RE eBPF program against host
`/sys/kernel/btf/vmlinux`. `--topology=false` leaves the collector off.
The agent still creates `kive.processes` and `kive.connections` on startup,
alongside `kive.logs`. The collector records exec and exit, TCP connect and accept,
and NAT tuple rewrites for containers matching `--container-allowlist`. The
kernel drops every other cgroup after one map lookup. Userspace stamps
`kive.bucket`, `kive.job`, and `kive.allocation` from the Docker labels the
log path already reads, and inserts a snapshot on the same HTTPS ClickHouse
connection logs use. Topology does not enter the log queue, the cursor, or
the WAL. A failed insert is counted in `topology_insert_errors` and dropped;
the next tick sends a fresh snapshot.

Both MergeTree tables are created on every start, including when collection is off. They share `--clickhouse-ttl`:

- `kive.processes` — one row per live allowlisted process. `PID` 0 is an
  empty-sample marker so `max(Timestamp)` still moves when a worker has no
  processes. Queries should ignore `PID` 0.
- `kive.connections` — one TCP row, client to server. An incoming flow from
  off this worker leaves the source process columns empty. An outgoing flow
  leaves the destination process columns empty. Both sides are filled when
  both processes are allowlisted on this worker. A flow seen from both ends
  is stored once.

The latest sample for a worker is `max(Timestamp)`. A tick with no change
writes nothing. If the program cannot load, the agent logs the error, sets
`topology_up` to 0, and keeps shipping logs.

The loader needs `CAP_BPF`, `CAP_PERFMON`, `CAP_NET_ADMIN`, and
`CAP_SYS_RESOURCE`, a read-only mount of host `/sys/kernel/btf`, and a kernel
with BTF and fentry (5.8+). On Fedora the container SELinux type is `spc_t`.
The object is compiled at build time with clang; the shipped binary stays
`CGO_ENABLED=0`.

## Observe contract

Observe's guided query selects and filters these columns:

```sql
SELECT Timestamp,
       Job AS job,
       SourceIP AS source_ip,
       Body
FROM kive.logs
WHERE lowerUTF8(SeverityText) = 'error'
  AND Allocation = {allocation:String}
ORDER BY Timestamp DESC
```

So `Timestamp`, `Body`, `SeverityText`, `Job`, `Allocation`, and `SourceIP` are
a contract, not an implementation detail. The agent sets `SeverityText` from
explicit level markers (`[ERROR]`, JSON `"level"`, logfmt `level=error`, Log4j
`WARN`, Python `ERROR`) and from exception records whose first line is a JVM,
Python, or Go panic.

## Log drivers

Both `json-file` and `local` implement the daemon's `LogReader`, so both work.
The agent tails through the Docker API rather than log files on disk, which is
what makes the `local` driver usable.

Drivers that cannot be read back — `none`, `syslog`, `fluentd`, `gelf` — are
detected from the daemon's error, logged once, and remembered, so resync does
not retry them forever. They are counted in `containers_unsupported`.

## Develop

```sh
make generate          # needs clang, llvm, and libbpf headers; output is not committed
make vet test lint     # unit tests, fake Docker daemon, in-process end to end
make race              # the real gate: the pipeline is entirely concurrent
make build
make image
make integration       # needs KIVE_TEST_CLICKHOUSE_ADDR, otherwise skipped
make test-up           # ClickHouse + spewer + agent for local testing
make test-integration  # integration tests against the test stack
make smoke             # agent + log spewer + real ClickHouse over TLS
```

`make test-up` builds the agent image on the host, then starts ClickHouse on
the host at `8123`/`8443`, the agent at `8080`, and a labelled log spewer.
The stack uses **host networking** and starts via plain `docker run` (not
compose bridge networks), so it works when Docker iptables/`DOCKER-FORWARD`
is broken on Fedora/nftables hosts. On a host where the build container has no
DNS, build the image separately first:

```sh
docker build --network=host -t kive-node-agent:test .
make test-up
```

Query recent rows with:

```sh
curl -sk 'https://default:smoketest@127.0.0.1:8443/' --data-binary \
  'SELECT Timestamp, Job, Body FROM kive.logs ORDER BY Timestamp DESC LIMIT 10'
```

Stop the stack with `make test-down`.

`make smoke` builds the agent image itself. On a host whose build container has
no DNS, build the image separately and the compose run will reuse it:

```sh
docker build --network=host -t kive-node-agent:smoke .
docker compose -f test/smoke/docker-compose.yml up --abort-on-container-exit --exit-code-from smoke
```
