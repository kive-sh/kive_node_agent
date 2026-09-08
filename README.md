# kive_node_agent

A node-level log agent. It runs in a container on every worker, reads every
other container's logs through the Docker Engine API, and **inserts them
directly into ClickHouse**.

It replaces `coroot_node_agent`. Because it writes to ClickHouse itself, it also
removes `otel_collector` from the log pipeline.

```
before:  coroot_node_agent --OTLP--> otel_collector --exporter--> ClickHouse
after:   kive_node_agent   ------------HTTPS INSERT-------------> ClickHouse
```

## What moved into the agent

The collector was not just a pipe. Three of its jobs now live here.

**Enrichment.** The collector's `transform/enrich` processor recovered
`kive.bucket` and `kive.job` by regex-matching the container id and then
stripping `-server` / `-clickhouse` suffixes. The agent reads the Docker labels
directly, so those values come from `kive.bucket`, `kive.job` and
`kive.allocation` rather than being parsed back out of a name. The
suffix-stripping special case is gone.

**Schema.** The exporter ran with `create_schema: true`. The agent now runs
`CREATE TABLE IF NOT EXISTS` itself, using the DDL that exporter generates, so
a table created by the old collector is left exactly as it was.

**Error counting.** The collector's `count` connector published
`kive_log_errors_total{source_bucket,source_job}`. The agent emits that metric,
with that name and those labels, on its own `/metrics`.

## The contract with Observe

Observe's guided query is fixed and must keep working with no change to
`kive-go`:

```sql
SELECT Timestamp,
       ResourceAttributes['kive.job'] AS job,
       LogAttributes['client.address'] AS source_ip,
       Body
FROM otel.otel_logs
WHERE lowerUTF8(SeverityText) = 'error'
  AND ResourceAttributes['kive.allocation'] = {allocation:String}
ORDER BY Timestamp DESC
```

So `Timestamp`, `Body`, `SeverityText`, `ResourceAttributes['kive.job']`,
`ResourceAttributes['kive.allocation']` and `LogAttributes['client.address']`
are a contract, not an implementation detail.

## Delivery semantics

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

## Not missing logs across restarts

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

Queue, rate-limit and max-tail defaults are derived from the detected cgroup
limit, so shrinking `mem_limit` shrinks the buffers with it. If `GOMEMLIMIT` is
not set in the environment, the agent derives one rather than letting the heap
grow until the OOM killer fires.

## Metrics

`GET /metrics` on `--listen` (default `0.0.0.0:8080`), from a private registry,
including the Go and process collectors so heap can be compared against
`GOMEMLIMIT`. `/healthz` returns 200 once Docker, the schema check and
ClickHouse are all good, and 503 otherwise.

Agent series are prefixed `kive_node_agent_` so nothing collides with Coroot
during a dual run, and carry **no per-container labels**.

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
`wal_records`, `wal_full`, `build_info`.

Histogram: `write_duration_seconds`.

Plus the unprefixed compatibility metric `kive_log_errors_total{source_bucket,
source_job}`. Note that it now resets when the *agent* restarts rather than when
the collector did, so any post-restart alert suppression should be re-pointed at
the agent's `up`.

## Configuration

Flags are primary; each has an environment fallback. Validation runs before
anything starts, so a bad value is an immediate non-zero exit.

| Flag | Default | Notes |
|---|---|---|
| `--clickhouse-addr` | — | required, `host:port` of the HTTPS listener |
| `--clickhouse-database` / `--clickhouse-table` | `otel` / `otel_logs` | |
| `--clickhouse-user` | `default` | |
| `--clickhouse-password-file` | `/secrets/clickhouse_password` | file only, never a flag value, so it stays out of `docker inspect` |
| `--clickhouse-ca-file` | `/certs/ca-trust.crt` | |
| `--clickhouse-insecure-skip-verify` | `false` | development only |
| `--clickhouse-create-schema` | `true` | verification runs either way |
| `--clickhouse-ttl` | `0` | e.g. `168h`; applied only at creation |
| `--batch-size` / `--batch-timeout` | `2000` / `2s` | |
| `--container-allowlist` | empty | regex against `/docker/<name>` |
| `--max-tails`, `--write-queue-size`, `--log-per-second`, `--log-burst` | derived | scale with the cgroup limit |
| `--max-line-bytes` / `--max-label-length` | `16384` / `512` | raising the line cap multiplies through every buffer; see below |
| `--client-address` | detected worker IP | becomes `LogAttributes['client.address']` |
| `--cursor-path` | `/data/cursors.json` | |
| `--wal-dir` | `<cursor-dir>/wal` | on-disk overflow spool |
| `--wal-max-mb` | `512` | `0` disables the WAL |
| `--resync-interval` | `60s` | heals gaps in the Docker event stream |
| `--shutdown-timeout` | `15s` | |

Connections use the worker IP with `ServerName` unset, because kive issues
certificates carrying IP SANs.

Each limit is validated on its own, but what has to fit in the cgroup is their
product: `--max-line-bytes` multiplies the write queue, the in-flight batch and
every tail's line accumulator. The startup log reports the resulting ceiling as
`worst_case_buffer_mb` and warns when it exceeds the memory budget. It is a
ceiling rather than a forecast — real lines are a few hundred bytes, so the
steady state is a small fraction of it — which is why the agent warns instead of
refusing to start.

## Log drivers

Both `json-file` and `local` implement the daemon's `LogReader`, so both work.
This is worth calling out: Coroot tails log *files* and therefore cannot read
`local`, which is exactly what the observability jobs use for themselves.

Drivers that cannot be read back — `none`, `syslog`, `fluentd`, `gelf` — are
detected from the daemon's error, logged once, and remembered, so resync does
not retry them forever. They are counted in `containers_unsupported`.

## Development

```sh
make vet test lint     # unit tests, fake Docker daemon, in-process end to end
make race              # the real gate: the pipeline is entirely concurrent
make build
make image
make integration       # needs KIVE_TEST_CLICKHOUSE_ADDR, otherwise skipped
make smoke             # agent + log spewer + real ClickHouse over TLS
```

`make smoke` builds the agent image itself. On a host whose build container has
no DNS, build the image separately and the compose run will reuse it:

```sh
docker build --network=host -t kive-node-agent:smoke .
docker compose -f test/smoke/docker-compose.yml up --abort-on-container-exit --exit-code-from smoke
```

## Cutover

Retirement order matters. `otel_collector` must outlive Coroot, because Coroot
has nowhere else to send logs and traces:

1. Deploy this agent, writing to ClickHouse, and verify against Observe.
2. Stop `coroot_node_agent`.
3. Stop `otel_collector`.

Companion work in other repos, without which cutover breaks:

- **`kive-sh/observable`** — promote the ClickHouse sidecar to its own job, and
  add a `kive_node_agent` job kit.
- **`kive-go`** — `buildAutoClickHouseDSN` hardcodes the job `otel_collector`,
  the port key `otel_collector_port_clickhouse_https`, and the secret
  `secrets/job/otel_collector/clickhouse_password`. All three must move.

Coroot's traces have no replacement here: `otel.otel_traces` loses its only
producer at step 3. Confirm that is acceptable before taking it.

## Not in this version

eBPF, Coroot's `node_resources_*` / `container_resources_*` series, traces, and
the kive job kit.
