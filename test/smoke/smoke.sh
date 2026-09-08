#!/bin/sh
# Asserts that the agent ships logs into ClickHouse and that restarting a
# watched container leaves no gap in the spewer's counter.
set -eu

apk add --no-cache curl docker-cli >/dev/null 2>&1

CH="https://default:smoketest@clickhouse:8443/"
TABLE="otel.otel_logs"

ch() {
  curl -sk --fail-with-body "$CH" --data-binary "$1"
}

seq_max() {
  ch "SELECT max(toUInt64OrZero(extract(Body, 'seq=(\\d+)'))) FROM $TABLE WHERE Body LIKE 'seq=%' OR Body LIKE '%seq=%'" | tr -d '\n'
}

wait_for() {
  what="$1"; shift
  i=0
  while [ "$i" -lt 120 ]; do
    if "$@" >/dev/null 2>&1; then
      echo "ok: $what"
      return 0
    fi
    i=$((i + 1))
    sleep 1
  done
  echo "FAIL: timed out waiting for $what" >&2
  return 1
}

echo "--- waiting for the agent to become ready"
wait_for "agent readiness" sh -c 'curl -sf http://agent:8080/healthz'

echo "--- waiting for the agent to create the schema"
wait_for "the logs table" sh -c "curl -sk --fail-with-body '$CH' --data-binary 'EXISTS TABLE $TABLE' | grep -q 1"

echo "--- waiting for the first rows"
wait_for "log rows" sh -c "[ \"\$(curl -sk '$CH' --data-binary 'SELECT count() FROM $TABLE')\" -gt 20 ]"

before=$(seq_max)
echo "--- counter before restart: $before"

echo "--- restarting the watched container"
docker restart kive_smoke_spewer >/dev/null

target=$((before + 30))
echo "--- waiting for the counter to pass $target"
wait_for "the spewer to get past $target" sh -c "[ \"\$(curl -sk '$CH' --data-binary \"SELECT max(toUInt64OrZero(extract(Body, 'seq=(\\\\d+)'))) FROM $TABLE\")\" -ge $target ]"

echo "--- checking for gaps in the sequence"
# Every value from 1 to max must be present. Duplicates are fine: delivery is
# at-least-once by design, and a repeated line is not a failure.
#
# Distinct values are counted against the maximum rather than anti-joining
# against numbers(), because ClickHouse only accepts a constant or a table
# expression on the right of NOT IN.
missing=$(ch "
  SELECT hi - present
  FROM (
    SELECT max(seq) AS hi, uniqExact(seq) AS present
    FROM (
      SELECT toUInt64OrZero(extract(Body, 'seq=(\\d+)')) AS seq
      FROM $TABLE
      WHERE Body LIKE '%seq=%'
    )
    WHERE seq > 0
  )
" | tr -d '\n')

final=$(seq_max)
echo "--- counter after restart: $final, missing: $missing"

if [ "$missing" != "0" ]; then
  echo "FAIL: $missing lines were lost across the container restart" >&2
  ch "
    SELECT number
    FROM numbers(1, $final) AS n
    LEFT ANTI JOIN (
      SELECT DISTINCT toUInt64OrZero(extract(Body, 'seq=(\\d+)')) AS seq FROM $TABLE
    ) AS s ON n.number = s.seq
    ORDER BY number
    LIMIT 20" >&2
  exit 1
fi

echo "--- checking the Observe contract"
# The columns Observe's guided query selects and filters on.
observe=$(ch "
  SELECT count()
  FROM $TABLE
  WHERE lowerUTF8(SeverityText) = 'error'
    AND ResourceAttributes['kive.job'] = 'spewer'
    AND ResourceAttributes['kive.allocation'] = 'smoke-alloc'
    AND LogAttributes['client.address'] != ''
    AND positionCaseInsensitiveUTF8(Body, 'synthetic') > 0
" | tr -d '\n')

if [ "$observe" -lt 1 ]; then
  echo "FAIL: Observe's guided query matched no agent-written rows" >&2
  exit 1
fi
echo "ok: Observe's guided query matched $observe rows"

echo "--- checking stderr attribution"
stderr_rows=$(ch "SELECT count() FROM $TABLE WHERE LogAttributes['log.iostream'] = 'stderr'" | tr -d '\n')
if [ "$stderr_rows" -lt 1 ]; then
  echo "FAIL: no rows were attributed to stderr" >&2
  exit 1
fi

echo "--- checking the agent's own metrics"
metrics=$(curl -sf http://agent:8080/metrics)
for name in kive_log_errors_total kive_node_agent_log_lines_written_total kive_node_agent_tails; do
  echo "$metrics" | grep -q "^$name" || {
    echo "FAIL: /metrics is missing $name" >&2
    exit 1
  }
done

# The agent must never tail itself: that is an unbounded feedback loop.
self_rows=$(ch "SELECT count() FROM $TABLE WHERE ResourceAttributes['container.name'] LIKE '%agent%'" | tr -d '\n')
if [ "$self_rows" != "0" ]; then
  echo "FAIL: the agent ingested $self_rows of its own log lines" >&2
  exit 1
fi

echo
echo "SMOKE TEST PASSED"
