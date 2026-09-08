#!/bin/sh
# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

# Local test stack without docker compose networking (avoids bridge/iptables).
#
#   test/test-stack.sh up
#   test/test-stack.sh down
#   test/test-stack.sh down -v   # also remove volumes
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SMOKE="$ROOT/test/smoke"
PROJECT=kive-node-agent-test

CERT_VOL=${PROJECT}-certs
SPEWER_VOL=${PROJECT}-spewer-state
AGENT_VOL=${PROJECT}-agent-data

CH_NAME=${PROJECT}-clickhouse
AGENT_NAME=${PROJECT}-agent
SPEWER_NAME=kive_test_spewer

gen_certs() {
	docker run --rm --network none \
		-v "${CERT_VOL}:/certs" \
		--entrypoint /bin/sh \
		alpine/openssl:latest -c '
			set -eu
			if [ -f /certs/server.crt ]; then exit 0; fi
			openssl req -x509 -nodes -newkey rsa:2048 -days 3650 \
				-subj "/CN=clickhouse" \
				-addext "subjectAltName=DNS:clickhouse,DNS:localhost,IP:127.0.0.1" \
				-keyout /certs/server.key -out /certs/server.crt
			chmod 0644 /certs/server.key /certs/server.crt
		'
}

wait_clickhouse() {
	i=0
	while [ "$i" -lt 60 ]; do
		if docker exec "$CH_NAME" wget -qO- http://127.0.0.1:8123/ping >/dev/null 2>&1; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	echo "clickhouse did not become healthy within 60s" >&2
	return 1
}

cmd_up() {
	docker build --network=host -t kive-node-agent:test "$ROOT"

	docker volume create "$CERT_VOL" >/dev/null 2>&1 || true
	docker volume create "$SPEWER_VOL" >/dev/null 2>&1 || true
	docker volume create "$AGENT_VOL" >/dev/null 2>&1 || true

	gen_certs

	docker rm -f "$CH_NAME" "$AGENT_NAME" "$SPEWER_NAME" >/dev/null 2>&1 || true

	docker run -d --name "$CH_NAME" --network host \
		-v "${CERT_VOL}:/etc/clickhouse-server/certs:ro" \
		-v "$SMOKE/clickhouse-tls.xml:/etc/clickhouse-server/config.d/tls.xml:ro" \
		-v "$SMOKE/clickhouse-users.xml:/etc/clickhouse-server/users.d/test.xml:ro" \
		--ulimit nofile=262144:262144 \
		clickhouse/clickhouse-server:24.8

	wait_clickhouse

	docker run -d --name "$SPEWER_NAME" --network none --restart unless-stopped \
		--label kive.bucket=test \
		--label kive.job=spewer \
		--label kive.allocation=test-alloc \
		-v "$SMOKE/spewer.sh:/spewer.sh:ro" \
		-v "${SPEWER_VOL}:/state" \
		--log-driver local --log-opt max-size=10m --log-opt max-file=3 \
		alpine:3.20 /bin/sh /spewer.sh

	docker run -d --name "$AGENT_NAME" --network host --pid host \
		-v /var/run/docker.sock:/var/run/docker.sock:ro \
		-v /sys/fs/cgroup:/host/sys/fs/cgroup:ro \
		-v "$SMOKE/clickhouse_password:/secrets/clickhouse_password:ro" \
		-v "${AGENT_VOL}:/data" \
		--user 0:0 \
		--memory 256m --memory-swap 256m \
		-e GOMEMLIMIT=204MiB \
		-e GOMAXPROCS=1 \
		kive-node-agent:test \
		--clickhouse-addr=127.0.0.1:8443 \
		--clickhouse-insecure-skip-verify \
		--listen=0.0.0.0:8080 \
		--container-allowlist='^/docker/kive_test_' \
		--cgroupfs-root=/host/sys/fs/cgroup \
		--batch-timeout=500ms \
		--log-level=debug

	echo "test stack is up"
	echo "  health:  curl http://127.0.0.1:8080/healthz"
	echo "  query:   curl -sk 'https://default:smoketest@127.0.0.1:8443/' --data-binary 'SELECT count() FROM kive.logs'"
}

cmd_down() {
	docker rm -f "$CH_NAME" "$AGENT_NAME" "$SPEWER_NAME" >/dev/null 2>&1 || true
	if [ "${1:-}" = "-v" ]; then
		docker volume rm "$CERT_VOL" "$SPEWER_VOL" "$AGENT_VOL" >/dev/null 2>&1 || true
	fi
	echo "test stack is down"
}

case "${1:-}" in
up) cmd_up ;;
down) cmd_down "${2:-}" ;;
*)
	echo "usage: $0 up|down [-v]" >&2
	exit 1
	;;
esac
