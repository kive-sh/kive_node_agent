# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w \
  -X github.com/kive-sh/kive_node_agent/internal/version.Version=$(VERSION) \
  -X github.com/kive-sh/kive_node_agent/internal/version.Commit=$(COMMIT)

.PHONY: all build test race vet lint fmt tidy license-check image image-ghcr integration smoke smoke-down test-up test-down test-integration clean generate ensure-bpf

all: vet test build

# clang and libbpf headers compile the CO-RE object. The Go files are not
# committed; CI and the image build regenerate them.
generate:
	go generate ./internal/topology/bpf/

ensure-bpf:
	@if [ ! -f internal/topology/bpf/topo_bpfel.go ]; then $(MAKE) generate; fi

build: ensure-bpf
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/kive-node-agent ./cmd/kive-node-agent

test: ensure-bpf
	go test ./...

# The pipeline is entirely concurrent, so the race detector is the real gate.
race: ensure-bpf
	go test -race ./...

vet: ensure-bpf
	go vet ./...

lint: ensure-bpf
	golangci-lint run

fmt:
	gofmt -w $(shell find . -name '*.go' -not -path './vendor/*')

tidy:
	go mod tidy

license-check:
	sh scripts/license-check.sh

image:
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) -t kive-node-agent:$(VERSION) .

image-ghcr:
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) -t ghcr.io/kive-sh/kive_node_agent:$(VERSION) .

# Schema, insert, and the Observe guided query against a real ClickHouse.
# Skipped unless KIVE_TEST_CLICKHOUSE_ADDR points at a server.
integration:
	go test -tags integration ./test/integration/...

# Local test stack (ClickHouse + spewer + agent). Stays up until torn down.
# Uses plain docker run so broken bridge/iptables never blocks startup.
test-up:
	sh test/test-stack.sh up

test-down:
	sh test/test-stack.sh down -v

# Runs integration tests against the local test stack. Start it with test-up first.
test-integration:
	KIVE_TEST_CLICKHOUSE_ADDR=127.0.0.1:8123 \
	KIVE_TEST_METRICS_URL=http://127.0.0.1:8080/metrics \
	go test -tags integration ./test/integration/...

# End-to-end check against a real ClickHouse and a log-spewing container.
smoke:
	docker compose -f test/smoke/docker-compose.yml up --build --abort-on-container-exit --exit-code-from smoke

smoke-down:
	docker compose -f test/smoke/docker-compose.yml down -v

clean:
	rm -rf bin
