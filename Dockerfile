# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

# syntax=docker/dockerfile:1

ARG BASE_IMAGE=registry.access.redhat.com/ubi9/ubi-minimal:latest

FROM docker.io/library/golang:1.26 AS build
WORKDIR /src

ARG VERSION=dev
ARG COMMIT=unknown

# clang and libbpf are build tools only. bpf2go emits the CO-RE object into
# the binary; the runtime image stays CGO-free and does not contain clang.
RUN apt-get update \
	&& apt-get install -y --no-install-recommends clang llvm libbpf-dev \
	&& rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go generate ./internal/topology/bpf/ \
 && CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags "-s -w \
        -X github.com/kive-sh/kive_node_agent/internal/version.Version=${VERSION} \
        -X github.com/kive-sh/kive_node_agent/internal/version.Commit=${COMMIT}" \
      -o /out/kive-node-agent ./cmd/kive-node-agent

# UBI minimal runtime. The pod stays root: reading /var/run/docker.sock
# requires the socket's group, and that GID differs between hosts.
FROM ${BASE_IMAGE}
COPY --from=build /out/kive-node-agent /usr/local/bin/kive-node-agent
USER 0
ENTRYPOINT ["/usr/local/bin/kive-node-agent"]
