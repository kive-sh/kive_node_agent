# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

# syntax=docker/dockerfile:1

FROM golang:1.26 AS build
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

# distroless/static is the development runtime. When this becomes a kive job it
# moves to the UBI golden base.
#
# The image ships as nonroot, but the compose file runs it as root: reading
# /var/run/docker.sock requires the socket's group, and that GID differs between
# hosts, so baking one in would break on the next node.
FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/kive-node-agent /usr/local/bin/kive-node-agent
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/kive-node-agent"]
