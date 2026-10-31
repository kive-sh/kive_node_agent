// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package bpf

// Generate the CO-RE object. clang and libbpf headers are required
// (libbpf-dev / libbpf-devel). Output is not committed; make generate
// rebuilds it and stamps the license header the checker expects.
//
//go:generate go run github.com/cilium/ebpf/cmd/bpf2go -tags linux topo src/topo.c -- -O2 -g -Wall -Werror -I/usr/include -I/usr/include/x86_64-linux-gnu
//go:generate sh ../../../scripts/stamp-bpf.sh
