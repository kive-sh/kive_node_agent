// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package topology records which allowlisted process is in which container
// and which process has a TCP connection to which process.
//
// The kernel half is CO-RE eBPF. This package keeps a fixed-size userspace
// map and writes snapshots to ClickHouse. It does not use the log queue.
package topology

// Map caps. The BPF object uses the same limits; keep them together.
const (
	MaxProcesses     = 4096
	MaxFlows         = 8192
	MaxNAT           = 4096
	MaxClosed        = 2048
	MaxEventsPerWake = 256
	RingBytes        = 256 * 1024

	// MapBudgetBytes is the fixed kernel and userspace ceiling added to the
	// startup buffer log. It does not grow with host traffic.
	MapBudgetBytes int64 = RingBytes + MaxProcesses*64 + MaxFlows*96 + MaxNAT*80 + MaxClosed*96

	// MinMemoryMB is the cgroup budget below which topology stays off so the
	// log path keeps the memory.
	MinMemoryMB = 192

	eventBytes = 120
)

// Kind is the BPF event discriminant. Values match topo.c.
type Kind uint8

const (
	KindExec    Kind = 1
	KindExit    Kind = 2
	KindConnect Kind = 3
	KindAccept  Kind = 4
	KindNAT     Kind = 5
	KindClose   Kind = 6
)
