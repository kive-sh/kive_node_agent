// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"net"
	"testing"
	"time"
)

func v4(src string, sport uint16, dst string, dport uint16) Tuple {
	return Tuple{Src: ip4(src), Dst: ip4(dst), SPort: sport, DPort: dport, Family: 4}
}

func ip4(s string) [16]byte {
	var out [16]byte
	copy(out[:4], net.ParseIP(s).To4())
	return out
}

func comm(s string) [16]byte {
	var b [16]byte
	copy(b[:], s)
	return b
}

func connect(pid uint32, cg uint64, name string, tuple Tuple) Event {
	return Event{Kind: KindConnect, PID: pid, Cgroup: cg, Comm: comm(name), Local: tuple}
}

func accept(pid uint32, cg uint64, name string, tuple Tuple) Event {
	return Event{Kind: KindAccept, PID: pid, Cgroup: cg, Comm: comm(name), Local: tuple}
}

func TestDirectReverseMatchIsOneFlow(t *testing.T) {
	s := NewState()
	client := v4("10.0.0.1", 40000, "10.0.0.2", 5432)
	s.Apply(&Event{Kind: KindConnect, PID: 10, Cgroup: 1, Comm: comm("psql"), Local: client})
	s.Apply(&Event{Kind: KindAccept, PID: 20, Cgroup: 2, Comm: comm("postgres"), Local: reverseTuple(client)})

	if _, n := s.Counts(); n != 1 {
		t.Fatalf("flows = %d, want 1", n)
	}
	_, rows, _, ok := s.Take(time.Unix(1, 0), "host", "10.0.0.9")
	if !ok || len(rows) != 1 {
		t.Fatalf("rows = %d ok=%v", len(rows), ok)
	}
	if rows[0].SrcPID != 10 || rows[0].DstPID != 20 {
		t.Fatalf("pids = %d -> %d", rows[0].SrcPID, rows[0].DstPID)
	}
	if rows[0].SrcComm != "psql" || rows[0].DstComm != "postgres" {
		t.Fatalf("comm = %s -> %s", rows[0].SrcComm, rows[0].DstComm)
	}
	if _, _, _, ok := s.Take(time.Unix(2, 0), "host", "10.0.0.9"); ok {
		t.Fatal("unchanged map should not snapshot")
	}
}

func TestNATPublishedPortJoinsBothEnds(t *testing.T) {
	s := NewState()
	s.SetIdent(1, Ident{Bucket: "bkt", Job: "app", Container: "app"})
	s.SetIdent(2, Ident{Bucket: "bkt", Job: "postgres", Container: "postgres"})

	client := v4("10.1.0.2", 40000, "192.168.1.10", 5432)
	reply := v4("10.2.0.3", 5432, "10.1.0.2", 40000)
	s.Apply(&Event{Kind: KindConnect, PID: 10, Cgroup: 1, Comm: comm("app"), Local: client})
	s.Apply(&Event{Kind: KindNAT, Local: client, Reply: reply})
	s.Apply(&Event{Kind: KindAccept, PID: 20, Cgroup: 2, Comm: comm("postgres"), Local: reply})

	if _, n := s.Counts(); n != 1 {
		t.Fatalf("flows = %d, want 1", n)
	}
	_, rows, _, ok := s.Take(time.Unix(1, 0), "w", "192.168.1.10")
	if !ok || len(rows) != 1 {
		t.Fatalf("rows = %d ok=%v", len(rows), ok)
	}
	row := rows[0]
	if row.SrcPID != 10 || row.DstPID != 20 {
		t.Fatalf("pids = %d -> %d", row.SrcPID, row.DstPID)
	}
	if row.SrcBucket != "bkt" || row.SrcContainer != "app" || row.DstContainer != "postgres" {
		t.Fatalf("identity = %+v", row)
	}
	if row.DstAddr != "192.168.1.10" || row.DstPort != 5432 {
		t.Fatalf("client dest = %s:%d", row.DstAddr, row.DstPort)
	}
}

func TestOutgoingExternalHasEmptyDest(t *testing.T) {
	s := NewState()
	s.SetIdent(1, Ident{Bucket: "bkt", Job: "app", Container: "app"})
	tuple := v4("10.0.0.1", 41000, "1.2.3.4", 443)
	ev := connect(10, 1, "curl", tuple)
	s.Apply(&ev)

	_, rows, _, ok := s.Take(time.Unix(1, 0), "w", "10.0.0.8")
	if !ok || len(rows) != 1 {
		t.Fatalf("rows = %d ok=%v", len(rows), ok)
	}
	if rows[0].SrcPID != 10 || rows[0].DstPID != 0 || rows[0].DstContainer != "" {
		t.Fatalf("row = %+v", rows[0])
	}
	if rows[0].DstAddr != "1.2.3.4" || rows[0].DstPort != 443 {
		t.Fatalf("dest = %s:%d", rows[0].DstAddr, rows[0].DstPort)
	}
	if rows[0].SrcBucket != "bkt" {
		t.Fatalf("bucket = %q", rows[0].SrcBucket)
	}
}

func TestIncomingAcceptHasEmptySource(t *testing.T) {
	s := NewState()
	s.SetIdent(2, Ident{Bucket: "bkt", Job: "postgres", Container: "postgres"})
	// Server socket: local container address, remote external client.
	tuple := v4("10.2.0.3", 5432, "203.0.113.8", 51515)
	ev := accept(20, 2, "postgres", tuple)
	s.Apply(&ev)

	_, rows, _, ok := s.Take(time.Unix(1, 0), "w", "10.0.0.8")
	if !ok || len(rows) != 1 {
		t.Fatalf("rows = %d ok=%v", len(rows), ok)
	}
	if rows[0].SrcPID != 0 || rows[0].SrcContainer != "" {
		t.Fatalf("source = %+v", rows[0])
	}
	if rows[0].DstPID != 20 || rows[0].DstBucket != "bkt" || rows[0].DstContainer != "postgres" {
		t.Fatalf("dest = %+v", rows[0])
	}
	if rows[0].SrcAddr != "203.0.113.8" || rows[0].SrcPort != 51515 {
		t.Fatalf("external = %s:%d", rows[0].SrcAddr, rows[0].SrcPort)
	}
	if rows[0].DstAddr != "10.2.0.3" || rows[0].DstPort != 5432 {
		t.Fatalf("local = %s:%d", rows[0].DstAddr, rows[0].DstPort)
	}
}

func TestProcessBelongsToContainerAndBucket(t *testing.T) {
	s := NewState()
	s.SetIdent(7, Ident{Bucket: "bkt", Job: "postgres", Allocation: "a1", Container: "pg"})
	ev := Event{Kind: KindExec, PID: 20, PPID: 1, Cgroup: 7, Comm: comm("postgres")}
	s.Apply(&ev)

	procs, _, _, ok := s.Take(time.Unix(5, 0), "worker", "10.0.0.8")
	if !ok || len(procs) != 1 {
		t.Fatalf("procs = %+v ok=%v", procs, ok)
	}
	got := procs[0]
	if got.PID != 20 || got.PPID != 1 || got.Comm != "postgres" {
		t.Fatalf("process = %+v", got)
	}
	if got.Bucket != "bkt" || got.Job != "postgres" || got.Container != "pg" || got.Cgroup != 7 {
		t.Fatalf("identity = %+v", got)
	}
}

func TestCloseIsReportedOnce(t *testing.T) {
	s := NewState()
	tuple := v4("10.0.0.1", 40000, "10.0.0.2", 80)
	ev := connect(3, 1, "curl", tuple)
	s.Apply(&ev)
	s.Apply(&Event{Kind: KindClose, Local: tuple})

	_, rows, _, ok := s.Take(time.Unix(1, 0), "w", "10.0.0.8")
	if !ok || len(rows) != 1 || rows[0].SrcPID != 3 {
		t.Fatalf("closed sample = %+v ok=%v", rows, ok)
	}
	if _, n := s.Counts(); n != 0 {
		t.Fatalf("live flows = %d, want 0", n)
	}
	if _, _, _, ok := s.Take(time.Unix(2, 0), "w", "10.0.0.8"); ok {
		t.Fatal("closed flow should not be sampled again")
	}
}

func TestEmptySampleUsesAPIDZeroMarker(t *testing.T) {
	s := NewState()
	s.SetIdent(1, Ident{Bucket: "bkt", Container: "app"})
	ev := Event{Kind: KindExec, PID: 4, Cgroup: 1, Comm: comm("app")}
	s.Apply(&ev)
	s.Apply(&Event{Kind: KindExit, PID: 4})

	procs, _, _, ok := s.Take(time.Unix(1, 0), "worker", "10.0.0.8")
	if !ok {
		t.Fatal("exit should change the map")
	}
	if len(procs) != 1 || procs[0].PID != 0 || procs[0].Host != "worker" {
		t.Fatalf("marker = %+v", procs)
	}
}
