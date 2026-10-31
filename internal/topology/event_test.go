// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"encoding/binary"
	"testing"
)

func TestDecodeRoundTripLayout(t *testing.T) {
	raw := make([]byte, eventBytes)
	binary.LittleEndian.PutUint64(raw[0:8], 42)
	binary.LittleEndian.PutUint32(raw[8:12], 7)
	binary.LittleEndian.PutUint32(raw[12:16], 1)
	raw[16] = byte(KindConnect)
	copy(raw[24:40], "postgres")
	raw[40] = 10
	raw[41] = 0
	raw[42] = 0
	raw[43] = 1
	raw[56] = 192
	raw[57] = 168
	raw[58] = 1
	raw[59] = 10
	binary.LittleEndian.PutUint16(raw[72:74], 40000)
	binary.LittleEndian.PutUint16(raw[74:76], 5432)
	raw[76] = 4

	var ev Event
	if err := Decode(raw, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Kind != KindConnect || ev.Cgroup != 42 || ev.PID != 7 || ev.PPID != 1 {
		t.Fatalf("identity = %+v", ev)
	}
	if commString(ev.Comm) != "postgres" {
		t.Fatalf("comm = %q", commString(ev.Comm))
	}
	if ev.Local.srcIP() != "10.0.0.1" || ev.Local.dstIP() != "192.168.1.10" {
		t.Fatalf("tuple = %s -> %s", ev.Local.srcIP(), ev.Local.dstIP())
	}
	if ev.Local.SPort != 40000 || ev.Local.DPort != 5432 {
		t.Fatalf("ports = %d -> %d", ev.Local.SPort, ev.Local.DPort)
	}
	if err := Decode(raw[:10], &ev); err == nil {
		t.Fatal("short event should fail")
	}
}
