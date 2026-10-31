// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"encoding/binary"
	"errors"
	"net"
)

// Tuple is one socket's local and remote address. Family 0 means the side
// was not observed.
type Tuple struct {
	Src    [16]byte
	Dst    [16]byte
	SPort  uint16
	DPort  uint16
	Family uint8
}

func (t Tuple) zero() bool { return t.Family == 0 }

func (t Tuple) srcIP() string { return formatIP(t.Family, t.Src) }
func (t Tuple) dstIP() string { return formatIP(t.Family, t.Dst) }

func formatIP(family uint8, addr [16]byte) string {
	switch family {
	case 4:
		return net.IPv4(addr[0], addr[1], addr[2], addr[3]).String()
	case 6:
		return net.IP(addr[:]).String()
	default:
		return ""
	}
}

func reverseTuple(t Tuple) Tuple {
	return Tuple{Src: t.Dst, Dst: t.Src, SPort: t.DPort, DPort: t.SPort, Family: t.Family}
}

// Event is one ring-buffer record. The collector reuses a single value.
type Event struct {
	Kind   Kind
	Cgroup uint64
	PID    uint32
	PPID   uint32
	Comm   [16]byte
	Local  Tuple
	Reply  Tuple
}

// Decode fills ev from a packed BPF event. The destination is reused so a
// wake does not allocate an event value.
func Decode(b []byte, ev *Event) error {
	if ev == nil {
		return errors.New("topology: nil event")
	}
	if len(b) < eventBytes {
		return errors.New("topology: short event")
	}
	*ev = Event{}
	ev.Cgroup = binary.LittleEndian.Uint64(b[0:8])
	ev.PID = binary.LittleEndian.Uint32(b[8:12])
	ev.PPID = binary.LittleEndian.Uint32(b[12:16])
	ev.Kind = Kind(b[16])
	copy(ev.Comm[:], b[24:40])
	ev.Local = decodeTuple(b[40:80])
	ev.Reply = decodeTuple(b[80:120])
	return nil
}

func decodeTuple(b []byte) Tuple {
	var t Tuple
	copy(t.Src[:], b[0:16])
	copy(t.Dst[:], b[16:32])
	t.SPort = binary.LittleEndian.Uint16(b[32:34])
	t.DPort = binary.LittleEndian.Uint16(b[34:36])
	t.Family = b[36]
	return t
}
