// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"path/filepath"
	"testing"
)

func TestNetDeviceFilter(t *testing.T) {
	for _, name := range []string{
		"eth0", "eth0@if699", "enp2s0", "bond0", "ens1", "p1p1", "eno2", "em1",
		"enx78e7d1ea46da", "enP4p65s0", "enP2p33s0", "enX0", "br0", "vmbr0",
	} {
		if !netDeviceFilter(name) {
			t.Errorf("netDeviceFilter(%q) = false, want true", name)
		}
	}
	for _, name := range []string{
		"lo", "dummy0", "docker0", "kube-ipvs0", "veth1b0c947@if2",
		"flannel.1", "cni0", "lxc00aa@if698",
	} {
		if netDeviceFilter(name) {
			t.Errorf("netDeviceFilter(%q) = true, want false", name)
		}
	}
}

func TestReadNetDevicesFromFixtures(t *testing.T) {
	root := filepath.Join("testdata", "proc")
	addrs := func(name string) ([]string, error) {
		if name == "eth0" {
			return []string{"192.168.1.10"}, nil
		}
		return nil, nil
	}
	devs, err := readNetDevices(root, addrs)
	if err != nil {
		t.Fatal(err)
	}
	if len(devs) != 2 {
		t.Fatalf("interfaces = %d, want 2 (eth0 and ens1)", len(devs))
	}

	byName := map[string]netDeviceSample{}
	for _, d := range devs {
		byName[d.Name] = d
	}

	eth0, ok := byName["eth0"]
	if !ok {
		t.Fatal("eth0 missing")
	}
	if eth0.RxBytes != 1e9 {
		t.Fatalf("eth0 rx bytes = %v, want 1e9", eth0.RxBytes)
	}
	if eth0.TxBytes != 2e9 {
		t.Fatalf("eth0 tx bytes = %v, want 2e9", eth0.TxBytes)
	}
	if eth0.RxPackets != 5e6 {
		t.Fatalf("eth0 rx packets = %v, want 5e6", eth0.RxPackets)
	}
	if eth0.TxPackets != 3e6 {
		t.Fatalf("eth0 tx packets = %v, want 3e6", eth0.TxPackets)
	}
	if eth0.Up != 1 {
		t.Fatalf("eth0 up = %v, want 1", eth0.Up)
	}
	if len(eth0.IPs) != 1 || eth0.IPs[0] != "192.168.1.10" {
		t.Fatalf("eth0 ips = %v, want [192.168.1.10]", eth0.IPs)
	}

	ens1, ok := byName["ens1"]
	if !ok {
		t.Fatal("ens1 missing")
	}
	if ens1.Up != 0 {
		t.Fatalf("ens1 up = %v, want 0", ens1.Up)
	}
	if ens1.RxBytes != 0 || ens1.TxBytes != 0 {
		t.Fatalf("ens1 counters = rx %v tx %v, want 0", ens1.RxBytes, ens1.TxBytes)
	}
}

func TestReadOperStateFromFixtures(t *testing.T) {
	root := filepath.Join("testdata", "proc")
	if got := readOperState(root, "eth0"); got != "up" {
		t.Fatalf("eth0 operstate = %q, want up", got)
	}
	if got := readOperState(root, "ens1"); got != "down" {
		t.Fatalf("ens1 operstate = %q, want down", got)
	}
	if got := readOperState(root, "missing"); got != "" {
		t.Fatalf("missing operstate = %q, want empty", got)
	}
}
