// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package nodemetrics

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/prometheus/procfs"
)

// netDeviceFilterRe matches physical and bridge interfaces; excludes docker,
// cni, veth, and loopback so dashboard sum(rate(...)) does not double-count.
var netDeviceFilterRe = regexp.MustCompile(`^(en(p\d+)?p\d+s\d+(f\d+)?|eth\d+|eno\d+|ens\d+|em\d+|bond\d+|p\d+p\d+|enx[0-9a-f]+|br\d+|vmbr\d+)`)

func netDeviceFilter(name string) bool {
	return netDeviceFilterRe.MatchString(strings.ToLower(name))
}

type netDeviceSample struct {
	Name      string
	Up        float64
	RxBytes   float64
	TxBytes   float64
	RxPackets float64
	TxPackets float64
	IPs       []string
}

type interfaceAddrsFunc func(name string) ([]string, error)

func defaultInterfaceAddrs(name string) ([]string, error) {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return nil, err
	}
	addrs, err := iface.Addrs()
	if err != nil {
		return nil, err
	}
	var ips []string
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipNet.IP
		if ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsLinkLocalMulticast() {
			continue
		}
		ips = append(ips, ip.String())
	}
	return ips, nil
}

func readNetDevices(procRoot string, addrs interfaceAddrsFunc) ([]netDeviceSample, error) {
	fs, err := procfs.NewFS(procRoot)
	if err != nil {
		return nil, fmt.Errorf("procfs root %q: %w", procRoot, err)
	}

	var netdev procfs.NetDev
	p, procErr := fs.Proc(1)
	if procErr == nil {
		netdev, err = p.NetDev()
	}
	if procErr != nil || err != nil || len(netdev) == 0 {
		netdev, err = fs.NetDev()
	}
	if err != nil {
		return nil, fmt.Errorf("read net/dev: %w", err)
	}

	var out []netDeviceSample
	for name, line := range netdev {
		if !netDeviceFilter(name) {
			continue
		}
		dev := netDeviceSample{
			Name:      name,
			RxBytes:   float64(line.RxBytes),
			TxBytes:   float64(line.TxBytes),
			RxPackets: float64(line.RxPackets),
			TxPackets: float64(line.TxPackets),
		}
		if readOperState(procRoot, name) == "up" {
			dev.Up = 1
		}
		if addrs != nil {
			ips, err := addrs(name)
			if err == nil {
				dev.IPs = ips
			}
		}
		out = append(out, dev)
	}
	return out, nil
}

func readOperState(procRoot, iface string) string {
	for _, path := range []string{
		filepath.Join(procRoot, "1", "root", "sys", "class", "net", iface, "operstate"),
		filepath.Join("/sys", "class", "net", iface, "operstate"),
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		return strings.TrimSpace(string(data))
	}
	return ""
}
