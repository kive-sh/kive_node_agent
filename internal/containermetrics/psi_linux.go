// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"os"
	"strconv"
	"strings"
)

type psiStats struct {
	CPUSome     float64
	CPUFull     float64
	MemorySome  float64
	MemoryFull  float64
	IOSome      float64
	IOFull      float64
}

func readPSI(cgroupRoot string, cg *cgroupPaths) (*psiStats, error) {
	if cg.v2 == "" {
		return nil, os.ErrNotExist
	}
	stats := &psiStats{}
	for _, controller := range []struct {
		name string
		set  func(*psiStats, pressureTotals)
	}{
		{"cpu", func(s *psiStats, p pressureTotals) { s.CPUSome, s.CPUFull = p.some, p.full }},
		{"memory", func(s *psiStats, p pressureTotals) { s.MemorySome, s.MemoryFull = p.some, p.full }},
		{"io", func(s *psiStats, p pressureTotals) { s.IOSome, s.IOFull = p.some, p.full }},
	} {
		p, err := readPressure(cgroupPath(cgroupRoot, cg.v2, controller.name+".pressure"))
		if err != nil {
			return nil, err
		}
		controller.set(stats, p)
	}
	return stats, nil
}

type pressureTotals struct {
	some float64
	full float64
}

func readPressure(filePath string) (pressureTotals, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return pressureTotals{}, err
	}
	pressure := pressureTotals{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}
		kind := parts[0]
		for _, p := range parts[1:] {
			if !strings.HasPrefix(p, "total=") {
				continue
			}
			v, err := strconv.ParseUint(strings.TrimPrefix(p, "total="), 10, 64)
			if err != nil {
				return pressureTotals{}, err
			}
			switch kind {
			case "some":
				pressure.some = float64(v) / 1e6
			case "full":
				pressure.full = float64(v) / 1e6
			}
			break
		}
	}
	return pressure, nil
}
