// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package bpf

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestEmbeddedObjectParses(t *testing.T) {
	spec, err := loadTopo()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"sched_process_exec",
		"sched_process_exit",
		"tcp_v4_connect_enter",
		"tcp_v4_connect_exit",
		"tcp_v6_connect_enter",
		"tcp_v6_connect_exit",
		"inet_csk_accept_exit",
		"tcp_close_enter",
		"nf_nat_setup_info_exit",
	} {
		if spec.Programs[name] == nil {
			t.Errorf("missing program %s", name)
		}
	}
}

func TestCORERelocatesAgainstHostBTF(t *testing.T) {
	if _, err := os.Stat("/sys/kernel/btf/vmlinux"); err != nil {
		t.Skip(err)
	}
	objs := &topoObjects{}
	err := loadTopoObjects(objs, nil)
	if err == nil {
		_ = objs.Close()
		return
	}
	_ = objs.Close()
	msg := err.Error()
	if strings.Contains(msg, "relocation") || strings.Contains(msg, "CO-RE") || strings.Contains(msg, "bad reloc") {
		t.Fatal(err)
	}
	if errors.Is(err, os.ErrPermission) || strings.Contains(msg, "operation not permitted") || strings.Contains(msg, "permission denied") {
		t.Skip(err)
	}
	// Loading can fail closed without privileges before the kernel accepts the
	// program. Any other error means the object itself is wrong.
	if os.Getuid() != 0 {
		t.Skip(err)
	}
	t.Fatal(err)
}

func TestLoadAttachesWhenPrivileged(t *testing.T) {
	if os.Getuid() != 0 {
		t.Skip("root required to attach bpf")
	}
	if _, err := os.Stat("/sys/kernel/btf/vmlinux"); err != nil {
		t.Skip(err)
	}
	prog, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	defer prog.Close()
	if err := prog.Attach(); err != nil {
		t.Fatal(err)
	}
}
