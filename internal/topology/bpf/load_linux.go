// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package bpf

import (
	"errors"
	"fmt"
	"sync"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/cilium/ebpf/ringbuf"
	"github.com/cilium/ebpf/rlimit"
)

// Program is the loaded eBPF collection. Maps can be updated before Attach.
type Program struct {
	objs   *topoObjects
	reader *ringbuf.Reader
	links  []link.Link
	NAT    bool

	wake sync.Once
}

// Load relocates the CO-RE object and loads it. Programs are not attached yet,
// so the caller can seed the allowlist first.
func Load() (*Program, error) {
	_ = rlimit.RemoveMemlock()

	spec, err := loadTopo()
	if err != nil {
		return nil, fmt.Errorf("topology: parse bpf: %w", err)
	}
	objs := &topoObjects{}
	nat := true
	if err := spec.LoadAndAssign(objs, nil); err != nil {
		_ = objs.Close()
		spec, loadErr := loadTopo()
		if loadErr != nil {
			return nil, fmt.Errorf("topology: parse bpf: %w", loadErr)
		}
		delete(spec.Programs, "nf_nat_setup_info_exit")
		objs = &topoObjects{}
		if err2 := spec.LoadAndAssign(objs, nil); err2 != nil {
			_ = objs.Close()
			return nil, fmt.Errorf("topology: load bpf: %w", err)
		}
		nat = false
	}
	rd, err := ringbuf.NewReader(objs.Events)
	if err != nil {
		_ = objs.Close()
		return nil, fmt.Errorf("topology: ring buffer: %w", err)
	}
	return &Program{objs: objs, reader: rd, NAT: nat}, nil
}

// Attach links the programs. A NAT attach failure leaves the rest running.
func (p *Program) Attach() error {
	if p == nil || p.objs == nil {
		return errors.New("topology: bpf program is not loaded")
	}
	type tp struct {
		prog  *ebpf.Program
		group string
		name  string
	}
	tracepoints := []tp{
		{p.objs.SchedProcessExec, "sched", "sched_process_exec"},
		{p.objs.SchedProcessExit, "sched", "sched_process_exit"},
	}
	for _, t := range tracepoints {
		if t.prog == nil {
			return fmt.Errorf("topology: missing program %s", t.name)
		}
		l, err := link.Tracepoint(t.group, t.name, t.prog, nil)
		if err != nil {
			return fmt.Errorf("topology: attach %s: %w", t.name, err)
		}
		p.links = append(p.links, l)
	}
	fentries := []*ebpf.Program{
		p.objs.TcpV4ConnectEnter,
		p.objs.TcpV4ConnectExit,
		p.objs.TcpV6ConnectEnter,
		p.objs.TcpV6ConnectExit,
		p.objs.InetCskAcceptExit,
		p.objs.TcpCloseEnter,
	}
	if p.NAT && p.objs.NfNatSetupInfoExit != nil {
		fentries = append(fentries, p.objs.NfNatSetupInfoExit)
	}
	for _, prog := range fentries {
		if prog == nil {
			return errors.New("topology: missing fentry program")
		}
		l, err := link.AttachTracing(link.TracingOptions{Program: prog})
		if err != nil {
			if prog == p.objs.NfNatSetupInfoExit {
				p.NAT = false
				continue
			}
			return fmt.Errorf("topology: attach tracing program: %w", err)
		}
		p.links = append(p.links, l)
	}
	return nil
}

// SetAllow adds or removes a cgroup id from the kernel allowlist.
func (p *Program) SetAllow(id uint64, allow bool) error {
	if !allow {
		err := p.objs.Allowlist.Delete(id)
		if errors.Is(err, ebpf.ErrKeyNotExist) {
			return nil
		}
		return err
	}
	return p.objs.Allowlist.Put(id, uint8(1))
}

// PruneAllow removes allowlist entries that are no longer in keep.
func (p *Program) PruneAllow(keep map[uint64]struct{}) error {
	var key uint64
	var val uint8
	iter := p.objs.Allowlist.Iterate()
	var drop []uint64
	for iter.Next(&key, &val) {
		if _, ok := keep[key]; !ok {
			drop = append(drop, key)
		}
	}
	if err := iter.Err(); err != nil {
		return err
	}
	for _, id := range drop {
		if err := p.objs.Allowlist.Delete(id); err != nil && !errors.Is(err, ebpf.ErrKeyNotExist) {
			return err
		}
	}
	return nil
}

// Drops is the number of ring or map updates the kernel discarded.
func (p *Program) Drops() uint64 {
	if p == nil || p.objs == nil || p.objs.Drops == nil {
		return 0
	}
	var key uint32
	var val uint64
	if err := p.objs.Drops.Lookup(&key, &val); err != nil {
		return 0
	}
	return val
}

// Reader is the ring buffer of process and connection events.
func (p *Program) Reader() *ringbuf.Reader { return p.reader }

// Wake unblocks a reader waiting on the ring.
func (p *Program) Wake() {
	if p == nil || p.reader == nil {
		return
	}
	p.wake.Do(func() { _ = p.reader.Close() })
}

// Close detaches programs and frees maps.
func (p *Program) Close() error {
	if p == nil {
		return nil
	}
	p.Wake()
	var err error
	for _, l := range p.links {
		err = errors.Join(err, l.Close())
	}
	p.links = nil
	if p.objs != nil {
		err = errors.Join(err, p.objs.Close())
		p.objs = nil
	}
	return err
}
