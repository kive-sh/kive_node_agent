// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import "time"

// Ident is the container metadata stamped from Docker labels.
type Ident struct {
	Bucket     string
	Job        string
	Allocation string
	Container  string
}

// ProcessRow is one kive.processes record.
type ProcessRow struct {
	Timestamp  time.Time
	Bucket     string
	Job        string
	Allocation string
	Host       string
	SourceIP   string
	Container  string
	Cgroup     uint64
	PID        uint32
	PPID       uint32
	Comm       string
}

// ConnRow is one kive.connections record. Direction is client to server.
// An empty source pid is an incoming flow from outside this worker. An empty
// destination pid is an outgoing flow that leaves this worker.
type ConnRow struct {
	Timestamp time.Time
	Host      string
	SourceIP  string

	SrcBucket     string
	SrcJob        string
	SrcAllocation string
	SrcContainer  string
	SrcPID        uint32
	SrcComm       string

	DstBucket     string
	DstJob        string
	DstAllocation string
	DstContainer  string
	DstPID        uint32
	DstComm       string

	SrcAddr string
	SrcPort uint16
	DstAddr string
	DstPort uint16
	Proto   string
}

type side struct {
	pid    uint32
	ppid   uint32
	comm   string
	cgroup uint64
	tuple  Tuple
}

type flow struct {
	client side
	server side
}

type flowID uint64

// State is the fixed-size process and connection map.
type State struct {
	idents map[uint64]*Ident
	comms  map[[16]byte]string

	procs map[uint32]*side
	flows map[flowID]*flow
	next  flowID

	byClient map[Tuple]flowID
	byServer map[Tuple]flowID
	nat      map[Tuple]Tuple
	rev      map[Tuple]Tuple

	closed   []flow
	changed  bool
	overflow uint64
}

// NewState returns an empty map with its caps preallocated.
func NewState() *State {
	return &State{
		idents:   make(map[uint64]*Ident),
		comms:    make(map[[16]byte]string),
		procs:    make(map[uint32]*side, 64),
		flows:    make(map[flowID]*flow, 64),
		byClient: make(map[Tuple]flowID),
		byServer: make(map[Tuple]flowID),
		nat:      make(map[Tuple]Tuple),
		rev:      make(map[Tuple]Tuple),
		closed:   make([]flow, 0, 64),
	}
}

// Overflow is the number of processes, flows, NAT entries, or closed flows
// dropped because a cap was full, plus ring drops are added by the collector.
func (s *State) Overflow() uint64 { return s.overflow }

// Counts reports the live process and connection totals.
func (s *State) Counts() (processes, connections int) {
	return len(s.procs), len(s.flows)
}

// SetIdent records the container behind a cgroup id. Equal updates are ignored
// so a resync does not force a ClickHouse insert.
func (s *State) SetIdent(cgroup uint64, id Ident) {
	if cgroup == 0 {
		return
	}
	old := s.idents[cgroup]
	if old != nil && *old == id {
		return
	}
	cp := id
	s.idents[cgroup] = &cp
	s.changed = true
}

// Retain drops processes and flows whose cgroup is no longer allowlisted.
// A zero cgroup is the unknown side of an external flow and is kept while the
// other side remains.
func (s *State) Retain(keep map[uint64]struct{}) {
	for cg := range s.idents {
		if _, ok := keep[cg]; !ok {
			delete(s.idents, cg)
			s.changed = true
		}
	}
	for pid, p := range s.procs {
		if _, ok := keep[p.cgroup]; !ok {
			delete(s.procs, pid)
			s.changed = true
		}
	}
	for id, f := range s.flows {
		if f.client.cgroup != 0 && !sideKept(f.client.cgroup, keep) {
			if !f.client.tuple.zero() {
				delete(s.byClient, f.client.tuple)
			}
			f.client = side{}
			s.changed = true
		}
		if f.server.cgroup != 0 && !sideKept(f.server.cgroup, keep) {
			if !f.server.tuple.zero() {
				delete(s.byServer, f.server.tuple)
			}
			f.server = side{}
			s.changed = true
		}
		if f.client.pid == 0 && f.server.pid == 0 {
			delete(s.flows, id)
		}
	}
}

func sideKept(cg uint64, keep map[uint64]struct{}) bool {
	if cg == 0 {
		return false
	}
	_, ok := keep[cg]
	return ok
}

// Apply folds one BPF event into the map.
func (s *State) Apply(ev *Event) {
	if ev == nil {
		return
	}
	switch ev.Kind {
	case KindExec:
		s.upsertProc(ev)
	case KindExit:
		s.exitProc(ev.PID)
	case KindConnect:
		s.addConnect(ev)
	case KindAccept:
		s.addAccept(ev)
	case KindNAT:
		s.addNAT(ev.Local, ev.Reply)
	case KindClose:
		s.addClose(ev.Local)
	}
}

func (s *State) upsertProc(ev *Event) {
	if ev.PID == 0 {
		return
	}
	comm := s.internComm(ev.Comm)
	if p, ok := s.procs[ev.PID]; ok {
		if p.comm == comm && p.ppid == ev.PPID && p.cgroup == ev.Cgroup {
			return
		}
		p.comm = comm
		p.ppid = ev.PPID
		p.cgroup = ev.Cgroup
		s.changed = true
		return
	}
	if len(s.procs) >= MaxProcesses {
		s.overflow++
		return
	}
	s.procs[ev.PID] = &side{pid: ev.PID, ppid: ev.PPID, comm: comm, cgroup: ev.Cgroup}
	s.changed = true
}

func (s *State) exitProc(pid uint32) {
	if pid == 0 {
		return
	}
	if _, ok := s.procs[pid]; ok {
		delete(s.procs, pid)
		s.changed = true
	}
	var drop []flowID
	for id, f := range s.flows {
		if f.client.pid == pid || f.server.pid == pid {
			drop = append(drop, id)
		}
	}
	for _, id := range drop {
		s.closeID(id)
	}
}

func (s *State) addConnect(ev *Event) {
	if ev.Local.zero() {
		return
	}
	client := s.sideFrom(ev, ev.Local)
	if id, ok := s.byClient[ev.Local]; ok {
		s.flows[id].client = client
		s.changed = true
		s.tryJoin(ev.Local, s.nat[ev.Local])
		return
	}
	if id, ok := s.byServer[reverseTuple(ev.Local)]; ok {
		s.attachClient(id, client)
		return
	}
	if reply, ok := s.nat[ev.Local]; ok {
		if id, ok := s.byServer[reply]; ok {
			s.attachClient(id, client)
			return
		}
	}
	if len(s.flows) >= MaxFlows {
		s.overflow++
		return
	}
	s.addFlow(&flow{client: client})
}

func (s *State) addAccept(ev *Event) {
	if ev.Local.zero() {
		return
	}
	server := s.sideFrom(ev, ev.Local)
	if id, ok := s.byServer[ev.Local]; ok {
		s.flows[id].server = server
		s.changed = true
		if orig, ok := s.rev[ev.Local]; ok {
			s.tryJoin(orig, ev.Local)
		}
		return
	}
	if id, ok := s.byClient[reverseTuple(ev.Local)]; ok {
		s.attachServer(id, server)
		return
	}
	if orig, ok := s.rev[ev.Local]; ok {
		if id, ok := s.byClient[orig]; ok {
			s.attachServer(id, server)
			return
		}
	}
	if len(s.flows) >= MaxFlows {
		s.overflow++
		return
	}
	s.addFlow(&flow{server: server})
}

func (s *State) addNAT(orig, reply Tuple) {
	if orig.zero() || reply.zero() {
		return
	}
	if prev, ok := s.nat[orig]; ok && prev == reply {
		s.tryJoin(orig, reply)
		return
	}
	if _, ok := s.nat[orig]; !ok && len(s.nat) >= MaxNAT {
		s.overflow++
		return
	}
	s.nat[orig] = reply
	s.rev[reply] = orig
	s.changed = true
	s.tryJoin(orig, reply)
}

func (s *State) addClose(tuple Tuple) {
	if tuple.zero() {
		return
	}
	if id, ok := s.byClient[tuple]; ok {
		s.closeID(id)
		return
	}
	if id, ok := s.byServer[tuple]; ok {
		s.closeID(id)
	}
}

func (s *State) sideFrom(ev *Event, tuple Tuple) side {
	return side{
		pid:    ev.PID,
		ppid:   ev.PPID,
		comm:   s.internComm(ev.Comm),
		cgroup: ev.Cgroup,
		tuple:  tuple,
	}
}

func (s *State) addFlow(f *flow) flowID {
	s.next++
	id := s.next
	s.flows[id] = f
	s.index(id, f)
	s.changed = true
	return id
}

func (s *State) index(id flowID, f *flow) {
	if !f.client.tuple.zero() {
		s.byClient[f.client.tuple] = id
	}
	if !f.server.tuple.zero() {
		s.byServer[f.server.tuple] = id
	}
}

func (s *State) attachClient(id flowID, client side) {
	f := s.flows[id]
	f.client = client
	if !client.tuple.zero() {
		s.byClient[client.tuple] = id
	}
	s.changed = true
}

func (s *State) attachServer(id flowID, server side) {
	f := s.flows[id]
	f.server = server
	if !server.tuple.zero() {
		s.byServer[server.tuple] = id
	}
	s.changed = true
}

func (s *State) tryJoin(orig, reply Tuple) {
	if orig.zero() || reply.zero() {
		return
	}
	cid, cok := s.byClient[orig]
	sid, sok := s.byServer[reply]
	if !cok || !sok || cid == sid {
		return
	}
	cf := s.flows[cid]
	sf := s.flows[sid]
	cf.server = sf.server
	if !sf.server.tuple.zero() {
		s.byServer[sf.server.tuple] = cid
	}
	delete(s.flows, sid)
	s.changed = true
}

func (s *State) closeID(id flowID) {
	f := s.flows[id]
	if f == nil {
		return
	}
	if !f.client.tuple.zero() {
		delete(s.byClient, f.client.tuple)
	}
	if !f.server.tuple.zero() {
		delete(s.byServer, f.server.tuple)
	}
	delete(s.flows, id)
	s.pushClosed(*f)
	s.changed = true
}

func (s *State) pushClosed(f flow) {
	if len(s.closed) >= MaxClosed {
		copy(s.closed, s.closed[1:])
		s.closed = s.closed[:len(s.closed)-1]
		s.overflow++
	}
	s.closed = append(s.closed, f)
}

func (s *State) internComm(b [16]byte) string {
	if v, ok := s.comms[b]; ok {
		return v
	}
	v := commString(b)
	if len(s.comms) < MaxProcesses {
		s.comms[b] = v
	}
	return v
}

func commString(b [16]byte) string {
	n := 0
	for n < len(b) && b[n] != 0 {
		n++
	}
	return string(b[:n])
}

// Take copies the current sample when the map has changed. Closed flows since
// the previous successful take are included once. On insert failure the caller
// passes them back to Restore.
func (s *State) Take(now time.Time, host, sourceIP string) (procs []ProcessRow, conns []ConnRow, closed []flow, ok bool) {
	if !s.changed {
		return nil, nil, nil, false
	}
	procs = make([]ProcessRow, 0, len(s.procs))
	for _, p := range s.procs {
		procs = append(procs, s.processRow(now, host, sourceIP, p))
	}
	if len(procs) == 0 {
		procs = append(procs, ProcessRow{Timestamp: now, Host: host, SourceIP: sourceIP})
	}
	conns = make([]ConnRow, 0, len(s.flows)+len(s.closed))
	for _, f := range s.flows {
		conns = append(conns, s.connRow(now, host, sourceIP, f))
	}
	for i := range s.closed {
		conns = append(conns, s.connRow(now, host, sourceIP, &s.closed[i]))
	}
	closed = append([]flow(nil), s.closed...)
	s.closed = s.closed[:0]
	s.changed = false
	return procs, conns, closed, true
}

// Restore puts a failed snapshot's closed flows back and marks the map dirty
// so the next tick sends a fresh sample.
func (s *State) Restore(closed []flow) {
	s.changed = true
	for i := range closed {
		s.pushClosed(closed[i])
	}
}

func (s *State) processRow(now time.Time, host, sourceIP string, p *side) ProcessRow {
	row := ProcessRow{
		Timestamp: now,
		Host:      host,
		SourceIP:  sourceIP,
		Cgroup:    p.cgroup,
		PID:       p.pid,
		PPID:      p.ppid,
		Comm:      p.comm,
	}
	if id := s.idents[p.cgroup]; id != nil {
		row.Bucket = id.Bucket
		row.Job = id.Job
		row.Allocation = id.Allocation
		row.Container = id.Container
	}
	return row
}

func (s *State) connRow(now time.Time, host, sourceIP string, f *flow) ConnRow {
	row := ConnRow{
		Timestamp: now,
		Host:      host,
		SourceIP:  sourceIP,
		Proto:     "tcp",
	}
	fillSide(&row.SrcBucket, &row.SrcJob, &row.SrcAllocation, &row.SrcContainer, &row.SrcPID, &row.SrcComm, s.idents, f.client)
	fillSide(&row.DstBucket, &row.DstJob, &row.DstAllocation, &row.DstContainer, &row.DstPID, &row.DstComm, s.idents, f.server)
	switch {
	case !f.client.tuple.zero():
		row.SrcAddr = f.client.tuple.srcIP()
		row.SrcPort = f.client.tuple.SPort
		row.DstAddr = f.client.tuple.dstIP()
		row.DstPort = f.client.tuple.DPort
	case !f.server.tuple.zero():
		row.SrcAddr = f.server.tuple.dstIP()
		row.SrcPort = f.server.tuple.DPort
		row.DstAddr = f.server.tuple.srcIP()
		row.DstPort = f.server.tuple.SPort
	}
	return row
}

func fillSide(bucket, job, alloc, container *string, pid *uint32, comm *string, idents map[uint64]*Ident, sd side) {
	*pid = sd.pid
	*comm = sd.comm
	if id := idents[sd.cgroup]; id != nil {
		*bucket = id.Bucket
		*job = id.Job
		*alloc = id.Allocation
		*container = id.Container
	}
}
