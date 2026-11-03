// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package topology

import (
	"context"
	"errors"
	"os"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/cilium/ebpf/ringbuf"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"

	"github.com/kive-sh/kive_node_agent/internal/dockerlogs"
	"github.com/kive-sh/kive_node_agent/internal/dockerutil"
	"github.com/kive-sh/kive_node_agent/internal/enrich"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
	"github.com/kive-sh/kive_node_agent/internal/topology/bpf"
)

// Collector keeps the process and connection map and inserts snapshots.
type Collector struct {
	state    *State
	exp      *Exporter
	prog     *bpf.Program
	docker   *client.Client
	allow    *regexp.Regexp
	procRoot string
	cgroup   string
	interval time.Duration
	resync   time.Duration
	host     string
	sourceIP string
	maxLabel int
	metrics  *metrics.Metrics
	log      logger
	selfID   string
	ev       Event
}

// Start loads eBPF, seeds already-running processes, then attaches the programs.
func Start(ctx context.Context, opts Options) (*Collector, error) {
	prog, err := bpf.Load()
	if err != nil {
		return nil, err
	}
	var log logger = discardLog{}
	if opts.Log != nil {
		log = opts.Log
	}
	c := &Collector{
		state:    NewState(),
		exp:      NewExporter(opts.Conn, opts.Database, opts.Timeout),
		prog:     prog,
		docker:   opts.Docker,
		allow:    opts.Allowlist,
		procRoot: opts.ProcRoot,
		cgroup:   opts.CgroupRoot,
		interval: opts.Interval,
		resync:   opts.Resync,
		host:     opts.Host,
		sourceIP: opts.SourceIP,
		maxLabel: opts.MaxLabel,
		metrics:  opts.Metrics,
		log:      log,
		selfID:   dockerutil.SelfContainerID(),
	}
	if c.interval <= 0 {
		c.interval = 30 * time.Second
	}
	if c.resync <= 0 {
		c.resync = time.Minute
	}
	if err := c.sync(ctx); err != nil {
		c.log.Warn("topology seed failed; retrying on the resync interval", "error", err)
	}
	if err := prog.Attach(); err != nil {
		_ = prog.Close()
		return nil, err
	}
	if !prog.NAT {
		c.log.Warn("topology NAT hook did not attach; same-netns flows still join")
	}
	return c, nil
}

// Run reads the ring and inserts a snapshot when the map changes.
// One goroutine owns the map. Each wake handles at most MaxEventsPerWake
// events, then yields.
func (c *Collector) Run(ctx context.Context) {
	if c == nil {
		return
	}
	defer c.flush()
	go func() {
		<-ctx.Done()
		c.prog.Wake()
	}()
	ticker := time.NewTicker(c.interval)
	resync := time.NewTicker(c.resync)
	defer ticker.Stop()
	defer resync.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-resync.C:
			if err := c.sync(ctx); err != nil && ctx.Err() == nil {
				c.log.Warn("topology resync failed", "error", err)
			}
		case <-ticker.C:
			c.flush()
		default:
			if err := c.drain(); err != nil {
				if errors.Is(err, ringbuf.ErrClosed) || ctx.Err() != nil {
					return
				}
				c.log.Warn("topology ring read failed", "error", err)
				return
			}
		}
	}
}

// Close detaches the programs and unblocks Run.
func (c *Collector) Close() error {
	if c == nil || c.prog == nil {
		return nil
	}
	return c.prog.Close()
}

func (c *Collector) drain() error {
	rd := c.prog.Reader()
	rd.SetDeadline(time.Now().Add(time.Second))
	n := 0
	for n < MaxEventsPerWake {
		rec, err := rd.Read()
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
			return err
		}
		if n == 0 {
			rd.SetDeadline(time.Now())
		}
		if err := Decode(rec.RawSample, &c.ev); err != nil {
			continue
		}
		c.state.Apply(&c.ev)
		n++
	}
	c.publish()
	runtime.Gosched()
	return nil
}

func (c *Collector) flush() {
	procs, conns, closed, ok := c.state.Take(time.Now().UTC(), c.host, c.sourceIP)
	c.publish()
	if !ok {
		return
	}
	if err := c.exp.Insert(context.Background(), procs, conns); err != nil {
		c.log.Warn("topology insert failed", "error", err)
		if c.metrics != nil {
			c.metrics.TopologyInsertErr.Add(1)
		}
		c.state.Restore(closed)
		return
	}
}

func (c *Collector) publish() {
	if c.metrics == nil {
		return
	}
	processes, conns := c.state.Counts()
	c.metrics.TopologyProcesses.Set(float64(processes))
	c.metrics.TopologyConns.Set(float64(conns))
	c.metrics.TopologyRingDrops.Set(float64(c.prog.Drops() + c.state.Overflow()))
}

func (c *Collector) sync(ctx context.Context) error {
	if c.docker == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	list, err := c.docker.ContainerList(ctx, container.ListOptions{})
	if err != nil {
		return err
	}
	keep := make(map[uint64]struct{}, len(list))
	for _, ct := range list {
		if ct.State != "running" || dockerutil.IsSelf(ct.ID, c.selfID) {
			continue
		}
		name := containerName(ct.Names)
		if name == "" {
			continue
		}
		if c.allow != nil && !c.allow.MatchString(dockerutil.ResourceID(name)) {
			continue
		}
		inspectCtx, cancelInspect := context.WithTimeout(ctx, 5*time.Second)
		insp, err := c.docker.ContainerInspect(inspectCtx, ct.ID)
		cancelInspect()
		if err != nil || insp.State == nil || !insp.State.Running || insp.State.Pid <= 0 {
			continue
		}
		labels := ct.Labels
		if insp.Config != nil && len(insp.Config.Labels) > 0 {
			labels = insp.Config.Labels
		}
		dir, err := containerCgroupDir(c.procRoot, c.cgroup, insp.State.Pid)
		if err != nil {
			c.log.Warn("topology cgroup lookup failed", "container", name, "error", err)
			continue
		}
		id, err := cgroupID(dir)
		if err != nil {
			c.log.Warn("topology cgroup id failed", "container", name, "error", err)
			continue
		}
		if err := c.prog.SetAllow(id, true); err != nil {
			c.log.Warn("topology allowlist update failed", "container", name, "error", err)
			continue
		}
		keep[id] = struct{}{}
		fields := enrich.FieldsFor(dockerlogs.Container{Name: name, Labels: labels}, enrich.Options{
			MaxValueLength: c.maxLabel,
		})
		c.state.SetIdent(id, Ident{
			Bucket:     fields.Bucket,
			Job:        fields.Job,
			Allocation: fields.Allocation,
			Container:  fields.Container,
		})
		for _, pid := range readCgroupPIDs(dir, insp.State.Pid) {
			ev := Event{Kind: KindExec, Cgroup: id, PID: uint32(pid), PPID: readPPID(c.procRoot, pid)}
			copy(ev.Comm[:], readComm(c.procRoot, pid))
			c.state.Apply(&ev)
		}
	}
	if err := c.prog.PruneAllow(keep); err != nil {
		c.log.Warn("topology allowlist prune failed", "error", err)
	}
	c.state.Retain(keep)
	return nil
}

func containerName(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return strings.TrimPrefix(names[0], "/")
}

type logger interface {
	Info(string, ...any)
	Warn(string, ...any)
}

type discardLog struct{}

func (discardLog) Info(string, ...any) {}
func (discardLog) Warn(string, ...any) {}
