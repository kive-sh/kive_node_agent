// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"golang.org/x/time/rate"

	"github.com/kive-sh/kive_node_agent/internal/backoff"
	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

// Supervisor keeps one tail running per matching container.
type Supervisor struct {
	cli  client.APIClient
	cfg  Config
	cur  *cursor.Store
	sink Sink
	m    *metrics.Metrics
	log  *slog.Logger

	mu          sync.Mutex
	tails       map[string]context.CancelFunc
	unsupported map[string]struct{}

	selfID string
	wg     sync.WaitGroup

	// dockerUp mirrors the docker_up gauge for the readiness probe, which
	// needs a value it can read rather than a metric it can only write.
	dockerUp atomic.Bool
}

// DockerHealthy reports whether the daemon answered the most recent reconcile.
func (s *Supervisor) DockerHealthy() bool { return s.dockerUp.Load() }

// NewSupervisor builds a supervisor. Nothing runs until Run is called.
func NewSupervisor(cli client.APIClient, cfg Config, cur *cursor.Store, sink Sink, m *metrics.Metrics, log *slog.Logger) *Supervisor {
	return &Supervisor{
		cli:         cli,
		cfg:         cfg,
		cur:         cur,
		sink:        sink,
		m:           m,
		log:         log,
		tails:       make(map[string]context.CancelFunc),
		unsupported: make(map[string]struct{}),
	}
}

// Run discovers containers and follows their logs until ctx is cancelled. It
// returns once every tail has stopped, so the caller can safely close the sink
// afterwards knowing no more lines are coming.
func (s *Supervisor) Run(ctx context.Context) error {
	if s.selfID == "" {
		s.selfID = detectSelfID()
	}
	if s.selfID != "" {
		s.log.Info("identified own container", "id", truncateID(s.selfID))
	} else {
		s.log.Warn("could not identify own container; relying on the allowlist to avoid tailing ourselves")
	}

	var watcher sync.WaitGroup
	watcher.Add(1)
	go func() {
		defer watcher.Done()
		s.watchEvents(ctx)
	}()

	// Subscribe before the first listing so a container starting during
	// startup cannot slip between the two. Starting a tail twice is harmless.
	s.sync(ctx)

	ticker := time.NewTicker(s.cfg.ResyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			watcher.Wait()
			s.stopAll()
			s.wg.Wait()
			return ctx.Err()
		case <-ticker.C:
			s.sync(ctx)
		}
	}
}

// watchEvents keeps a Docker event subscription alive, resyncing after any gap.
func (s *Supervisor) watchEvents(ctx context.Context) {
	delay := backoff.Min
	for {
		if ctx.Err() != nil {
			return
		}
		err := s.streamEvents(ctx)
		if ctx.Err() != nil {
			return
		}
		s.m.EventStreamErrors.Inc()
		s.log.Warn("docker event stream interrupted", "error", err)

		if !backoff.Sleep(ctx, backoff.Jitter(delay)) {
			return
		}
		delay = backoff.Next(delay)
		// Container churn during the outage produced events nobody received,
		// so reconcile against reality rather than trusting the stream.
		s.sync(ctx)
	}
}

func (s *Supervisor) streamEvents(ctx context.Context) error {
	f := filters.NewArgs()
	f.Add("type", "container")
	for _, action := range []string{"start", "die", "destroy"} {
		f.Add("event", action)
	}

	msgs, errs := s.cli.Events(ctx, events.ListOptions{Filters: f})
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-msgs:
			if !ok {
				return errors.New("event stream closed")
			}
			s.handleEvent(ctx, msg)
		case err, ok := <-errs:
			if !ok {
				return errors.New("event error stream closed")
			}
			return err
		}
	}
}

func (s *Supervisor) handleEvent(ctx context.Context, msg events.Message) {
	action := string(msg.Action)
	id := msg.Actor.ID

	switch action {
	case "start":
		s.m.DockerEvents.WithLabelValues("start").Inc()
		s.ensureTail(ctx, id)
	case "die":
		s.m.DockerEvents.WithLabelValues("die").Inc()
		// Nothing to do. The tail sees its stream end, confirms the container
		// stopped, drains the remainder, and exits on its own. Cancelling here
		// would cut off exactly the final lines we want to keep.
	case "destroy":
		s.m.DockerEvents.WithLabelValues("destroy").Inc()
		// The log file is gone with the container; there is nothing left to
		// drain, so stop immediately.
		s.stopTail(id)
		s.forgetUnsupported(id)
	}
}

// forgetUnsupported drops a destroyed container from the skip set. Without it
// the set only ever grows, and on a node that churns containers using an
// unreadable driver it grows for the lifetime of the process.
func (s *Supervisor) forgetUnsupported(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.unsupported[id]; !ok {
		return
	}
	delete(s.unsupported, id)
	s.m.Unsupported.Set(float64(len(s.unsupported)))
}

// sync reconciles against the running container list. It only starts tails:
// tails retire themselves when their container stops, which preserves the
// drain-to-EOF path that a forced cancel would skip.
func (s *Supervisor) sync(ctx context.Context) {
	list, err := s.cli.ContainerList(ctx, container.ListOptions{})
	if err != nil {
		if ctx.Err() == nil {
			s.dockerUp.Store(false)
			s.m.DockerUp.Set(0)
			s.log.Warn("listing containers failed", "error", err)
		}
		return
	}
	s.dockerUp.Store(true)
	s.m.DockerUp.Set(1)
	for _, item := range list {
		s.ensureTail(ctx, item.ID)
	}
}

func (s *Supervisor) ensureTail(ctx context.Context, id string) {
	if id == "" || ctx.Err() != nil {
		return
	}

	s.mu.Lock()
	_, running := s.tails[id]
	_, skipped := s.unsupported[id]
	atCapacity := len(s.tails) >= s.cfg.MaxTails
	s.mu.Unlock()
	if running || skipped {
		return
	}
	if atCapacity {
		s.m.ContainersRefused.Inc()
		return
	}

	info, err := s.inspect(ctx, id)
	if err != nil {
		if ctx.Err() == nil {
			s.log.Debug("inspecting container failed", "id", truncateID(id), "error", err)
		}
		return
	}
	if s.isSelf(info.ID) {
		return
	}
	if s.cfg.Allowlist != nil && !s.cfg.Allowlist.MatchString(info.ResourceID()) {
		return
	}

	tailCtx, cancel := context.WithCancel(ctx)

	s.mu.Lock()
	if _, exists := s.tails[id]; exists {
		s.mu.Unlock()
		cancel()
		return
	}
	if len(s.tails) >= s.cfg.MaxTails {
		s.mu.Unlock()
		cancel()
		s.m.ContainersRefused.Inc()
		return
	}
	s.tails[id] = cancel
	s.m.Tails.Set(float64(len(s.tails)))
	s.mu.Unlock()

	t := &tail{
		cli:       s.cli,
		container: info,
		cfg:       s.cfg,
		cur:       s.cur,
		sink:      s.sink,
		m:         s.m,
		log:       s.log.With("container", info.Name),
		limiter:   rate.NewLimiter(rate.Limit(s.cfg.LogPerSecond), s.cfg.LogBurst),
	}

	s.m.TailStarts.Inc()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()

		runErr := t.run(tailCtx)

		s.mu.Lock()
		delete(s.tails, id)
		if errors.Is(runErr, errUnsupportedDriver) {
			// A destroy event normally prunes this, but the event stream can
			// gap, so cap it as well. Forgetting a few entries only costs one
			// rediscovery each.
			if len(s.unsupported) >= 4*s.cfg.MaxTails {
				s.unsupported = make(map[string]struct{})
			}
			s.unsupported[id] = struct{}{}
			s.m.Unsupported.Set(float64(len(s.unsupported)))
		}
		s.m.Tails.Set(float64(len(s.tails)))
		s.mu.Unlock()

		if errors.Is(runErr, errUnsupportedDriver) {
			// Logged once, then remembered, so resync does not rediscover this
			// container every minute and log about it forever.
			s.log.Info("skipping container: its log driver cannot be read",
				"container", info.Name)
		}
	}()
}

func (s *Supervisor) stopTail(id string) {
	s.mu.Lock()
	cancel, ok := s.tails[id]
	s.mu.Unlock()
	if ok {
		cancel()
	}
}

func (s *Supervisor) stopAll() {
	s.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(s.tails))
	for _, cancel := range s.tails {
		cancels = append(cancels, cancel)
	}
	s.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (s *Supervisor) inspect(ctx context.Context, id string) (Container, error) {
	info, err := s.cli.ContainerInspect(ctx, id)
	if err != nil {
		return Container{}, err
	}

	c := Container{
		ID:     info.ID,
		Name:   strings.TrimPrefix(info.Name, "/"),
		Labels: map[string]string{},
	}
	if c.ID == "" {
		c.ID = id
	}
	if info.Config != nil {
		c.Tty = info.Config.Tty
		c.Labels = clipLabels(info.Config.Labels, s.cfg.MaxLabelLength)
	}
	if info.State != nil && info.State.StartedAt != "" {
		if started, err := time.Parse(time.RFC3339Nano, info.State.StartedAt); err == nil {
			c.Started = started
		}
	}
	return c, nil
}

// clipLabels copies the labels a tail keeps for its container's lifetime,
// bounding each value.
//
// Retaining the daemon's own map would pin whatever the container declared, and
// labels are neither small nor under our control: a compose config hash or a
// whole command line is routine. Truncation allocates rather than reslicing,
// because a substring keeps the original string's bytes alive.
func clipLabels(labels map[string]string, maxValue int) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if k == "" || v == "" {
			continue
		}
		if maxValue > 0 && len(v) > maxValue {
			v = strings.Clone(v[:truncateAtRune(v, maxValue)])
		}
		out[k] = v
	}
	return out
}

// truncateAtRune backs a byte limit off to the nearest rune boundary, so a
// clipped value is still valid UTF-8.
func truncateAtRune(s string, limit int) int {
	if limit >= len(s) {
		return len(s)
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return limit
}

func truncateID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
