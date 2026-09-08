// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kive-sh/kive_node_agent/internal/cursor"
	"github.com/kive-sh/kive_node_agent/internal/dockertest"
	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

// recordingSink stands in for the ClickHouse writer. It commits cursors the way
// the real writer does — only on a successful "write" — so the resume tests
// exercise the same feedback loop production uses.
type recordingSink struct {
	mu    sync.Mutex
	lines []Line
	cur   *cursor.Store
}

func (s *recordingSink) Write(_ context.Context, line Line) error {
	s.mu.Lock()
	s.lines = append(s.lines, line)
	s.mu.Unlock()

	if s.cur != nil {
		s.cur.Commit(line.Container.Name, line.Container.ID, line.Timestamp, []uint64{line.Hash})
	}
	return nil
}

func (s *recordingSink) bodies() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.lines))
	for i, l := range s.lines {
		out[i] = l.Body
	}
	return out
}

func (s *recordingSink) all() []Line {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Line, len(s.lines))
	copy(out, s.lines)
	return out
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.lines)
}

type supHarness struct {
	docker *dockertest.Daemon
	sink   *recordingSink
	cur    *cursor.Store
	m      *metrics.Metrics
	stop   func()
}

func startSupervisor(t *testing.T, f *dockertest.Daemon, cfg Config, cur *cursor.Store, selfID string) *supHarness {
	t.Helper()
	return startSupervisorWith(t, f, cfg, cur, selfID, true)
}

// startSupervisorWith can leave the sink from committing cursors, which is what
// an unreachable ClickHouse looks like from the reader's side.
func startSupervisorWith(t *testing.T, f *dockertest.Daemon, cfg Config, cur *cursor.Store, selfID string, commit bool) *supHarness {
	t.Helper()

	if cfg.MaxTails == 0 {
		cfg.MaxTails = 16
	}
	if cfg.ResyncInterval == 0 {
		cfg.ResyncInterval = 25 * time.Millisecond
	}
	if cfg.MaxLineBytes == 0 {
		cfg.MaxLineBytes = 16384
	}
	if cfg.LogPerSecond == 0 {
		cfg.LogPerSecond = 1_000_000
	}
	if cfg.LogBurst == 0 {
		cfg.LogBurst = 1_000_000
	}

	if cur == nil {
		var err error
		cur, err = cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
		if err != nil {
			t.Fatal(err)
		}
	}

	sink := &recordingSink{}
	if commit {
		sink.cur = cur
	}
	m := metrics.New()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	sup := NewSupervisor(f.Client(t), cfg, cur, sink, m, log)
	sup.selfID = selfID

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = sup.Run(ctx)
	}()

	h := &supHarness{docker: f, sink: sink, cur: cur, m: m}
	h.stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("supervisor did not stop")
		}
	}
	t.Cleanup(h.stop)
	return h
}

// waitForTail blocks until the agent has opened a log stream for a container.
// Output produced before that point is history, which a first-start tail
// deliberately skips.
func waitForTail(t *testing.T, f *dockertest.Daemon, id string) {
	t.Helper()
	waitFor(t, "a log stream for "+id[:12], func() bool { return len(f.RequestsFor(id)) > 0 })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestTailsOnlyAllowlistedContainers(t *testing.T) {
	f := dockertest.New(t)
	wanted := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "bkt7-postgres"})
	ignored := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(2), Name: "unrelated-thing"})

	h := startSupervisor(t, f, Config{Allowlist: regexp.MustCompile(`^/docker/bkt7-`)}, nil, "")
	waitForTail(t, f, wanted.ID)

	now := time.Now()
	wanted.AppendLine(now, dockertest.Stdout, "kept")
	ignored.AppendLine(now, dockertest.Stdout, "dropped")

	waitFor(t, "the allowlisted line", func() bool { return h.sink.count() == 1 })
	time.Sleep(100 * time.Millisecond)

	got := h.sink.bodies()
	if len(got) != 1 || got[0] != "kept" {
		t.Fatalf("received %v, want only [kept]", got)
	}
	if len(f.RequestsFor(ignored.ID)) != 0 {
		t.Error("a container outside the allowlist should never have its logs opened")
	}
}

// Tailing our own stdout feeds every line back into the pipeline, which logs
// about it, without bound.
func TestSkipsOwnContainer(t *testing.T) {
	f := dockertest.New(t)
	self := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "bkt7-kive_node_agent"})
	other := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(2), Name: "bkt7-postgres"})

	h := startSupervisor(t, f, Config{}, nil, self.ID)
	waitForTail(t, f, other.ID)

	now := time.Now()
	self.AppendLine(now, dockertest.Stdout, "agent chatter")
	other.AppendLine(now, dockertest.Stdout, "real log")

	waitFor(t, "the other container's line", func() bool { return h.sink.count() == 1 })
	time.Sleep(100 * time.Millisecond)

	if got := h.sink.bodies(); len(got) != 1 || got[0] != "real log" {
		t.Fatalf("received %v, want only [real log]", got)
	}
	if len(f.RequestsFor(self.ID)) != 0 {
		t.Fatal("the agent opened a log stream against itself")
	}
}

func TestSelfDetectionToleratesShortIDs(t *testing.T) {
	s := &Supervisor{selfID: dockertest.ContainerID(1)}
	if !s.isSelf(dockertest.ContainerID(1)) {
		t.Error("the full ID should match")
	}
	if !s.isSelf(dockertest.ContainerID(1)[:12]) {
		t.Error("a short ID prefix should match")
	}
	if s.isSelf(dockertest.ContainerID(2)) {
		t.Error("a different container must not match")
	}

	empty := &Supervisor{}
	if empty.isSelf(dockertest.ContainerID(1)) {
		t.Error("an unknown self ID must not match everything")
	}
}

func TestMaxTailsIsEnforced(t *testing.T) {
	f := dockertest.New(t)
	for i := 1; i <= 4; i++ {
		f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(i), Name: fmt.Sprintf("svc-%d", i)})
	}

	h := startSupervisor(t, f, Config{MaxTails: 2}, nil, "")

	waitFor(t, "two tails", func() bool { return testutil.ToFloat64(h.m.Tails) == 2 })
	waitFor(t, "refusals to be counted", func() bool { return testutil.ToFloat64(h.m.ContainersRefused) > 0 })

	if got := testutil.ToFloat64(h.m.Tails); got != 2 {
		t.Fatalf("tails = %v, want the configured maximum of 2", got)
	}
}

// A fresh agent must not ingest every container's entire retained history.
func TestFirstStartReadsOnlyNewLines(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	past := time.Now().Add(-time.Hour)
	c.AppendLine(past, dockertest.Stdout, "ancient-1")
	c.AppendLine(past.Add(time.Second), dockertest.Stdout, "ancient-2")

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	req := f.RequestsFor(c.ID)[0]
	if req.Tail != "0" {
		t.Errorf("tail = %q, want 0 so history is skipped", req.Tail)
	}
	if req.Since != "" {
		t.Errorf("since = %q, want empty on a first start (no clock agreement needed)", req.Since)
	}

	c.AppendLine(time.Now(), dockertest.Stdout, "fresh")
	waitFor(t, "the new line", func() bool { return h.sink.count() == 1 })
	time.Sleep(50 * time.Millisecond)

	if got := h.sink.bodies(); len(got) != 1 || got[0] != "fresh" {
		t.Fatalf("received %v, want only [fresh]", got)
	}
}

// Docker's `since` filter is inclusive, so resuming always re-delivers the line
// at the cursor. That duplicate must be recognized and dropped, while genuinely
// new lines pass through.
func TestResumeSendsSinceAndDedupesTheBoundaryLine(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	base := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
	c.AppendLine(base, dockertest.Stdout, "before-cursor")
	c.AppendLine(base.Add(time.Second), dockertest.Stdout, "at-cursor")
	c.AppendLine(base.Add(2*time.Second), dockertest.Stdout, "after-cursor")

	cur, err := cursor.Open(cursor.Options{Path: filepath.Join(t.TempDir(), "cursors.json")})
	if err != nil {
		t.Fatal(err)
	}
	cursorTS := base.Add(time.Second)
	cur.Commit("svc", c.ID, cursorTS, []uint64{cursor.HashLine("at-cursor")})

	h := startSupervisor(t, f, Config{}, cur, "")
	waitFor(t, "the resumed line", func() bool { return h.sink.count() == 1 })
	time.Sleep(100 * time.Millisecond)

	req := f.RequestsFor(c.ID)[0]
	if got := dockertest.ParseSince(req.Since); !got.Equal(cursorTS) {
		t.Errorf("since = %v, want the cursor timestamp %v", got, cursorTS)
	}
	if req.Tail != "all" {
		t.Errorf("tail = %q, want all when resuming", req.Tail)
	}

	got := h.sink.bodies()
	if len(got) != 1 || got[0] != "after-cursor" {
		t.Fatalf("received %v, want only [after-cursor]", got)
	}
	if n := testutil.ToFloat64(h.m.LinesDuplicate); n != 1 {
		t.Errorf("duplicate lines = %v, want 1 (the inclusive boundary)", n)
	}
}

// The whole point of the cursor: restarting a watched container must not lose
// a line. A monotonic counter makes a gap unmistakable.
func TestRestartSameIDLosesNoLines(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	base := time.Now().UTC()
	emit := func(from, to int) {
		for i := from; i <= to; i++ {
			c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
		}
	}

	emit(1, 20)
	waitFor(t, "the first burst", func() bool { return h.sink.count() >= 20 })

	// Restart: the container stops, then starts again under the same ID.
	c.Stop()
	f.Emit("die", c)
	waitFor(t, "the tail to retire", func() bool { return testutil.ToFloat64(h.m.Tails) == 0 })

	emit(21, 40)
	c.Start()
	f.Emit("start", c)

	waitFor(t, "every line across the restart", func() bool { return countDistinct(h.sink.bodies()) >= 40 })

	assertNoGap(t, h.sink.bodies(), 40)
}

// A redeploy replaces the container and its ID. The cursor is keyed by name
// precisely so the watermark survives that.
func TestRecreateWithNewIDLosesNoLines(t *testing.T) {
	f := dockertest.New(t)
	old := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, old.ID)

	base := time.Now().UTC()
	for i := 1; i <= 10; i++ {
		old.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	waitFor(t, "the first container's output", func() bool { return h.sink.count() >= 10 })

	old.Stop()
	f.Emit("die", old)
	waitFor(t, "the first tail to retire", func() bool { return testutil.ToFloat64(h.m.Tails) == 0 })
	f.Emit("destroy", old)

	// Same name, brand new ID, as `kive deploy` produces.
	fresh := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(2), Name: "svc", StartedAt: time.Now()})
	for i := 11; i <= 20; i++ {
		fresh.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	f.Emit("start", fresh)

	waitFor(t, "the new container's output", func() bool { return countDistinct(h.sink.bodies()) >= 20 })
	assertNoGap(t, h.sink.bodies(), 20)

	// The replacement resumed from the watermark the old container left.
	reqs := f.RequestsFor(fresh.ID)
	if len(reqs) == 0 {
		t.Fatal("the replacement container was never tailed")
	}
	if reqs[0].Since == "" {
		t.Fatal("the replacement should resume from the name's cursor, not start fresh")
	}
}

// Cursors are what make an agent restart invisible.
func TestAgentRestartResumesFromPersistedCursors(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	path := filepath.Join(t.TempDir(), "cursors.json")
	cur, err := cursor.Open(cursor.Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}

	first := startSupervisor(t, f, Config{}, cur, "")
	waitForTail(t, f, c.ID)

	base := time.Now().UTC()
	for i := 1; i <= 10; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	waitFor(t, "the first agent's output", func() bool { return first.sink.count() >= 10 })

	// Stop the agent the way shutdown does, persisting cursors last.
	first.stop()
	if err := cur.Flush(); err != nil {
		t.Fatal(err)
	}

	// Lines produced while the agent was down.
	for i := 11; i <= 20; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}

	reloaded, err := cursor.Open(cursor.Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reloaded.Get("svc"); !ok {
		t.Fatal("cursor did not survive the restart")
	}

	second := startSupervisor(t, f, Config{}, reloaded, "")
	waitFor(t, "the backlog", func() bool { return countDistinct(second.sink.bodies()) >= 10 })

	// The second agent must pick up exactly what it missed.
	combined := append(first.sink.bodies(), second.sink.bodies()...)
	assertNoGap(t, combined, 20)
}

// A reconnect with nothing acknowledged yet used to fall back to Tail=0, which
// means "new lines only" and silently discards everything the container wrote
// while the stream was down. That is the exact situation a ClickHouse outage
// creates: lines are read and queued, so no cursor exists to resume from.
func TestReconnectWithoutACursorDoesNotSkipTheGap(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	h := startSupervisorWith(t, f, Config{}, nil, "", false)
	waitForTail(t, f, c.ID)

	base := time.Now().UTC()
	for i := 1; i <= 5; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}
	waitFor(t, "the first burst", func() bool { return countDistinct(h.sink.bodies()) >= 5 })

	// The connection drops while the container keeps running, and it writes more
	// before the tail gets back.
	c.DropFollowers()
	for i := 6; i <= 10; i++ {
		c.AppendLine(base.Add(time.Duration(i)*time.Millisecond), dockertest.Stdout, fmt.Sprintf("line-%d", i))
	}

	waitFor(t, "the lines written during the reconnect", func() bool {
		return countDistinct(h.sink.bodies()) >= 10
	})
	assertNoGap(t, h.sink.bodies(), 10)

	if got := testutil.ToFloat64(h.m.TailReconnects); got == 0 {
		t.Error("expected the dropped stream to be counted as a reconnect")
	}
}

// A stopping container's final lines are only reachable through a non-following
// read after the stream has ended.
func TestDrainRecoversLinesWrittenAsTheContainerStops(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	// Appended only once the following read has already returned, so this line
	// is reachable exclusively through the drain pass.
	c.SetAfterFollowEnds(func() { c.AppendLine(time.Now().UTC(), dockertest.Stdout, "last words") })

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	c.AppendLine(time.Now().UTC(), dockertest.Stdout, "while running")
	waitFor(t, "the running line", func() bool { return h.sink.count() >= 1 })

	c.Stop()
	f.Emit("die", c)

	waitFor(t, "the final line recovered by the drain", func() bool {
		for _, body := range h.sink.bodies() {
			if body == "last words" {
				return true
			}
		}
		return false
	})

	var drained bool
	for _, r := range f.RequestsFor(c.ID) {
		if !r.Follow {
			drained = true
		}
	}
	if !drained {
		t.Error("expected a non-following read to drain the stopped container to EOF")
	}
}

// Drivers like syslog and gelf cannot be read back. Retrying them on every
// resync would be a permanent request storm against the daemon.
func TestUnsupportedLogDriverIsSkippedAndNotRetried(t *testing.T) {
	f := dockertest.New(t)
	broken := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "syslog-svc", UnsupportedDriver: true})
	healthy := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(2), Name: "normal-svc"})

	h := startSupervisor(t, f, Config{ResyncInterval: 10 * time.Millisecond}, nil, "")

	waitFor(t, "the container to be marked unsupported", func() bool {
		return testutil.ToFloat64(h.m.Unsupported) == 1
	})

	attempts := len(f.RequestsFor(broken.ID))
	// Several resyncs must not produce several more attempts.
	time.Sleep(200 * time.Millisecond)
	if got := len(f.RequestsFor(broken.ID)); got != attempts {
		t.Errorf("log stream attempts grew from %d to %d; the container should be remembered as unreadable", attempts, got)
	}

	// And the readable container beside it keeps working.
	healthy.AppendLine(time.Now(), dockertest.Stdout, "still fine")
	waitFor(t, "the healthy container's line", func() bool { return h.sink.count() == 1 })
}

// The event stream can gap on a daemon restart, so discovery cannot rely on it
// alone.
func TestResyncDiscoversContainersWithoutAnEvent(t *testing.T) {
	f := dockertest.New(t)
	h := startSupervisor(t, f, Config{ResyncInterval: 10 * time.Millisecond}, nil, "")

	waitFor(t, "the first container listing", func() bool { return f.ListCalls() > 0 })

	// Appear without ever emitting a start event.
	late := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "late-svc"})
	waitForTail(t, f, late.ID)

	late.AppendLine(time.Now(), dockertest.Stdout, "found me")
	waitFor(t, "the late container's line", func() bool { return h.sink.count() == 1 })
}

func TestEventStreamErrorsAreCountedAndRecovered(t *testing.T) {
	f := dockertest.New(t)
	f.BreakEventStreams(1)

	h := startSupervisor(t, f, Config{ResyncInterval: 10 * time.Millisecond}, nil, "")

	waitFor(t, "the event stream failure to be counted", func() bool {
		return testutil.ToFloat64(h.m.EventStreamErrors) > 0
	})

	// Resync keeps discovery working while the stream is down.
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})
	waitForTail(t, f, c.ID)
	c.AppendLine(time.Now(), dockertest.Stdout, "still ingested")
	waitFor(t, "ingestion to continue", func() bool { return h.sink.count() == 1 })
}

func TestStreamAttribution(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	now := time.Now().UTC()
	c.AppendLine(now, dockertest.Stdout, "to stdout")
	c.AppendLine(now.Add(time.Millisecond), dockertest.Stderr, "to stderr")

	waitFor(t, "both lines", func() bool { return h.sink.count() == 2 })

	lines := h.sink.all()
	if lines[0].Stream != StreamStdout {
		t.Errorf("first line stream = %q, want stdout", lines[0].Stream)
	}
	if lines[1].Stream != StreamStderr {
		t.Errorf("second line stream = %q, want stderr", lines[1].Stream)
	}
}

func TestTTYContainerIsReadAsARawStream(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc", Tty: true})

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	c.AppendLine(time.Now().UTC(), dockertest.Stdout, "tty output")
	waitFor(t, "the line", func() bool { return h.sink.count() == 1 })

	line := h.sink.all()[0]
	if line.Body != "tty output" {
		t.Errorf("body = %q, want %q", line.Body, "tty output")
	}
	// A pty merges both streams, so everything is reported as stdout.
	if line.Stream != StreamStdout {
		t.Errorf("stream = %q, want stdout for a TTY container", line.Stream)
	}
}

func TestOversizedLineIsTruncatedNotDropped(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{ID: dockertest.ContainerID(1), Name: "svc"})

	h := startSupervisor(t, f, Config{MaxLineBytes: 256}, nil, "")
	waitForTail(t, f, c.ID)

	c.AppendLine(time.Now().UTC(), dockertest.Stdout, strings.Repeat("x", 4096))
	waitFor(t, "the truncated line", func() bool { return h.sink.count() == 1 })

	line := h.sink.all()[0]
	if !strings.HasSuffix(line.Body, truncationMarker) {
		t.Error("a truncated line should be marked so a reader can tell")
	}
	if len(line.Body) > 256+len(truncationMarker) {
		t.Errorf("body length = %d, want it clipped to the 256-byte cap", len(line.Body))
	}
	if got := testutil.ToFloat64(h.m.LinesTruncated); got != 1 {
		t.Errorf("truncated lines = %v, want 1", got)
	}
}

func TestContainerLabelsReachTheSink(t *testing.T) {
	f := dockertest.New(t)
	c := f.AddContainer(&dockertest.Container{
		ID:   dockertest.ContainerID(1),
		Name: "bkt7-postgres",
		Labels: map[string]string{
			"kive.bucket":     "bkt7",
			"kive.job":        "postgres",
			"kive.allocation": "alloc-9",
		},
	})

	h := startSupervisor(t, f, Config{}, nil, "")
	waitForTail(t, f, c.ID)

	c.AppendLine(time.Now().UTC(), dockertest.Stdout, "hello")
	waitFor(t, "the line", func() bool { return h.sink.count() == 1 })

	line := h.sink.all()[0]
	if line.Container.Labels["kive.job"] != "postgres" {
		t.Errorf("kive.job label = %q", line.Container.Labels["kive.job"])
	}
	if line.Container.ResourceID() != "/docker/bkt7-postgres" {
		t.Errorf("ResourceID = %q, want /docker/bkt7-postgres", line.Container.ResourceID())
	}
}

func TestFormatSinceUsesDaemonTimestampForm(t *testing.T) {
	ts := time.Unix(1767322445, 123456789).UTC()
	if got, want := formatSince(ts), "1767322445.123456789"; got != want {
		t.Fatalf("formatSince = %q, want %q", got, want)
	}
	// Sub-second padding must be preserved or the daemon reads the wrong offset.
	if got, want := formatSince(time.Unix(5, 42)), "5.000000042"; got != want {
		t.Fatalf("formatSince = %q, want %q", got, want)
	}
}

func TestIsUnsupportedDriver(t *testing.T) {
	if !isUnsupportedDriver(fmt.Errorf("Error response from daemon: configured logging driver does not support reading")) {
		t.Error("the daemon's ErrReadLogsNotSupported message should be recognized")
	}
	if isUnsupportedDriver(fmt.Errorf("connection refused")) {
		t.Error("an ordinary connection failure is not a driver problem")
	}
	if isUnsupportedDriver(nil) {
		t.Error("nil is not an error")
	}
}

// countDistinct reports how many unique bodies were seen. At-least-once
// delivery permits repeats, so uniqueness is the right measure of progress.
func countDistinct(bodies []string) int {
	seen := make(map[string]struct{}, len(bodies))
	for _, b := range bodies {
		seen[b] = struct{}{}
	}
	return len(seen)
}

// assertNoGap checks that line-1..line-n all arrived. A missing number is real
// data loss; a repeated one is merely at-least-once doing its job.
func assertNoGap(t *testing.T, bodies []string, n int) {
	t.Helper()
	seen := make(map[string]struct{}, len(bodies))
	for _, b := range bodies {
		seen[b] = struct{}{}
	}
	var missing []string
	for i := 1; i <= n; i++ {
		key := fmt.Sprintf("line-%d", i)
		if _, ok := seen[key]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("lost %d of %d lines: %v", len(missing), n, missing)
	}
}
