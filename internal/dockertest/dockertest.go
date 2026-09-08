// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package dockertest provides an in-process Docker Engine API for tests.
//
// It reproduces the parts of the daemon's behaviour the agent depends on, in
// particular the log reader's `since` and `tail` semantics:
//
//   - `since` is INCLUSIVE. The daemon skips only lines strictly Before(since),
//     so resuming from a cursor always re-delivers the line at that timestamp.
//     This is precisely why the agent carries a dedupe window, and a fake that
//     got it wrong would let that bug through.
//   - `tail=0` means "new lines only", which is how a first start avoids
//     ingesting a container's entire retained history.
//   - a following read ends when the container stops.
//
// It is a normal package rather than a _test.go file so several test packages
// can share it; nothing outside tests imports it.
package dockertest

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/client"
)

// Stream identifiers in Docker's multiplexed framing.
const (
	Stdout byte = 1
	Stderr byte = 2
)

const frameHeaderLen = 8

// Daemon is a fake Docker Engine API served over HTTP.
type Daemon struct {
	srv *httptest.Server

	mu         sync.Mutex
	containers map[string]*Container
	order      []string
	eventSubs  []chan events.Message

	logRequests   []LogRequest
	listCalls     int
	breakEventsIn int
	eventErrors   int
}

// LogRequest records the options the agent asked for, which is how resume tests
// assert that a cursor turned into the right `since`.
type LogRequest struct {
	ContainerID string
	Since       string
	Tail        string
	Follow      bool
}

// Line is one entry in a container's log.
type Line struct {
	TS     time.Time
	Stream byte
	Text   string
}

// Container is a fake container with a log.
type Container struct {
	ID           string
	Name         string
	Labels       map[string]string
	Tty          bool
	StartedAt    time.Time
	PID          int
	Image        string
	RestartCount int
	// UnsupportedDriver makes the logs endpoint answer the way the daemon does
	// for syslog, fluentd, gelf and none.
	UnsupportedDriver bool

	mu              sync.Mutex
	running         bool
	lines           []Line
	afterFollowEnds func()
	followGen       uint64
}

// New starts a fake daemon that is shut down when the test finishes.
func New(t *testing.T) *Daemon {
	t.Helper()
	d := &Daemon{containers: make(map[string]*Container)}
	d.srv = httptest.NewServer(http.HandlerFunc(d.route))
	t.Cleanup(d.srv.Close)
	return d
}

// Client returns a real Docker API client wired to the fake daemon, so tests
// exercise the same request encoding production uses.
func (d *Daemon) Client(t *testing.T) client.APIClient {
	t.Helper()
	host := strings.Replace(d.srv.URL, "http://", "tcp://", 1)
	cli, err := client.NewClientWithOpts(client.WithHost(host), client.WithVersion("1.51"))
	if err != nil {
		t.Fatalf("docker client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// AddContainer registers a running container.
func (d *Daemon) AddContainer(c *Container) *Container {
	if c.StartedAt.IsZero() {
		c.StartedAt = time.Now().Add(-time.Minute)
	}
	if c.Labels == nil {
		c.Labels = map[string]string{}
	}
	c.running = true

	d.mu.Lock()
	d.containers[c.ID] = c
	d.order = append(d.order, c.ID)
	d.mu.Unlock()
	return c
}

// Emit publishes a container event to every subscriber.
func (d *Daemon) Emit(action string, c *Container) {
	msg := events.Message{
		Type:   events.ContainerEventType,
		Action: events.Action(action),
		Actor:  events.Actor{ID: c.ID, Attributes: map[string]string{"name": c.Name}},
	}

	d.mu.Lock()
	subs := make([]chan events.Message, len(d.eventSubs))
	copy(subs, d.eventSubs)
	d.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- msg:
		case <-time.After(time.Second):
		}
	}
}

// BreakEventStreams makes the next n event subscriptions close immediately,
// simulating the gap a daemon restart leaves in the stream.
func (d *Daemon) BreakEventStreams(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.breakEventsIn = n
}

// Requests returns every log stream the agent has opened.
func (d *Daemon) Requests() []LogRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]LogRequest, len(d.logRequests))
	copy(out, d.logRequests)
	return out
}

// RequestsFor returns the log streams opened for one container.
func (d *Daemon) RequestsFor(id string) []LogRequest {
	var out []LogRequest
	for _, r := range d.Requests() {
		if r.ContainerID == id {
			out = append(out, r)
		}
	}
	return out
}

// ListCalls reports how many times the container list was fetched.
func (d *Daemon) ListCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.listCalls
}

// AppendLine adds output to a container, as a running process would.
func (c *Container) AppendLine(ts time.Time, stream byte, text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, Line{TS: ts, Stream: stream, Text: text})
}

// Stop marks the container exited, which ends any following read.
func (c *Container) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
}

// Start marks the container running again under the same ID.
func (c *Container) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = true
	c.StartedAt = time.Now()
}

// SetAfterFollowEnds installs a one-shot hook that fires when a following read
// returns because the container stopped. Tests use it to append output that
// only the drain-to-EOF pass can recover.
func (c *Container) SetAfterFollowEnds(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.afterFollowEnds = fn
}

// DropFollowers ends every in-flight following read without stopping the
// container, which is what a dropped connection or a daemon restart looks like
// to the agent. Distinguishing that from a container exiting is the whole reason
// the tail inspects before it reconnects.
func (c *Container) DropFollowers() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.followGen++
}

func (c *Container) snapshot() ([]Line, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Line, len(c.lines))
	copy(out, c.lines)
	return out, c.running
}

func (c *Container) generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.followGen
}

func (d *Daemon) route(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	// Strip the /v1.51 prefix the client adds.
	if strings.HasPrefix(path, "/v") {
		if i := strings.Index(path[1:], "/"); i >= 0 {
			path = path[i+1:]
		}
	}

	switch {
	case path == "/_ping":
		w.Header().Set("Api-Version", "1.51")
		w.Header().Set("Ostype", "linux")
		w.WriteHeader(http.StatusOK)
	case path == "/containers/json":
		d.handleList(w)
	case path == "/events":
		d.handleEvents(w, r)
	case strings.HasPrefix(path, "/containers/") && strings.HasSuffix(path, "/json"):
		d.handleInspect(w, strings.TrimSuffix(strings.TrimPrefix(path, "/containers/"), "/json"))
	case strings.HasPrefix(path, "/containers/") && strings.HasSuffix(path, "/logs"):
		d.handleLogs(w, r, strings.TrimSuffix(strings.TrimPrefix(path, "/containers/"), "/logs"))
	default:
		http.Error(w, "not found: "+path, http.StatusNotFound)
	}
}

func (d *Daemon) handleList(w http.ResponseWriter) {
	d.mu.Lock()
	d.listCalls++
	ids := make([]string, len(d.order))
	copy(ids, d.order)
	lookup := make(map[string]*Container, len(d.containers))
	for k, v := range d.containers {
		lookup[k] = v
	}
	d.mu.Unlock()

	var out []container.Summary
	for _, id := range ids {
		c := lookup[id]
		if _, running := c.snapshot(); !running {
			continue
		}
		out = append(out, container.Summary{
			ID:     c.ID,
			Names:  []string{"/" + c.Name},
			Labels: c.Labels,
			State:  "running",
		})
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (d *Daemon) handleInspect(w http.ResponseWriter, id string) {
	d.mu.Lock()
	c, ok := d.containers[id]
	d.mu.Unlock()
	if !ok {
		http.Error(w, `{"message":"No such container"}`, http.StatusNotFound)
		return
	}

	c.mu.Lock()
	pid := c.PID
	image := c.Image
	restartCount := c.RestartCount
	resp := container.InspectResponse{
		ContainerJSONBase: &container.ContainerJSONBase{
			ID:           c.ID,
			Name:         "/" + c.Name,
			RestartCount: restartCount,
			State: &container.State{
				Running:   c.running,
				Pid:       pid,
				StartedAt: c.StartedAt.Format(time.RFC3339Nano),
			},
		},
		Config: &container.Config{Labels: c.Labels, Tty: c.Tty, Image: image},
	}
	c.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (d *Daemon) handleEvents(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	if d.breakEventsIn > 0 {
		d.breakEventsIn--
		d.eventErrors++
		d.mu.Unlock()
		// Returning immediately looks to the client like the stream dropping.
		w.WriteHeader(http.StatusOK)
		return
	}
	ch := make(chan events.Message, 32)
	d.eventSubs = append(d.eventSubs, ch)
	d.mu.Unlock()

	defer func() {
		d.mu.Lock()
		for i, sub := range d.eventSubs {
			if sub == ch {
				d.eventSubs = append(d.eventSubs[:i], d.eventSubs[i+1:]...)
				break
			}
		}
		d.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			if err := enc.Encode(msg); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (d *Daemon) handleLogs(w http.ResponseWriter, r *http.Request, id string) {
	q := r.URL.Query()
	follow := q.Get("follow") == "1" || q.Get("follow") == "true"

	d.mu.Lock()
	c, ok := d.containers[id]
	d.logRequests = append(d.logRequests, LogRequest{
		ContainerID: id,
		Since:       q.Get("since"),
		Tail:        q.Get("tail"),
		Follow:      follow,
	})
	d.mu.Unlock()

	if !ok {
		http.Error(w, `{"message":"No such container"}`, http.StatusNotFound)
		return
	}
	if c.UnsupportedDriver {
		http.Error(w, `{"message":"configured logging driver does not support reading"}`, http.StatusBadRequest)
		return
	}

	since := ParseSince(q.Get("since"))

	lines, _ := c.snapshot()
	next := 0
	if q.Get("tail") == "0" {
		next = len(lines) // new lines only
	}

	w.Header().Set("Content-Type", "application/vnd.docker.multiplexed-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	write := func(from int, lines []Line) bool {
		for _, ln := range lines[from:] {
			// Inclusive: only strictly-earlier lines are skipped.
			if !since.IsZero() && ln.TS.Before(since) {
				continue
			}
			payload := ln.TS.UTC().Format(time.RFC3339Nano) + " " + ln.Text + "\n"

			var err error
			if c.Tty {
				_, err = w.Write([]byte(payload))
			} else {
				header := make([]byte, frameHeaderLen)
				header[0] = ln.Stream
				binary.BigEndian.PutUint32(header[4:8], uint32(len(payload)))
				if _, err = w.Write(header); err == nil {
					_, err = w.Write([]byte(payload))
				}
			}
			if err != nil {
				return false
			}
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	if !write(next, lines) {
		return
	}
	next = len(lines)

	if !follow {
		return
	}

	gen := c.generation()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Millisecond):
		}
		if c.generation() != gen {
			return
		}

		lines, running := c.snapshot()
		if len(lines) > next {
			if !write(next, lines) {
				return
			}
			next = len(lines)
		}
		if !running {
			c.mu.Lock()
			hook := c.afterFollowEnds
			c.afterFollowEnds = nil
			c.mu.Unlock()
			if hook != nil {
				hook()
			}
			return
		}
	}
}

// ParseSince accepts the "<seconds>.<nanoseconds>" form the agent sends, which
// is what the daemon's ParseTimestamps understands at full precision.
func ParseSince(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	secs, nanos := s, "0"
	if i := strings.IndexByte(s, '.'); i >= 0 {
		secs, nanos = s[:i], s[i+1:]
	}
	sec, err := strconv.ParseInt(secs, 10, 64)
	if err != nil {
		return time.Time{}
	}
	nsec, err := strconv.ParseInt(nanos, 10, 64)
	if err != nil {
		nsec = 0
	}
	return time.Unix(sec, nsec).UTC()
}

// ContainerID builds a deterministic 64-hex container ID.
func ContainerID(n int) string { return fmt.Sprintf("%064x", n) }
