// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package cursor

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newStore(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cursors.json")
	s, err := Open(Options{Path: path})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s, path
}

func TestCommitAndGet(t *testing.T) {
	s, _ := newStore(t)
	ts := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)

	if _, ok := s.Get("svc"); ok {
		t.Fatal("a fresh store must report no cursor, so the tail starts with Tail=0")
	}

	s.Commit("svc", "id1", ts, []uint64{7, 8})
	c, ok := s.Get("svc")
	if !ok {
		t.Fatal("cursor missing after commit")
	}
	if !c.LastTS.Equal(ts) {
		t.Errorf("LastTS = %v, want %v", c.LastTS, ts)
	}
	if c.ID != "id1" {
		t.Errorf("ID = %q, want id1", c.ID)
	}
	if len(c.RecentHash) != 2 {
		t.Errorf("RecentHash = %v, want two entries", c.RecentHash)
	}
}

// A cursor must never move backwards: an out-of-order line would otherwise
// rewind the watermark and cause the same range to be replayed forever.
func TestCommitNeverMovesBackwards(t *testing.T) {
	s, _ := newStore(t)
	newer := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	older := newer.Add(-time.Minute)

	s.Commit("svc", "id1", newer, []uint64{1})
	s.Commit("svc", "id1", older, []uint64{2})

	c, _ := s.Get("svc")
	if !c.LastTS.Equal(newer) {
		t.Fatalf("LastTS = %v, want it to stay at %v", c.LastTS, newer)
	}
}

// Several lines can share a timestamp. Committing the same watermark again must
// widen the dedupe window rather than replace it, or resume re-writes siblings.
func TestCommitAtSameTimestampWidensWindow(t *testing.T) {
	s, _ := newStore(t)
	ts := time.Now().UTC()

	s.Commit("svc", "id1", ts, []uint64{1})
	s.Commit("svc", "id1", ts, []uint64{2})

	if !s.Seen("svc", ts, 1) || !s.Seen("svc", ts, 2) {
		t.Fatal("both fingerprints at the watermark should be remembered")
	}
}

func TestSeen(t *testing.T) {
	s, _ := newStore(t)
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s.Commit("svc", "id1", ts, []uint64{HashLine("hello")})

	if !s.Seen("svc", ts, HashLine("hello")) {
		t.Error("the boundary line Docker re-delivers must be recognized")
	}
	if s.Seen("svc", ts, HashLine("different")) {
		t.Error("a different line at the same timestamp is new data, not a duplicate")
	}
	// Later lines are new by definition and must never be suppressed: dropping
	// one would be real loss, whereas a duplicate is merely noise.
	if s.Seen("svc", ts.Add(time.Nanosecond), HashLine("hello")) {
		t.Error("a line after the watermark must never be treated as seen")
	}
	if s.Seen("unknown", ts, HashLine("hello")) {
		t.Error("an unknown container has no dedupe window")
	}
}

func TestRecentHashesAreBounded(t *testing.T) {
	s, _ := newStore(t)
	ts := time.Now().UTC()

	hashes := make([]uint64, 0, 500)
	for i := 0; i < 500; i++ {
		hashes = append(hashes, uint64(i))
	}
	s.Commit("svc", "id1", ts, hashes)

	c, _ := s.Get("svc")
	if len(c.RecentHash) != MaxRecentHashes {
		t.Fatalf("RecentHash length = %d, want %d", len(c.RecentHash), MaxRecentHashes)
	}
	// The most recent entries are the ones a resume will encounter.
	if !s.Seen("svc", ts, 499) {
		t.Error("the newest fingerprints should be the ones retained")
	}
}

func TestFlushAndReload(t *testing.T) {
	s, path := newStore(t)
	ts := time.Date(2026, 1, 2, 3, 4, 5, 999, time.UTC)
	s.Commit("svc", "id1", ts, []uint64{42})

	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	reopened, err := Open(Options{Path: path})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	c, ok := reopened.Get("svc")
	if !ok {
		t.Fatal("cursor did not survive a restart")
	}
	if !c.LastTS.Equal(ts) {
		t.Errorf("LastTS after reload = %v, want %v", c.LastTS, ts)
	}
	if !reopened.Seen("svc", ts, 42) {
		t.Error("the dedupe window must survive a restart too, or resume duplicates the boundary")
	}
}

// Persistence is atomic, so a reader always sees a complete file. Leftover
// temp files would accumulate in /data forever.
func TestFlushLeavesNoTempFiles(t *testing.T) {
	s, path := newStore(t)
	s.Commit("svc", "id1", time.Now(), []uint64{1})
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "cursors.json" {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("directory contains %v, want only cursors.json", names)
	}
}

func TestFlushIsSkippedWhenClean(t *testing.T) {
	s, path := newStore(t)
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("an unmodified store should not write a file at all")
	}
}

// A torn file is what a power loss during a write looks like. Refusing to start
// would be worse than replaying from the stream head.
func TestTornFileRecoversAsEmpty(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cursors.json")
	if err := os.WriteFile(path, []byte(`[{"name":"svc","last_`), 0o644); err != nil {
		t.Fatal(err)
	}

	s, err := Open(Options{Path: path})
	if err == nil {
		t.Error("a torn file should be reported")
	}
	if s == nil {
		t.Fatal("a usable store must still be returned so the agent can start")
	}
	if s.Len() != 0 {
		t.Errorf("recovered store has %d entries, want 0", s.Len())
	}

	// And it must still be usable.
	s.Commit("svc", "id1", time.Now(), []uint64{1})
	if s.Len() != 1 {
		t.Error("the recovered store should accept new commits")
	}
}

func TestMissingFileIsNotAnError(t *testing.T) {
	s, err := Open(Options{Path: filepath.Join(t.TempDir(), "absent.json")})
	if err != nil {
		t.Fatalf("a missing cursor file is the normal first start, got: %v", err)
	}
	if s.Len() != 0 {
		t.Errorf("Len = %d, want 0", s.Len())
	}
}

func TestEvictionBoundsTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursors.json")
	s, err := Open(Options{Path: path, MaxEntries: 3})
	if err != nil {
		t.Fatal(err)
	}

	base := time.Now()
	for i := 0; i < 10; i++ {
		s.Commit(string(rune('a'+i)), "id", base.Add(time.Duration(i)*time.Second), []uint64{uint64(i)})
		// Commit stamps UpdatedAt with wall time, so nudge them apart.
		time.Sleep(time.Millisecond)
	}

	if s.Len() > 3 {
		t.Fatalf("Len = %d, want at most 3", s.Len())
	}
	// Eviction is least-recently-updated, so the newest names survive.
	if _, ok := s.Get("j"); !ok {
		t.Error("the most recently updated cursor was evicted")
	}
}

func TestStaleCursorsAreEvicted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursors.json")
	stale := []*Cursor{{
		Name:      "long-gone",
		LastTS:    time.Now().Add(-72 * time.Hour),
		UpdatedAt: time.Now().Add(-72 * time.Hour),
	}}
	data, _ := json.Marshal(stale)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	s, err := Open(Options{Path: path, MaxAge: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want the stale cursor dropped", s.Len())
	}
}

// The hash is pinned rather than merely checked for self-consistency: these
// values are persisted in the cursor file and read back by a later build.
// Changing the algorithm would silently invalidate every dedupe window across
// an upgrade, and the first symptom would be duplicated lines in ClickHouse.
func TestHashLineIsStableAcrossBuilds(t *testing.T) {
	cases := map[string]uint64{
		"hello": 0xa430d84680aabd0b, // FNV-1a, 64 bit
		"hellp": 0xa430e54680aad322,
	}
	for input, want := range cases {
		if got := HashLine(input); got != want {
			t.Errorf("HashLine(%q) = %#x, want %#x", input, got, want)
		}
	}
}

func TestConcurrentCommitAndSeen(t *testing.T) {
	s, _ := newStore(t)
	ts := time.Now()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			s.Commit("svc", "id1", ts.Add(time.Duration(i)), []uint64{uint64(i)})
		}
	}()
	for i := 0; i < 1000; i++ {
		s.Seen("svc", ts, uint64(i))
		s.Len()
	}
	<-done
}
