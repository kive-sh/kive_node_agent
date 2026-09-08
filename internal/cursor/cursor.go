// Package cursor tracks how far each container's log has been durably written.
//
// The agent never buffers log bodies on disk; Docker's own log file is the
// backlog. All that is persisted is a per-container watermark, which is enough
// to resume a stream exactly where the last acknowledged insert ended.
//
// Cursors are keyed by container *name* rather than ID. A redeploy replaces the
// container and its ID, but `<bucket_id>-<job>` is stable, so the watermark
// survives recreation.
package cursor

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// maxRecentHashes bounds the dedupe window carried per container.
const maxRecentHashes = 128

// Cursor is the durable watermark for one container name.
type Cursor struct {
	Name string `json:"name"`
	ID   string `json:"id"`
	// LastTS is the timestamp of the newest line ClickHouse has acknowledged.
	LastTS time.Time `json:"last_ts"`
	// RecentHash fingerprints the lines sharing LastTS. Docker's `since`
	// filter is inclusive, so resuming re-delivers those exact lines; this is
	// what lets us drop them instead of writing duplicates.
	RecentHash []uint64  `json:"recent_hash"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Options configures a Store.
type Options struct {
	Path string
	// MaxEntries bounds the file. Zero means 1024.
	MaxEntries int
	// MaxAge evicts cursors for containers not seen recently. Zero means 24h.
	MaxAge time.Duration
}

// Store is a concurrency-safe set of cursors with atomic persistence.
type Store struct {
	path       string
	maxEntries int
	maxAge     time.Duration

	mu      sync.RWMutex
	entries map[string]*Cursor
	dirty   bool
	// degraded records that the cursor file cannot be written. The agent keeps
	// running (losing only restart resumption), rather than refusing to ship
	// logs because a volume is read-only.
	degraded bool
}

// HashLine fingerprints a log body for the dedupe window.
func HashLine(body string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(body))
	return h.Sum64()
}

// Open loads the cursor file. A missing file is normal on first start. A
// corrupt or truncated file is reported and treated as empty: refusing to start
// because of a torn write would be worse than replaying from the stream head.
func Open(opts Options) (*Store, error) {
	if opts.Path == "" {
		return nil, errors.New("cursor: path is required")
	}
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = 1024
	}
	if opts.MaxAge <= 0 {
		opts.MaxAge = 24 * time.Hour
	}

	s := &Store{
		path:       opts.Path,
		maxEntries: opts.MaxEntries,
		maxAge:     opts.MaxAge,
		entries:    make(map[string]*Cursor),
	}

	data, err := os.ReadFile(opts.Path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return s, nil
	case err != nil:
		return s, fmt.Errorf("cursor: read %s: %w", opts.Path, err)
	}

	var list []*Cursor
	if err := json.Unmarshal(data, &list); err != nil {
		return s, fmt.Errorf("cursor: parse %s (starting empty): %w", opts.Path, err)
	}
	for _, c := range list {
		if c == nil || c.Name == "" {
			continue
		}
		if len(c.RecentHash) > maxRecentHashes {
			c.RecentHash = c.RecentHash[:maxRecentHashes]
		}
		s.entries[c.Name] = c
	}
	s.evictLocked()
	return s, nil
}

// Get returns the cursor for a container name.
func (s *Store) Get(name string) (Cursor, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.entries[name]
	if !ok {
		return Cursor{}, false
	}
	return *c, true
}

// Commit advances a cursor to ts. hashes must fingerprint every line at exactly
// ts, so the resume overlap can be recognized.
//
// Callers must only commit after ClickHouse has acknowledged the rows: the
// whole at-least-once guarantee rests on this being an ack, not an enqueue.
func (s *Store) Commit(name, id string, ts time.Time, hashes []uint64) {
	if name == "" || ts.IsZero() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	c, ok := s.entries[name]
	if !ok {
		c = &Cursor{Name: name}
		s.entries[name] = c
	}
	switch {
	case ts.After(c.LastTS):
		c.LastTS = ts
		c.RecentHash = trimHashes(hashes)
	case ts.Equal(c.LastTS):
		// Same watermark, more lines sharing it: widen the dedupe window.
		c.RecentHash = trimHashes(append(c.RecentHash, hashes...))
	}
	c.ID = id
	c.UpdatedAt = time.Now()
	s.dirty = true
	s.evictLocked()
}

// Seen reports whether a line was already written. Only an exact (timestamp,
// hash) match counts. Anything else is allowed through, because duplicating a
// line is acceptable under at-least-once delivery and losing one is not.
func (s *Store) Seen(name string, ts time.Time, hash uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.entries[name]
	if !ok || !ts.Equal(c.LastTS) {
		return false
	}
	for _, h := range c.RecentHash {
		if h == hash {
			return true
		}
	}
	return false
}

// Len reports how many cursors are tracked.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// Degraded reports whether persistence has failed.
func (s *Store) Degraded() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.degraded
}

// Flush writes the cursor file atomically: temp file, fsync, rename, then fsync
// the directory. A reader therefore sees either the old file or the new one,
// never a partial write.
func (s *Store) Flush() error {
	s.mu.Lock()
	if !s.dirty {
		s.mu.Unlock()
		return nil
	}
	list := make([]*Cursor, 0, len(s.entries))
	for _, c := range s.entries {
		clone := *c
		list = append(list, &clone)
	}
	s.mu.Unlock()

	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })

	data, err := json.Marshal(list)
	if err != nil {
		return fmt.Errorf("cursor: marshal: %w", err)
	}

	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".cursors-*.tmp")
	if err != nil {
		s.markDegraded()
		return fmt.Errorf("cursor: create temp in %s: %w", dir, err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		s.markDegraded()
		return fmt.Errorf("cursor: write temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		s.markDegraded()
		return fmt.Errorf("cursor: sync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		s.markDegraded()
		return fmt.Errorf("cursor: close temp: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		s.markDegraded()
		return fmt.Errorf("cursor: rename into place: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}

	s.mu.Lock()
	s.dirty = false
	s.degraded = false
	s.mu.Unlock()
	return nil
}

func (s *Store) markDegraded() {
	s.mu.Lock()
	s.degraded = true
	s.mu.Unlock()
}

// evictLocked keeps the file bounded. Callers hold the write lock.
func (s *Store) evictLocked() {
	cutoff := time.Now().Add(-s.maxAge)
	for name, c := range s.entries {
		if !c.UpdatedAt.IsZero() && c.UpdatedAt.Before(cutoff) {
			delete(s.entries, name)
		}
	}
	if len(s.entries) <= s.maxEntries {
		return
	}
	type aged struct {
		name string
		at   time.Time
	}
	all := make([]aged, 0, len(s.entries))
	for name, c := range s.entries {
		all = append(all, aged{name: name, at: c.UpdatedAt})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
	for i := 0; i < len(all)-s.maxEntries; i++ {
		delete(s.entries, all[i].name)
	}
}

func trimHashes(h []uint64) []uint64 {
	if len(h) <= maxRecentHashes {
		out := make([]uint64, len(h))
		copy(out, h)
		return out
	}
	out := make([]uint64, maxRecentHashes)
	copy(out, h[len(h)-maxRecentHashes:])
	return out
}
