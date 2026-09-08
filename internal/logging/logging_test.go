// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"context"
	"log/slog"
	"testing"

	"golang.org/x/time/rate"
)

// countingHandler records what actually made it past the rate limiter.
type countingHandler struct {
	levels []slog.Level
}

func (c *countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (c *countingHandler) Handle(_ context.Context, r slog.Record) error {
	c.levels = append(c.levels, r.Level)
	return nil
}

func (c *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *countingHandler) WithGroup(string) slog.Handler      { return c }

// testHandler is NewHandler with the JSON sink swapped out and the buckets shrunk
// so exhausting them does not depend on wall clock.
func testHandler(inner slog.Handler, burst int) *Handler {
	h := NewHandler(slog.LevelDebug, 1, burst)
	h.inner = inner
	h.limiter = rate.NewLimiter(0, burst)
	h.errLimiter = rate.NewLimiter(0, burst)
	return h
}

// A single shared bucket means a loop logging at info spends the budget an error
// needs. The errors are the reason the log exists, so they get their own.
func TestAnInfoFloodDoesNotSpendTheErrorBudget(t *testing.T) {
	inner := &countingHandler{}
	h := testHandler(inner, 4)
	log := slog.New(h)

	for i := 0; i < 100; i++ {
		log.Info("chatter")
	}
	log.Error("the one that matters")

	var errors int
	for _, l := range inner.levels {
		if l == slog.LevelError {
			errors++
		}
	}
	if errors != 1 {
		t.Fatalf("errors written = %d, want 1; the info flood swallowed it", errors)
	}
	if h.Dropped() == 0 {
		t.Fatal("Dropped = 0, but the info flood was well past the burst")
	}
}

func TestDroppedCountsWhatWasDiscarded(t *testing.T) {
	inner := &countingHandler{}
	h := testHandler(inner, 2)
	log := slog.New(h)

	for i := 0; i < 10; i++ {
		log.Info("chatter")
	}
	if len(inner.levels) != 2 {
		t.Fatalf("records written = %d, want the burst of 2", len(inner.levels))
	}
	if got := h.Dropped(); got != 8 {
		t.Fatalf("Dropped = %d, want 8", got)
	}
}

// A derived logger must not hand itself a fresh budget, or every With() call
// would multiply the output ceiling.
func TestDerivedLoggersShareTheBudgetAndTheTally(t *testing.T) {
	inner := &countingHandler{}
	h := testHandler(inner, 2)

	parent := slog.New(h)
	child := parent.With("container", "svc")
	grandchild := child.WithGroup("g")

	parent.Info("one")
	child.Info("two")
	grandchild.Info("three")
	child.Info("four")

	if len(inner.levels) != 2 {
		t.Fatalf("records written = %d, want the shared burst of 2", len(inner.levels))
	}
	if got := h.Dropped(); got != 2 {
		t.Fatalf("Dropped on the parent = %d, want 2; the tally is not shared", got)
	}
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]slog.Level{
		"debug":    slog.LevelDebug,
		"DEBUG":    slog.LevelDebug,
		" warn ":   slog.LevelWarn,
		"warning":  slog.LevelWarn,
		"error":    slog.LevelError,
		"info":     slog.LevelInfo,
		"":         slog.LevelInfo,
		"nonsense": slog.LevelInfo,
	} {
		if got := ParseLevel(in); got != want {
			t.Errorf("ParseLevel(%q) = %v, want %v", in, got, want)
		}
	}
}
