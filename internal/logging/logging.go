// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package logging provides the agent's own structured stderr logger.
//
// Output is rate limited. The agent runs on every worker beside production
// data services, so a pathological loop (an unreadable container retried in a
// tight cycle, say) must not be able to fill the host disk or the agent's own
// heap with its complaints.
package logging

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"

	"golang.org/x/time/rate"
)

// Handler wraps a slog.Handler with a token bucket. Records that exceed the
// budget are discarded and counted; Dropped exposes the tally so the agent can
// report it rather than silently losing diagnostics.
type Handler struct {
	inner slog.Handler

	// Errors get their own bucket. Sharing one means a chatty loop at info
	// level spends the budget an error needs to be seen at all, which inverts
	// the priority: the errors are why the log exists. Both are still capped,
	// because either can loop.
	limiter    *rate.Limiter
	errLimiter *rate.Limiter

	dropped *atomic.Uint64
}

// NewHandler builds a rate-limited JSON handler writing to stderr. perSecond
// and burst apply to errors and to everything else separately, so the ceiling
// on total output is twice each.
func NewHandler(level slog.Level, perSecond, burst int) *Handler {
	return &Handler{
		inner:      slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}),
		limiter:    rate.NewLimiter(rate.Limit(perSecond), burst),
		errLimiter: rate.NewLimiter(rate.Limit(perSecond), burst),
		dropped:    new(atomic.Uint64),
	}
}

func (h *Handler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}

func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	limiter := h.limiter
	if r.Level >= slog.LevelError {
		limiter = h.errLimiter
	}
	if !limiter.Allow() {
		h.dropped.Add(1)
		return nil
	}
	return h.inner.Handle(ctx, r)
}

// The buckets and the tally are shared with the parent rather than copied, so a
// logger derived with With() cannot hand itself a fresh budget.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.derive(h.inner.WithAttrs(attrs))
}

func (h *Handler) WithGroup(name string) slog.Handler {
	return h.derive(h.inner.WithGroup(name))
}

func (h *Handler) derive(inner slog.Handler) slog.Handler {
	return &Handler{
		inner:      inner,
		limiter:    h.limiter,
		errLimiter: h.errLimiter,
		dropped:    h.dropped,
	}
}

// Dropped reports how many records the rate limiter discarded.
func (h *Handler) Dropped() uint64 { return h.dropped.Load() }

// ParseLevel maps a config string onto a slog level, defaulting to info.
func ParseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
