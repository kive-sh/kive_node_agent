// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package status serves the agent's HTTP surface: Prometheus metrics and a
// readiness probe.
package status

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server exposes /metrics and /healthz.
type Server struct {
	http *http.Server
	addr string
	log  *slog.Logger

	ready atomic.Bool

	mu     sync.RWMutex
	checks map[string]func() bool
}

// New builds the server. Metrics are served from the agent's private registry
// rather than the default one, so no dependency can quietly register a
// collector into the agent's output.
func New(addr string, reg *prometheus.Registry, log *slog.Logger) *Server {
	s := &Server{
		addr:   addr,
		log:    log,
		checks: make(map[string]func() bool),
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
		// One scrape at a time. The agent's memory ceiling leaves no room for
		// several concurrent gathers of the same registry.
		MaxRequestsInFlight: 1,
	}))
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.Redirect(w, r, "/metrics", http.StatusFound)
	})

	s.http = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s
}

// AddCheck registers a readiness condition evaluated on every probe.
func (s *Server) AddCheck(name string, fn func() bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = fn
}

// SetReady flips the probe once startup has completed.
func (s *Server) SetReady(ready bool) { s.ready.Store(ready) }

// Start binds the listener and serves in the background. Binding synchronously
// means a port conflict is reported at startup instead of vanishing into a
// goroutine.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("status: listen on %s: %w", s.addr, err)
	}
	go func() {
		if err := s.http.Serve(ln); err != nil && err != http.ErrServerClosed {
			s.log.Error("status server stopped", "error", err)
		}
	}()
	return nil
}

// Shutdown stops the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.http.Shutdown(ctx)
}

// ServeHTTP exposes the handler for tests without binding a port.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.http.Handler.ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	var failures []string
	if !s.ready.Load() {
		failures = append(failures, "starting")
	}

	s.mu.RLock()
	for name, fn := range s.checks {
		if !fn() {
			failures = append(failures, name)
		}
	}
	s.mu.RUnlock()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if len(failures) == 0 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
		return
	}
	sort.Strings(failures)
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = fmt.Fprintf(w, "unhealthy: %s\n", strings.Join(failures, ", "))
}
