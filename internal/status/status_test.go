// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

func newTestServer(t *testing.T) (*Server, *metrics.Metrics) {
	t.Helper()
	m := metrics.New()
	return New("127.0.0.1:0", m.Registry, slog.New(slog.NewTextHandler(io.Discard, nil))), m
}

func get(t *testing.T, s *Server, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// Readiness must be false during startup so a scraper can see the agent exists
// and is not yet serving, rather than seeing nothing at all.
func TestHealthzReportsUnreadyUntilStartupFinishes(t *testing.T) {
	s, _ := newTestServer(t)

	rec := get(t, s, "/healthz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status before ready = %d, want 503", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "starting") {
		t.Errorf("body = %q, want it to say why", rec.Body.String())
	}

	s.SetReady(true)
	if rec := get(t, s, "/healthz"); rec.Code != http.StatusOK {
		t.Fatalf("status after ready = %d, want 200", rec.Code)
	}
}

func TestHealthzFailsWhenACheckFails(t *testing.T) {
	s, _ := newTestServer(t)
	s.SetReady(true)

	healthy := true
	s.AddCheck("clickhouse", func() bool { return healthy })

	if rec := get(t, s, "/healthz"); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 while the check passes", rec.Code)
	}

	// A fatal write error should surface here rather than leaving an operator
	// watching a silent backlog.
	healthy = false
	rec := get(t, s, "/healthz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 once the check fails", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "clickhouse") {
		t.Errorf("body = %q, want it to name the failing check", rec.Body.String())
	}

	healthy = true
	if rec := get(t, s, "/healthz"); rec.Code != http.StatusOK {
		t.Fatal("readiness should recover when the check recovers")
	}
}

func TestMetricsEndpointExposesEveryDocumentedSeries(t *testing.T) {
	s, _ := newTestServer(t)

	rec := get(t, s, "/metrics")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	want := []string{
		// The compatibility metric, which existing alerts and the error-spike
		// runbook are written against.
		"kive_log_errors_total",

		"kive_node_agent_log_lines_read_total",
		"kive_node_agent_log_lines_written_total",
		"kive_node_agent_log_lines_dropped_total",
		"kive_node_agent_log_lines_truncated_total",
		"kive_node_agent_log_lines_duplicate_total",
		"kive_node_agent_log_lines_parse_errors_total",
		"kive_node_agent_write_batches_total",
		"kive_node_agent_write_errors_total",
		"kive_node_agent_write_rows_retried_total",
		"kive_node_agent_write_duration_seconds",
		"kive_node_agent_tail_starts_total",
		"kive_node_agent_tail_reconnects_total",
		"kive_node_agent_containers_refused_total",
		"kive_node_agent_docker_events_total",
		"kive_node_agent_docker_event_stream_errors_total",
		"kive_node_agent_cursor_persist_errors_total",
		"kive_node_agent_tails",
		"kive_node_agent_containers_unsupported",
		"kive_node_agent_catchup",
		"kive_node_agent_write_queue_length",
		"kive_node_agent_write_queue_capacity",
		"kive_node_agent_write_queue_blocked",
		"kive_node_agent_write_stalled_seconds",
		"kive_node_agent_cursors",
		"kive_node_agent_docker_up",
		"kive_node_agent_clickhouse_up",
		"kive_node_agent_build_info",

		// Go and process collectors, so heap can be compared to GOMEMLIMIT.
		"go_memstats_alloc_bytes",
		"process_resident_memory_bytes",
	}
	for _, name := range want {
		if !strings.Contains(body, name) {
			t.Errorf("/metrics does not expose %s", name)
		}
	}
}

// Alerts that reference a label set need it to exist at zero rather than appear
// only after the first occurrence.
func TestZeroValuedSeriesArePresentAtStartup(t *testing.T) {
	s, _ := newTestServer(t)
	body := get(t, s, "/metrics").Body.String()

	for _, series := range []string{
		`kive_node_agent_log_lines_dropped_total{reason="rate_limit"} 0`,
		`kive_node_agent_write_errors_total{kind="fatal"} 0`,
		`kive_node_agent_write_errors_total{kind="retryable"} 0`,
		`kive_node_agent_docker_events_total{type="die"} 0`,
		// Without a zero series this metric would be absent from /metrics until
		// the first error, breaking rate() continuity across an agent restart.
		`kive_log_errors_total{source_bucket="unknown",source_job="unknown"} 0`,
	} {
		if !strings.Contains(body, series) {
			t.Errorf("/metrics should pre-declare %s", series)
		}
	}
}

func TestBuildInfoCarriesVersionLabels(t *testing.T) {
	s, _ := newTestServer(t)
	body := get(t, s, "/metrics").Body.String()

	if !strings.Contains(body, `kive_node_agent_build_info{commit=`) {
		t.Error("build_info should carry commit, version and go_version labels")
	}
	if !strings.Contains(body, "go_version=") {
		t.Error("build_info should include the Go toolchain version")
	}
}

func TestLogErrorsCounterUsesCollectorLabels(t *testing.T) {
	s, m := newTestServer(t)

	m.ObserveLogError("bkt7", "postgres")
	m.ObserveLogError("", "")

	body := get(t, s, "/metrics").Body.String()
	if !strings.Contains(body, `kive_log_errors_total{source_bucket="bkt7",source_job="postgres"} 1`) {
		t.Error("kive_log_errors_total should keep the count connector's label names")
	}
	// The collector's connector defaulted missing attributes to "unknown".
	if !strings.Contains(body, `kive_log_errors_total{source_bucket="unknown",source_job="unknown"} 1`) {
		t.Error("unlabelled containers should be counted as unknown/unknown")
	}
}

func TestRootRedirectsToMetrics(t *testing.T) {
	s, _ := newTestServer(t)

	rec := get(t, s, "/")
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want a redirect", rec.Code)
	}
	if rec.Header().Get("Location") != "/metrics" {
		t.Errorf("Location = %q, want /metrics", rec.Header().Get("Location"))
	}

	if rec := get(t, s, "/nonsense"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown path status = %d, want 404", rec.Code)
	}
}

func TestStartBindsSynchronously(t *testing.T) {
	m := metrics.New()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// A port conflict must be reported at startup, not swallowed by a
	// background goroutine.
	s := New("127.0.0.1:0", m.Registry, log)
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	bad := New("256.256.256.256:99999", m.Registry, log)
	if err := bad.Start(); err == nil {
		t.Fatal("binding an invalid address should fail immediately")
	}
}
