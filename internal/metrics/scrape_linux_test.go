// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package metrics

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/kive-sh/kive_node_agent/internal/containermetrics"
	"github.com/kive-sh/kive_node_agent/internal/nodemetrics"
	"github.com/kive-sh/kive_node_agent/internal/status"
)

func TestFullMetricsScrapeContainsAgentCatalog(t *testing.T) {
	m := New()
	if err := m.RegisterDroppedLogRecords(func() float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	nodeProc, err := filepath.Abs(filepath.Join("..", "nodemetrics", "testdata", "proc"))
	if err != nil {
		t.Fatal(err)
	}
	containerProc, err := filepath.Abs(filepath.Join("..", "containermetrics", "testdata", "proc"))
	if err != nil {
		t.Fatal(err)
	}
	containerCgroup, err := filepath.Abs(filepath.Join("..", "containermetrics", "testdata", "cgroup-v1"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := nodemetrics.RegisterFixtures(m.Registry, nodeProc, log); err != nil {
		t.Fatal(err)
	}
	if _, err := containermetrics.RegisterFixtures(m.Registry, containerProc, containerCgroup, log); err != nil {
		t.Fatal(err)
	}

	s := status.New("127.0.0.1:0", m.Registry, log)
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	AssertTextContainsMetrics(t, rec.Body.String(), AgentMetricNames())
}
