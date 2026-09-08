// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kive-sh/kive_node_agent/internal/metrics"
)

func TestLiveMetricsScrapeContainsAgentCatalog(t *testing.T) {
	url := os.Getenv("KIVE_TEST_METRICS_URL")
	if url == "" {
		url = "http://127.0.0.1:8080/metrics"
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Skipf("metrics endpoint unavailable at %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, err := metrics.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	required := metrics.AgentMetricNames()
	metrics.AssertTextContainsMetrics(t, body, required)

	spewer := `container_id="/docker/kive_test_spewer"`
	for _, needle := range []string{
		"container_info",
		"container_restarts_total",
		"container_resources_memory_rss_bytes",
		spewer,
	} {
		if !strings.Contains(body, needle) {
			t.Errorf("live scrape missing %q", needle)
		}
	}

	if strings.Contains(body, "container_resources_cpu_pressure_waiting_seconds_total") {
		for _, needle := range metrics.ContainerPSIMetricNames() {
			if !strings.Contains(body, needle) {
				t.Errorf("v2 host missing PSI metric %q", needle)
			}
		}
	}
}

func TestLiveMetricsScrapeIsReadable(t *testing.T) {
	url := os.Getenv("KIVE_TEST_METRICS_URL")
	if url == "" {
		url = "http://127.0.0.1:8080/metrics"
	}
	resp, err := http.Get(url)
	if err != nil {
		t.Skipf("metrics endpoint unavailable: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
}
