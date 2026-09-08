//go:build linux

package nodemetrics

import (
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
)

// Register adds the host resource collector to reg.
func Register(reg *prometheus.Registry, procRoot string, log *slog.Logger) error {
	c := NewCollector(procRoot, log)
	if err := reg.Register(c); err != nil {
		return fmt.Errorf("register node metrics collector: %w", err)
	}
	return nil
}
