// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"

	"github.com/kive-sh/kive_node_agent/internal/dockerutil"
)

var dockerNameRE = regexp.MustCompile(`^/(.+)$`)

type containerTarget struct {
	ResourceID   string
	PID          int
	Image        string
	StartedAt    string
	RestartCount uint64
}

type cachedInspect struct {
	resourceID   string
	pid          int
	image        string
	startedAt    string
	restartCount uint64
}

type inspectCache struct {
	mu   sync.Mutex
	byID map[string]cachedInspect
}

func newInspectCache() *inspectCache {
	return &inspectCache{byID: map[string]cachedInspect{}}
}

func (ic *inspectCache) targets(ctx context.Context, cli *client.Client, allowlist *regexp.Regexp, selfID string) ([]containerTarget, error) {
	list, err := cli.ContainerList(ctx, container.ListOptions{})
	if err != nil {
		return nil, err
	}

	ic.mu.Lock()
	defer ic.mu.Unlock()

	seen := make(map[string]struct{}, len(list))
	var out []containerTarget

	for _, c := range list {
		if c.State != "running" {
			continue
		}
		if dockerutil.IsSelf(c.ID, selfID) {
			continue
		}
		name := dockerContainerName(c.Names)
		if name == "" {
			continue
		}
		rid := dockerutil.ResourceID(name)
		if allowlist != nil && !allowlist.MatchString(rid) {
			continue
		}
		seen[c.ID] = struct{}{}

		if cached, ok := ic.byID[c.ID]; ok && procAlive(cached.pid) {
			out = append(out, containerTarget{
				ResourceID:   cached.resourceID,
				PID:          cached.pid,
				Image:        cached.image,
				StartedAt:    cached.startedAt,
				RestartCount: cached.restartCount,
			})
			continue
		}

		inspectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		insp, err := cli.ContainerInspect(inspectCtx, c.ID)
		cancel()
		if err != nil {
			continue
		}
		if insp.State == nil || !insp.State.Running || insp.State.Pid <= 0 {
			delete(ic.byID, c.ID)
			continue
		}
		image := ""
		if insp.Config != nil {
			image = insp.Config.Image
		}
		startedAt := ""
		if insp.State != nil {
			startedAt = insp.State.StartedAt
		}
		entry := cachedInspect{
			resourceID:   rid,
			pid:          insp.State.Pid,
			image:        image,
			startedAt:    startedAt,
			restartCount: uint64(insp.RestartCount),
		}
		ic.byID[c.ID] = entry
		out = append(out, containerTarget{
			ResourceID:   entry.resourceID,
			PID:          entry.pid,
			Image:        entry.image,
			StartedAt:    entry.startedAt,
			RestartCount: entry.restartCount,
		})
	}

	for id := range ic.byID {
		if _, ok := seen[id]; !ok {
			delete(ic.byID, id)
		}
	}
	return out, nil
}

func procAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	_, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid)))
	return err == nil
}

func dockerContainerName(names []string) string {
	if len(names) == 0 {
		return ""
	}
	n := names[0]
	if m := dockerNameRE.FindStringSubmatch(n); len(m) == 2 {
		return m[1]
	}
	return strings.TrimPrefix(n, "/")
}
