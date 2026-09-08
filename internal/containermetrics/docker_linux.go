// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package containermetrics

import (
	"context"
	"regexp"
	"strings"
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

func listContainers(ctx context.Context, cli *client.Client, allowlist *regexp.Regexp, selfID string) ([]containerTarget, error) {
	list, err := cli.ContainerList(ctx, container.ListOptions{})
	if err != nil {
		return nil, err
	}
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
		inspectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		insp, err := cli.ContainerInspect(inspectCtx, c.ID)
		cancel()
		if err != nil {
			continue
		}
		if insp.State == nil || !insp.State.Running || insp.State.Pid <= 0 {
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
		out = append(out, containerTarget{
			ResourceID:   rid,
			PID:          insp.State.Pid,
			Image:        image,
			StartedAt:    startedAt,
			RestartCount: uint64(insp.RestartCount),
		})
	}
	return out, nil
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
