// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package version carries build metadata stamped in via -ldflags.
package version

import "runtime"

var (
	// Version is the agent release, set with -X at build time.
	Version = "dev"
	// Commit is the git revision, set with -X at build time.
	Commit = "unknown"
)

// GoVersion reports the toolchain the binary was built with.
func GoVersion() string { return runtime.Version() }
