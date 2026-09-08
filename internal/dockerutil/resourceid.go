// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerutil

// ResourceID is the identifier matched by --container-allowlist.
func ResourceID(name string) string {
	return "/docker/" + name
}
