#!/bin/sh
# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

# bpf2go does not emit a license header. The license checker requires one
# on every Go file under internal/, including files generated at build time.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
dir=$root/internal/topology/bpf
header='// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0'

found=0
for f in "$dir"/topo_bpf*.go; do
	[ -f "$f" ] || continue
	found=1
	if grep -qF 'SPDX-License-Identifier: Apache-2.0' "$f"; then
		continue
	fi
	tmp=$(mktemp)
	printf '%s\n\n' "$header" | cat - "$f" >"$tmp"
	mv "$tmp" "$f"
done

if [ "$found" -eq 0 ]; then
	echo "stamp-bpf: no generated Go files in $dir" >&2
	exit 1
fi
