#!/bin/sh
# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$root"

SPDX='SPDX-License-Identifier: Apache-2.0'
missing=0

check_file() {
	file=$1
	if ! grep -qF "$SPDX" "$file"; then
		echo "missing license header: $file" >&2
		missing=1
	fi
}

if [ ! -f LICENSE ]; then
	echo "missing LICENSE file" >&2
	missing=1
fi

while IFS= read -r file; do
	check_file "$file"
done <<EOF
$(find cmd internal test -name '*.go' ! -path '*/testdata/*')
EOF

for file in \
	Dockerfile \
	Makefile \
	.golangci.yml \
	.github/workflows/ci.yml \
	docker-compose.yml \
	test/docker-compose.yml \
	test/smoke/docker-compose.yml \
	test/test-stack.sh \
	test/smoke/smoke.sh \
	test/smoke/spewer.sh \
	README.md \
	scripts/license-check.sh \
	scripts/stamp-bpf.sh
do
	if [ -f "$file" ]; then
		check_file "$file"
	fi
done

if [ "$missing" -ne 0 ]; then
	exit 1
fi

echo "license headers OK"
