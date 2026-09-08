#!/bin/sh
# Copyright 2026 Kiruba Sankar Swaminathan
# SPDX-License-Identifier: Apache-2.0

# Emits a monotonically increasing counter, resuming from /state across
# restarts. A gap in the sequence downstream is unambiguous evidence of lost
# logs; without the persisted counter a restart would simply start over and hide
# exactly the failure this test is looking for.
set -eu

STATE=/state/counter
[ -f "$STATE" ] || echo 0 > "$STATE"
n=$(cat "$STATE")

while true; do
  n=$((n + 1))
  echo "$n" > "$STATE"

  # Every tenth line is an error, so the severity classifier and
  # kive_log_errors_total have something to do.
  if [ $((n % 10)) -eq 0 ]; then
    echo "[ERROR] seq=$n synthetic failure" >&2
  else
    echo "seq=$n hello from the spewer"
  fi

  sleep 0.02
done
