#!/usr/bin/env bash
# Step B batch 1: pinned lab flags (-electionTimeout=3s), decomposition, 3 runs per case.
cd "$(dirname "$0")"
for n in 1 2 3; do
  for c in "pc-kill leader" "master-kill leader" "data-kill leader" "pc-kill follower" "pc-cut leader"; do
    ./run_failover.sh base run $c $n --pre 12 --post 45 >/dev/null 2>&1 || echo "FAILED base $c $n"
    echo "$(date +%T) base $c $n"
  done
done
