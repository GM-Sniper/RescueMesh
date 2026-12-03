#!/usr/bin/env bash
# Step B driver: one measured failure (or one soak) on a FRESH pinned-4.56 cluster built from
# deploy/seaweedfs-docker plus failover.override.yml.
#
#   ./run_failover.sh <label> run  <mode> <target> <n>      e.g.  base run pc-kill leader 1
#   ./run_failover.sh <label> soak <name> [failover.py soak args]
#   MASTER_EXTRA="-electionTimeout=1500ms" ./run_failover.sh et1500 run pc-kill leader 1
#
# <label> names the master setting; MASTER_EXTRA holds its flags (empty = the pinned lab flags).
# NETEM="<tc netem args>" degrades every PC's link during the run (see below).
# Results: results/<label>-<mode>-<target>-<n>.json (+ .log). Windows Git Bash: MSYS_NO_PATHCONV=1.
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1
LABEL="$1"; KIND="$2"; shift 2
HERE="$(pwd)"
# Relative -f paths from the repo root (absolute /d/... paths break under MSYS_NO_PATHCONV).
dc() { (cd ../../../.. && docker compose -f deploy/seaweedfs-docker/docker-compose.yml           -f spike/seaweedfs/lab-topology/failover/failover.override.yml "$@"); }
P=rescuemesh-seaweed
mkdir -p results
if [ "$KIND" = run ]; then
  MODE="$1"; TARGET="$2"; N="$3"; shift 3
  TAG="$LABEL-$MODE-$TARGET-$N"; ARGS=(run --mode "$MODE" --target "$TARGET")
else
  TAG="$LABEL-soak-$1"; shift; ARGS=(soak)
fi
LOG="results/$TAG.log"
{
echo "== $(date +%T) $TAG  MASTER_EXTRA='${MASTER_EXTRA:-}'"
dc down -v --remove-orphans >/dev/null 2>&1 || true
MASTER_EXTRA="${MASTER_EXTRA:-}" dc up -d 2>&1 | grep -v "^ *Container\|Network\|Volume" || true
for i in $(seq 1 60); do
  ok=0
  for p in pc1 pc2 pc3; do
    docker exec "$P-$p-1" sh -c 'wget -qO- http://127.0.0.1:8333/ >/dev/null 2>&1' && ok=$((ok+1)) || true
  done
  [ "$ok" = 3 ] && break; sleep 2
done
sleep 10   # filers find each other, lock ring settles
docker exec "$P-pc1-1" sh -c 'ps -o args | grep "^/usr/bin/weed master" | head -1'
# NETEM="delay 20ms 20ms loss 1%": degrade every PC's link (tc netem on eth0) for a soak.
if [ -n "${NETEM:-}" ]; then
  for p in pc1 pc2 pc3; do
    docker run --rm --net "container:$P-$p-1" --cap-add NET_ADMIN nicolaka/netshoot       tc qdisc add dev eth0 root netem $NETEM
  done
  echo "netem on all PCs: $NETEM"
fi
dc run --rm -T tools python failover.py "${ARGS[@]}" --flags "-electionTimeout=3s ${MASTER_EXTRA:-}" \
  --out "results/$TAG.json" "$@"
for p in pc1 pc2 pc3; do
  echo "-- $p master.log election lines"
  docker exec "$P-$p-1" sh -c 'grep -hiE "leader|elect|term" /data/logs/master.log | grep -viE "lookup|assign" | tail -n 12' 2>/dev/null || echo "(not running)"
done
dc down -v --remove-orphans >/dev/null 2>&1 || true
echo "== $(date +%T) done $TAG"
} 2>&1 | tee "$LOG"
