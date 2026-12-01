#!/usr/bin/env bash
# Race test ACROSS failures: the 3-way create-if-absent and If-Match races run without pause while
# one PC at a time is SIGKILLed (power cut), left down for OUTAGE_S, and started again. CYCLES times,
# rotating pc1, pc2, pc3, pc1, ... Every kill and every restart changes the filers' lock ring, which
# is the window of SeaweedFS bug #12857 (two writers can both win before 4.55).
#
#   SEAWEEDFS_VERSION=4.48 ./run_race_failures.sh
#   SEAWEEDFS_VERSION=4.56 ./run_race_failures.sh
#
# Then: python3 analyze_failure_race.py results/race-fail-<version>   (run automatically at the end)
# On Windows Git Bash run with MSYS_NO_PATHCONV=1.
set -euo pipefail
cd "$(dirname "$0")"
V="${SEAWEEDFS_VERSION:?set SEAWEEDFS_VERSION, e.g. 4.48}"; export SEAWEEDFS_VERSION
CYCLES="${CYCLES:-5}"; OUTAGE_S="${OUTAGE_S:-20}"; AFTER_S="${AFTER_S:-40}"; WARMUP_S="${WARMUP_S:-20}"
PARALLEL="${PARALLEL:-5}"
P=rescuemesh-p4
OUT="results/race-fail-$V${RUN_TAG:+-$RUN_TAG}"
mkdir -p results
LOG="$OUT.log"
exec > >(tee "$LOG") 2>&1
DURATION=$(( WARMUP_S + CYCLES * (OUTAGE_S + AFTER_S) + 10 ))
GW=http://pc1:8333,http://pc2:8333,http://pc3:8333

echo "== $(date +%T) fresh cluster, SeaweedFS $V"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker rm -f race-create race-cas >/dev/null 2>&1 || true
docker compose up -d
for i in $(seq 1 60); do
  ok=0
  for p in pc1 pc2 pc3; do
    docker exec "$P-$p-1" sh -c 'wget -qO- http://127.0.0.1:8333/ >/dev/null 2>&1' && ok=$((ok+1)) || true
  done
  [ "$ok" = 3 ] && break; sleep 2
done
sleep 15
docker exec "$P-pc1-1" /usr/bin/weed version 2>/dev/null | grep -o "version .*" || true
echo "masters: $(curl -s http://127.0.0.1:19331/cluster/status)"

echo "== $(date +%T) start the races for $DURATION s ($PARALLEL groups per mode)"
for mode in create cas; do
  docker compose run -d --name "race-$mode" tools python race_test.py --gateways "$GW" \
    --bucket "p4fail$mode" --mode "$mode" --duration "$DURATION" --parallel "$PARALLEL" \
    --progress 0 --sample 0 --timeout 10 --out "$OUT-$mode.json" >/dev/null
done
# Event times on the SAME clock as the trials: read inside the race container.
now() { docker exec race-create python -c 'import time; print("%.3f" % time.time())'; }
EVENTS="$OUT-events.json"
echo '[' > "$EVENTS"
sleep "$WARMUP_S"
for c in $(seq 1 "$CYCLES"); do
  PC="pc$(( (c - 1) % 3 + 1 ))"
  t0=$(now); docker kill --signal KILL "$P-$PC-1" >/dev/null; t1=$(now)
  echo "cycle $c: $PC killed (SIGKILL) at $t0..$t1"
  sleep "$OUTAGE_S"
  t2=$(now); docker start "$P-$PC-1" >/dev/null; t3=$(now)
  echo "cycle $c: $PC started at $t2..$t3"
  sep=","; [ "$c" = "$CYCLES" ] && sep=""
  echo "{\"cycle\": $c, \"pc\": \"$PC\", \"kill\": [$t0, $t1], \"start\": [$t2, $t3]}$sep" >> "$EVENTS"
  sleep "$AFTER_S"
done
echo ']' >> "$EVENTS"

echo "== $(date +%T) waiting for the races to finish"
docker wait race-create race-cas
for mode in create cas; do docker logs "race-$mode" > "$OUT-$mode.stdout" 2>&1; done
docker rm race-create race-cas >/dev/null
docker compose run --rm -T tools python analyze_failure_race.py "$OUT"
echo "done: $LOG"
