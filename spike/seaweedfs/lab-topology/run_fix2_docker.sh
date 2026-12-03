#!/usr/bin/env bash
# Fix 2 repro on the docker copy of the lab: fresh cluster, write, take one PC down, read, diagnose.
#
#   ./run_fix2_docker.sh kill pc1     # power cut: SIGKILL master+volume+filer+gateway of pc1 at once
#   ./run_fix2_docker.sh cut  pc1     # network cut: pc1 keeps running but is unplugged from the network
#   DURING_WRITE_S=5 RATE=200 SETTLE=0 ./run_fix2_docker.sh kill pc1
#                                     # power cut IN THE MIDDLE of the writes (2000 at 200/s = 10 s; kill at 5 s)
#
# One container = one PC, so `docker kill` (SIGKILL to every process in it, same instant) is the
# plug being pulled; nothing shuts down cleanly. Never `docker stop` (that sends SIGTERM first).
# Results: results/fix2-<pass>-<pc>-{manifest,read,diagnosis}.json and results/fix2-<pass>-<pc>.log
# On Windows Git Bash run with MSYS_NO_PATHCONV=1.
set -euo pipefail
cd "$(dirname "$0")"
PASS="${1:?kill or cut}"; PC="${2:?pc1, pc2 or pc3}"
COUNT="${COUNT:-2000}"; ROUNDS="${ROUNDS:-4}"; INTERVAL="${INTERVAL:-20}"
SETTLE="${SETTLE:-10}"; RATE="${RATE:-0}"; DURING_WRITE_S="${DURING_WRITE_S:-}"
P=rescuemesh-p4
NET="${P}_lab"
TAG="fix2-$PASS-$PC${DURING_WRITE_S:+-during-write}${SEAWEEDFS_VERSION:+-$SEAWEEDFS_VERSION}"
LOG="results/$TAG.log"
mkdir -p results
exec > >(tee "$LOG") 2>&1

ALL="pc1 pc2 pc3"; LIVE=""; for p in $ALL; do [ "$p" = "$PC" ] || LIVE="$LIVE $p"; done
csv() { local proto="$1" port="$2"; shift 2; local out=""; for h in "$@"; do out="${out:+$out,}$proto$h:$port"; done; echo "$out"; }
tools() { docker compose run --rm -T tools python fix2_repro.py "$@"; }

echo "== $(date +%T) fresh cluster"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d
for i in $(seq 1 60); do
  ok=0
  for p in $ALL; do
    docker exec "$P-$p-1" sh -c 'wget -qO- http://127.0.0.1:8333/ >/dev/null 2>&1' && ok=$((ok+1)) || true
  done
  [ "$ok" = 3 ] && break; sleep 2
done
sleep 10   # filers find each other, lock ring settles
echo "masters: $(curl -s http://127.0.0.1:19331/cluster/status)"

# Clock of the probe container (the same clock its read timestamps use), or empty without a probe.
pnow() { docker exec fix2-probe python -c 'import time; print("%.3f" % time.time())' 2>/dev/null || true; }

down() {
  echo "== $(date +%T) take $PC down ($PASS)"
  date -u +"outage_start_utc=%Y-%m-%dT%H:%M:%S.%3NZ"
  local t0; t0=$(pnow)
  if [ "$PASS" = kill ]; then
    docker kill --signal KILL "$P-$PC-1"
  else
    docker network disconnect -f "$NET" "$P-$PC-1"
  fi
  if [ -n "$t0" ]; then
    echo "{\"pc\": \"$PC\", \"pass\": \"$PASS\", \"down\": [$t0, $(pnow)]}" > "results/$TAG-events.json"
  fi
  return 0
}

# Read-stall meter (mid-write passes): 50 probe objects read through every gateway every 0.25 s,
# from before the outage until well after it.
PROBE_S="${PROBE_S:-150}"
if [ -n "$DURING_WRITE_S" ]; then
  docker rm -f fix2-probe >/dev/null 2>&1 || true
  docker compose run -d --name fix2-probe tools python fix2_repro.py probe \
    --gateways "$(csv http:// 8333 $ALL)" --duration "$PROBE_S" --timeout 2 --workers 32 \
    --out "results/$TAG-probe.json" >/dev/null
  until docker logs fix2-probe 2>&1 | grep -q "^probe:"; do sleep 1; done
  docker logs fix2-probe 2>&1 | grep "^probe:"
fi

echo "== $(date +%T) write $COUNT objects (rate ${RATE}/s, 0 = max; settle ${SETTLE} s)"
if [ -n "$DURING_WRITE_S" ]; then ( sleep "$DURING_WRITE_S"; down ) & KILLER=$!; fi
# Metadata is recorded from the 2 live filers only once a PC is down (a dead filer costs a 5 s
# timeout per object), so pass only the live ones when the outage happens during the writes.
if [ -n "$DURING_WRITE_S" ]; then META_FILERS="$(csv http:// 8888 $LIVE)"; else META_FILERS="$(csv http:// 8888 $ALL)"; fi
tools write --gateways "$(csv http:// 8333 $ALL)" --filers "$META_FILERS" \
  --masters "$(csv http:// 9333 $ALL)" --count "$COUNT" --rate "$RATE" --settle "$SETTLE" \
  ${DURING_WRITE_S:+--skip-dead} --out "results/$TAG-manifest.json"
# `wait $KILLER`, not a bare `wait`: that would also wait for the tee above, which never ends.
if [ -n "$DURING_WRITE_S" ]; then wait "$KILLER"; else down; fi
docker ps -a --filter "name=$P-$PC-1" --format '{{.Names}} {{.Status}}'

echo "== $(date +%T) read through the live gateways ($ROUNDS rounds, $INTERVAL s apart)"
tools read --gateways "$(csv http:// 8333 $LIVE)" --manifest "results/$TAG-manifest.json" \
  --rounds "$ROUNDS" --interval "$INTERVAL" --out "results/$TAG-read.json"

echo "== $(date +%T) diagnose the objects the last round could not read"
tools diagnose --filers "$(csv http:// 8888 $LIVE)" --masters "$(csv http:// 9333 $LIVE)" \
  --live-hosts "$(echo $LIVE | tr ' ' ',')" --manifest "results/$TAG-manifest.json" \
  --read "results/$TAG-read.json" --out "results/$TAG-diagnosis.json"

if [ -n "$DURING_WRITE_S" ]; then
  echo "== $(date +%T) read stall (probe)"
  docker wait fix2-probe >/dev/null; docker rm fix2-probe >/dev/null
  tools stall --probe "results/$TAG-probe.json" --events "results/$TAG-events.json" \
    --live "$(csv http:// 8333 $LIVE)" --out "results/$TAG-stall.json"
fi

echo "== $(date +%T) survivors' state"
for p in $LIVE; do
  echo "-- $p"; docker exec "$P-$p-1" sh -c 'grep -c "^\[supervisor\]" /data/logs/*.log; grep -hE "^[EF][0-9]{4}" /data/logs/filer.log /data/logs/s3.log | tail -n 8' || true
done
echo "done: $LOG"
