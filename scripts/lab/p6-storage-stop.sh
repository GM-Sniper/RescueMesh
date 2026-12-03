#!/usr/bin/env bash
# P6, issue #104, test 9: stop SeaweedFS on THIS PC in the middle of a run, then start it again.
# Run it on ALL 3 node PCs at the same moment ("go", the same moment the clients start), in the
# RescueMesh folder, so the storage is down everywhere at once and comes back together:
#
#   ./scripts/lab/p6-storage-stop.sh <run-id> <this-pc-ip> <ip1,ip2,ip3> [after_s] [down_s]
#   ./scripts/lab/p6-storage-stop.sh lab-storage-r1 $MYIP $IP1,$IP2,$IP3 60 60
#
# The nodes keep running: registrations and queries must go on from each node's own copy (P4's
# memory-first directory), and the storage copy catches up after the start. The 3 PCs start their
# SeaweedFS within a second or two of each other, well inside the 8 s that lab-bringup.md asks for.
# Times go to results/<run-id>/storage-stop-<host>.csv (this PC's clock).
set -euo pipefail

RUN=${1:?usage: $0 <run-id> <this-pc-ip> <ip1,ip2,ip3> [after_s] [down_s]}
ME=${2:?the IP of this PC}
ALL=${3:?the IPs of the 3 node PCs, comma-separated}
AFTER=${4:-60}
DOWN=${5:-60}
SW=./scripts/lab-seaweedfs.sh
[ -x "$SW" ] || { echo "run this from the RescueMesh folder ($SW not found)" >&2; exit 1; }
curl -s -o /dev/null -m 3 "http://127.0.0.1:8333/" || { echo "SeaweedFS is not answering on this PC before the test" >&2; exit 1; }

OUT=results/$RUN
mkdir -p "$OUT"
LOG=$OUT/storage-stop-$(hostname -s).csv
[ -f "$LOG" ] || echo "run_id,event,wall_ts_us" > "$LOG"
stamp() { echo "$RUN,$1,$(( $(date +%s%N) / 1000 ))" >> "$LOG"; echo "$(date +%T) $1"; }

echo "stopping SeaweedFS on this PC in $AFTER s, starting it again $DOWN s later"
sleep "$AFTER"
"$SW" stop
stamp storage_stopped

sleep "$DOWN"
stamp storage_starting
"$SW" start "$ME" "$ALL"
for _ in $(seq 60); do
  [ "$(curl -s -o /dev/null -m 2 -w '%{http_code}' http://127.0.0.1:8333/)" = 200 ] && break
  sleep 1
done
stamp storage_answering
"$SW" status
