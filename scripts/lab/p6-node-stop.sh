#!/usr/bin/env bash
# P6, issue #104, test 8: stop THIS PC's node program in the middle of a run, then start it again
# with exactly the same command line (same --id, --config and --run-id). Run it on the node PC,
# in the RescueMesh folder, right when the clients start ("go"):
#
#   ./scripts/lab/p6-node-stop.sh <run-id> [after_s] [down_s]
#   ./scripts/lab/p6-node-stop.sh lab-nodestop-r1 70 30      # stop 70 s after go, back 30 s later
#
# Unlike a mute (P5's injector), the program really stops: its connections close, the clients see
# "connection refused", and the restarted node rebuilds its directory copy from the storage and a
# peer. The times go to results/<run-id>/node-stop-<host>.csv (this PC's clock), so the report can
# mark them on the figures. The restarted node's output goes to results/<run-id>/node-restart.log.
set -euo pipefail

RUN=${1:?usage: $0 <run-id> [after_s] [down_s]}
AFTER=${2:-70}
DOWN=${3:-30}

# The node of this PC: the newest process started as target/release/node.
PID=$(pgrep -n -f "target/release/node " || true)
[ -n "$PID" ] || { echo "no node is running on this PC (start it first, with --run-id $RUN)" >&2; exit 1; }
# Its exact command line, to start it again the same way.
mapfile -d '' CMD < "/proc/$PID/cmdline"
case " ${CMD[*]} " in
  *" --run-id $RUN "*) ;;
  *) echo "the node runs with another --run-id: ${CMD[*]}" >&2; echo "start it with --run-id $RUN first" >&2; exit 1 ;;
esac

OUT=results/$RUN
mkdir -p "$OUT"
LOG=$OUT/node-stop-$(hostname -s).csv
[ -f "$LOG" ] || echo "run_id,event,pid,wall_ts_us" > "$LOG"
stamp() { echo "$RUN,$1,$2,$(( $(date +%s%N) / 1000 ))" >> "$LOG"; echo "$(date +%T) $1 (pid $2)"; }

echo "node pid $PID: ${CMD[*]}"
echo "stopping it in $AFTER s, starting it again $DOWN s later"
sleep "$AFTER"

kill -TERM "$PID" 2>/dev/null || true         # a normal stop (a node started in the background ignores Ctrl+C)
for _ in $(seq 20); do kill -0 "$PID" 2>/dev/null || break; sleep 0.25; done
kill -0 "$PID" 2>/dev/null && { kill -9 "$PID"; echo "it did not stop in 5 s: killed (kill -9)"; }
stamp node_stopped "$PID"

sleep "$DOWN"

nohup "${CMD[@]}" </dev/null >>"$OUT/node-restart.log" 2>&1 &
NEW=$!
stamp node_started "$NEW"
sleep 2
kill -0 "$NEW" 2>/dev/null || { echo "ERROR: the restarted node stopped at once:" >&2; tail -n 20 "$OUT/node-restart.log" >&2; exit 1; }
echo "restarted (pid $NEW). Its output: $OUT/node-restart.log. Stop it with: kill $NEW"
