#!/usr/bin/env bash
# Step B batch 2: the candidate master settings (leader-PC kills), then false-failover soaks for all.
cd "$(dirname "$0")"
declare -A FLAGS=([et1500]="-electionTimeout=1500ms" [et1000]="-electionTimeout=1s -heartbeatInterval=200ms")
for L in et1500 et1000; do
  for n in 1 2 3; do
    MASTER_EXTRA="${FLAGS[$L]}" ./run_failover.sh $L run pc-kill leader $n --pre 12 --post 45 >/dev/null 2>&1 || echo "FAILED $L kill $n"
    echo "$(date +%T) $L pc-kill leader $n"
  done
  MASTER_EXTRA="${FLAGS[$L]}" ./run_failover.sh $L run pc-cut leader 1 --pre 12 --post 45 >/dev/null 2>&1 || echo "FAILED $L cut"
  echo "$(date +%T) $L pc-cut leader 1"
done
FLAGS[base]=""
LADDER=0.5,1,1.5,2,3,4
for L in base et1500 et1000; do
  X="${FLAGS[$L]}"
  MASTER_EXTRA="$X" ./run_failover.sh $L soak freeze-leader   --pause-ladder $LADDER --pause-target leader   --duration 0 >/dev/null 2>&1 || echo "FAILED $L freeze-leader"
  MASTER_EXTRA="$X" ./run_failover.sh $L soak freeze-follower --pause-ladder $LADDER --pause-target follower --duration 0 >/dev/null 2>&1 || echo "FAILED $L freeze-follower"
  MASTER_EXTRA="$X" ./run_failover.sh $L soak quiet --duration 240 >/dev/null 2>&1 || echo "FAILED $L quiet"
  MASTER_EXTRA="$X" NETEM="delay 20ms 20ms loss 1%" ./run_failover.sh $L soak netem-mild --duration 180 >/dev/null 2>&1 || echo "FAILED $L netem-mild"
  MASTER_EXTRA="$X" NETEM="delay 150ms 100ms loss 5%" ./run_failover.sh $L soak netem-harsh --duration 180 >/dev/null 2>&1 || echo "FAILED $L netem-harsh"
  echo "$(date +%T) $L soaks done"
done
