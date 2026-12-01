#!/bin/sh
# STEP B TEST COPY of deploy/seaweedfs-docker/pc.sh. Two additions, nothing else changed:
#   MASTER_EXTRA  extra master flags, appended last (Go's flag package: the last value wins), so
#                 MASTER_EXTRA="-electionTimeout=1s" overrides the pinned -electionTimeout=3s
#   /data/hold-<name>  while this file exists the supervisor does not restart <name>, so one
#                 process can be killed on its own (failover.py --mode master-kill / data-kill)
# One "lab PC" in a container: master, volume server, filer and S3 gateway, with the SAME flags
# as scripts/lab-seaweedfs.sh (only the IPs become container names). Used by docker-compose.yml.
#   ME  = this PC's host name (pc1, pc2 or pc3)
#   ALL = all three, comma separated
# Each process gets a tiny restart loop, like the lab script's supervisor.
set -eu
ME="$1"; ALL="$2"
DIR=/data
mkdir -p "$DIR/master" "$DIR/volume" "$DIR/filer" "$DIR/logs"

MASTERS=""; FILERS="$ME:8888"
for ip in $(echo "$ALL" | tr ',' ' '); do
  MASTERS="${MASTERS:+$MASTERS,}$ip:9333"
  [ "$ip" = "$ME" ] || FILERS="$FILERS,$ip:8888"
done

run() {  # run <name> <weed args...>
  name="$1"; shift
  ( while :; do
      rm -f "$DIR/$name.sock"
      /usr/bin/weed "$@" >>"$DIR/logs/$name.log" 2>&1 || true
      echo "[supervisor] weed $name exited at $(date +%T); restart in 2 s" >>"$DIR/logs/$name.log"
      sleep 2
      while [ -e "$DIR/hold-$name" ]; do sleep 1; done
    done ) &
}

run master master -ip="$ME" -port=9333 -mdir="$DIR/master" -peers="$MASTERS" \
  -defaultReplication=001 -volumeSizeLimitMB=256 -electionTimeout=3s ${MASTER_EXTRA:-}
sleep 8
run volume volume -ip="$ME" -port=8080 -dir="$DIR/volume" -max=50 -master="$MASTERS"
sleep 3
run filer filer -ip="$ME" -port=8888 -master="$MASTERS" -filerGroup=rescuemesh \
  -defaultStoreDir="$DIR/filer" -localSocket="$DIR/filer.sock"
sleep 4
run s3 s3 -ip.bind=0.0.0.0 -ip="$ME" -port=8333 -filer="$FILERS" \
  -port.iceberg=0 -port.lance=0 -localSocket="$DIR/s3.sock"

echo "$ME up: masters=$MASTERS s3 filers=$FILERS"
tail -F "$DIR/logs/master.log" "$DIR/logs/volume.log" "$DIR/logs/filer.log" "$DIR/logs/s3.log" 2>/dev/null
