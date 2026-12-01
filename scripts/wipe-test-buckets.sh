#!/bin/sh
# Deletes the buckets that live storage tests leave on the Docker SeaweedFS cluster
# (deploy/seaweedfs-docker), with their objects and volumes.
#
# Why: SeaweedFS gives every bucket its own volumes. The cluster has 150 volume slots (3 PCs x
# -max=50), and about 12 buckets fill them, after which every PUT answers HTTP 500
# ("No free volumes left"). The live tests delete their own buckets at the end, but a test that
# panics midway leaves its bucket behind.
#
# Only test buckets are touched: names starting with t- (s3_store), rm-dir-test- (directory)
# or d13-live- (D-13). Never run this against the lab cluster's real bucket.
#
#   sh scripts/wipe-test-buckets.sh            # Git Bash on Windows works too
set -eu
export MSYS_NO_PATHCONV=1
PC=${SEAWEED_CONTAINER:-rescuemesh-seaweed-pc1-1}

docker exec "$PC" sh -c '
  shell() { weed shell -master=pc1:9333 -filer=pc1:8888 2>/dev/null; }
  buckets=$(echo s3.bucket.list | shell | awk "/^ *(t-|rm-dir-test-|d13-live-)/{print \$1}")
  for b in $buckets; do echo "s3.bucket.delete -name $b"; done | shell >/dev/null
  echo "deleted test buckets: $(echo "$buckets" | grep -c . || true)"
  echo "buckets left: $(echo s3.bucket.list | shell | grep -c size: || true)"
  echo volume.list | weed shell -master=pc1:9333 2>/dev/null | grep -o "DataNode [^ ]* hdd(volume:[0-9]*/[0-9]*" || true
'
