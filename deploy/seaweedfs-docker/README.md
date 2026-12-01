# SeaweedFS in Docker: the lab layout on one machine

Three containers, `pc1`, `pc2` and `pc3`, each act as one lab PC. Each runs the same four SeaweedFS processes with the same flags as [`scripts/lab-seaweedfs.sh`](../../scripts/lab-seaweedfs.sh):
- a master on 9333 (3 masters in Raft; they need 2 of 3 up);
- a volume server on 8080 (`-defaultReplication=001` puts every file on 2 PCs);
- a filer on 8888 (filer group `rescuemesh`, each with its own local store);
- an S3 gateway on 8333.

Use it for development, for a demo without the lab, and for the storage tests in [`spike/seaweedfs/lab-topology/`](../../spike/seaweedfs/lab-topology/). The results are in [`docs/p4-storage-investigation.md`](../../docs/p4-storage-investigation.md).

## SeaweedFS version: 4.56, pinned

The image is `chrislusf/seaweedfs:4.56` (commit `604d39101`), the same version `scripts/lab-seaweedfs.sh` pins. **Do not run 4.48 for anything that matters.** 4.48 lets two writers both win a conditional write during a lock-ring change, that is, when a PC dies or rejoins (SeaweedFS bug #12857, fixed in 4.55). Our commit path, the D-13 decision records and the directory all rely on these writes.

`SEAWEEDFS_VERSION=4.48 docker compose … up -d` brings up the old version, but only to reproduce the bug.

## Start, check, stop

From the repo root (Windows Git Bash: put `MSYS_NO_PATHCONV=1` in front of the commands):

```bash
docker compose -f deploy/seaweedfs-docker/docker-compose.yml up -d
sleep 30                                        # masters elect a leader, filers find each other
for p in 1 2 3; do docker exec rescuemesh-seaweed-pc$p-1 /usr/bin/weed version | grep -o 'version .*'; done
#   version 30GB 4.56 604d39101 linux amd64     (three times)
curl -s http://127.0.0.1:9331/cluster/status    # one Leader, two Peers
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8331/   # 200 (also 8332, 8333)
docker compose -f deploy/seaweedfs-docker/docker-compose.yml down -v   # stop AND wipe all data
```

Ports on the host:

| PC | S3 gateway | Filer | Master |
|---|---|---|---|
| pc1 | 8331 | 8881 | 9331 |
| pc2 | 8332 | 8882 | 9332 |
| pc3 | **8333** | 8883 | 9333 |

pc3's gateway is on 8333, the default `[shared_state] endpoint` in `config/nodes.toml`. So local nodes started with `backend = "s3"` work without changing the config; all three then use pc3's gateway. Inside the Docker network the PCs are `pc1:8333`, `pc2:8333` and `pc3:8333`.

The processes' logs are in each container under `/data/logs/` (`master.log`, `volume.log`, `filer.log`, `s3.log`):
```bash
docker exec rescuemesh-seaweed-pc1-1 tail -n 20 /data/logs/s3.log
```

## Simulating failures

| What | Command | Why this one |
|---|---|---|
| Power cut of one PC | `docker kill --signal KILL rescuemesh-seaweed-pc1-1` | SIGKILL hits master, volume, filer and gateway at the same instant; nothing shuts down cleanly |
| Power back on | `docker start rescuemesh-seaweed-pc1-1` | Same data directory, like a PC that boots again |
| Network cut | `docker network disconnect -f rescuemesh-seaweed_lab rescuemesh-seaweed-pc1-1` | The PC keeps running but cannot reach the others |
| Network back | `docker network connect rescuemesh-seaweed_lab rescuemesh-seaweed-pc1-1` | |

Never use `docker stop` for a failure test: it sends SIGTERM first, so the processes shut down cleanly.

## Differences from the lab

- One machine and one Docker bridge network, not a LAN, so the latencies are lower.
- No real disks and no power supplies.
- The lab script supervises each process with bash and `nohup`. `pc.sh` uses a small restart loop that does the same job.
