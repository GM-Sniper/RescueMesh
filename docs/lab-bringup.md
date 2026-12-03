# Lab bring-up: 3 PCs from zero to a working cluster

Follow this top to bottom on the lab PCs. Every command is copy and paste.
Background and reasons for each step: [`lab-setup.md`](lab-setup.md) (P1's checklist).
Shared-state design: `DESIGN_LOG.md`, "P5: Shared-state backend".

**Words used here**
- **Each PC**: do it on all 3 node PCs.
- **One PC**: do it once, on any of them.
- **PC1, PC2, PC3**: the PCs that run node 1, node 2 and node 3.
- **Client machine**: where `loadgen` and `inject` run. A 4th lab PC if there is one,
  otherwise any of the 3.

Write each PC's IP on paper as you go. You need all three in Part 3.

**Time:** about 45 minutes the first time, with 2 to 3 people.

---

## Part 1: build the code (each PC, about 10 min)

**1. Install Rust** (skip if `cargo --version` already works):
```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
cc --version          # must print something; if not, ask lab staff for gcc
```

**2. Get the code and build:**
```bash
git clone https://github.com/GM-Sniper/RescueMesh && cd RescueMesh
git log -1 --oneline          # write this commit down for the run notes
cargo build --release
```
If home folders are shared between the PCs (the repo is already there when you log in on
another PC), build once. Still run each node on its own PC.

---

## Part 2: network basics (each PC, about 5 min)

**3. Find this PC's IP** and write it down as PC1, PC2 or PC3:
```bash
hostname -I           # first address; NOT 127.x or 172.17.x
```

**4. Open the firewall.** Only needed if the first command says `active`:
```bash
sudo ufw status
for p in 50051 9333 19333 8080 18080 8888 18888 8333 9327; do sudo ufw allow $p/tcp; done
```
Port 9327 is the S3 gateway's metrics (`/metrics`), read by `scripts/lab/max_clients.py`; the other
ports are the node (50051) and SeaweedFS (master 9333/19333, volume 8080/18080, filer 8888/18888,
gateway 8333). No `sudo`? Skip it; step 9 and step 16 show whether the ports are open. If they are blocked,
ask the lab staff to open those TCP ports between the 3 PCs.

**5. Check the clock.** You want `System clock synchronized: yes`. Write the offset down:
```bash
timedatectl
chronyc tracking 2>/dev/null | grep "System time"
```
Under 0.1 s on all 3 is fine. Resource claims expire after 10 s by the wall clock, and the
failover-time measurements compare clocks across PCs, so a large offset breaks both.

---

## Part 3: fill in the config (one PC, then copy to the others)

**6. Set the three IPs in this terminal** (replace the example addresses with the real ones):
```bash
IP1=10.0.0.11; IP2=10.0.0.12; IP3=10.0.0.13
```
Every later step that uses `$IP1`, `$IP2` or `$IP3` needs this line run first in that
terminal. Run it again on each PC and in each new terminal.

**7. Put the IPs into the node config:**
```bash
awk -v a="$IP1" -v b="$IP2" -v c="$IP3" '/^addr = .*REPLACE-ME/{n++; sub(/REPLACE-ME/, n==1?a:n==2?b:c)} 1' \
  config/nodes.lab.toml > /tmp/lab.toml && mv /tmp/lab.toml config/nodes.lab.toml
grep -n -B1 "addr" config/nodes.lab.toml
```
Check the output: `id = 1` must have PC1's IP, `id = 2` PC2's, `id = 3` PC3's, each with
`:50051`.

**8. Put the same IPs into the SeaweedFS check config:**
```bash
sed -i "s/IP1/$IP1/g; s/IP2/$IP2/g; s/IP3/$IP3/g" spike/seaweedfs/cluster.real.toml
grep -n "http" spike/seaweedfs/cluster.real.toml
```

**9. Get the same two files onto the other 2 PCs.** If home folders are shared, there is
nothing to do. Otherwise, from this PC:
```bash
for ip in $IP2 $IP3; do
  scp config/nodes.lab.toml <user>@$ip:RescueMesh/config/
  scp spike/seaweedfs/cluster.real.toml <user>@$ip:RescueMesh/spike/seaweedfs/
done
```
Replace `<user>` with the lab login. A USB stick works too. All 3 PCs (and the client
machine) must have **the same** `config/nodes.lab.toml`.

---

## Part 4: check the PCs can reach each other (one PC)

**10. Ping the other two PCs** (from PC1):
```bash
for ip in $IP2 $IP3; do ping -c 3 $ip | tail -1; done
```
No reply means the PCs cannot see each other. Stop and ask the lab staff.

---

## Part 5: SeaweedFS, the shared state (each PC, then one check)

> **SeaweedFS 4.56 is required. The upgrade from 4.48 is NECESSARY, not optional.**
> 4.48 lets two writers both win a conditional write during a lock-ring change, i.e. when a PC
> dies or rejoins (bug #12857, fixed in 4.55). Our commit path, D-13 decision records and
> directory all rely on these writes.
>
> `scripts/lab-seaweedfs.sh` pins 4.56 (commit `604d39101`) and refuses to start any other
> version. Evidence: [`p4-storage-investigation.md`](p4-storage-investigation.md). A PC that
> still has 4.48: follow **Upgrading from 4.48** below first.

**11. Download the pinned SeaweedFS** (each PC, inside the `RescueMesh` folder). The script
downloads 4.56, checks the archive's SHA-256 and MD5 against the values pinned in the script,
and refuses a mismatch:
```bash
chmod +x scripts/lab-seaweedfs.sh
./scripts/lab-seaweedfs.sh download       # ends with: weed 4.56 (604d39101): OK, pinned version
env | grep AWS_                           # must print NOTHING
```
If `env | grep AWS_` prints anything, run `unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN`.
With those set, SeaweedFS turns on S3 auth and every node call gets HTTP 403.

**12. Start SeaweedFS on all 3 PCs within about 8 seconds of each other.** One person says
"go" and all three press Enter. Replace `<THIS-PC-IP>` with this PC's own IP; the list after
it is the same on every PC:
```bash
chmod +x scripts/lab-seaweedfs.sh
WEED_BIN=./weed ./scripts/lab-seaweedfs.sh start <THIS-PC-IP> $IP1,$IP2,$IP3
```
The script starts 4 parts on this PC: a master, a volume server, a filer and the S3 gateway.
Every file is kept on 2 PCs. Data and logs go to `~/rescuemesh-seaweed`.

**13. Check it on each PC.** You want the pinned version, all 4 parts `running`, then `200`:
```bash
./scripts/lab-seaweedfs.sh version        # weed 4.56 (604d39101): OK, pinned version
./scripts/lab-seaweedfs.sh status
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8333/
```
**Check the version that is actually running**, not only the binary on disk. A process started
before an upgrade keeps running the old code. From any PC, for all 3 PCs:
```bash
for ip in $IP1 $IP2 $IP3; do echo "$ip: $(curl -s http://$ip:9333/dir/status | grep -o '"Version":"[^"]*"')"; done
# every line must say:  "Version":"30GB 4.56 604d39101"
```
That is each PC's master. Its volume servers report the same in
`curl -s http://127.0.0.1:9333/vol/status | grep -o '"Version":"[^"]*"'`. A PC that shows any
other version is not upgraded: follow **Upgrading from 4.48** on that PC.

| You see | Fix |
|---|---|
| `403` | AWS variables were set. `./scripts/lab-seaweedfs.sh stop`, `unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY`, start again |
| A part `NOT running` | Read its log: `tail -20 ~/rescuemesh-seaweed/logs/master.log` (or `volume`, `filer`, `s3`) |
| The master log keeps saying it has no leader | The PCs were not started close enough together. `stop` on all 3, then start them together again |
| `000` or connection refused | The S3 gateway is not up yet; wait 10 s and retry, then read `logs/s3.log` |

**14. Check SeaweedFS across the network** (one PC):
```bash
python3 spike/seaweedfs/run_checks.py spike/seaweedfs/cluster.real.toml --json results-lab.json
```
Only **check 5 (S3 gateway)** matters: it must show exactly one winner in every round. The
checks on the plain filer API are *expected* to show more than one winner (P4's spike
finding, and the reason the nodes use the S3 gateway). Keep `results-lab.json` for the report.

Then the shared-state tests against a real gateway:
```bash
RESCUEMESH_S3=http://$IP1:8333 cargo test --release -p node s3_store -- --ignored --test-threads=1
```
**Expected: 12 tests, 11 passed, 1 failed** (checked against 4.56 in Docker on Nov 30). The known
failure is `commit_race_exactly_one_committed_100_times` (`round 0: [Pending, Pending, Pending]`).
That test commits an empty plan, which since the pending-queue change (`7fdb9b1`, Nov 20) is
queued (`Pending`) instead of committed, on any SeaweedFS version. The test is stale, not the
store; fixed in the D-13 PR (once that is merged, expect 12 passed). Any *other* failure is real:
stop and tell P4.

---

## Part 6: start the nodes (each PC)

**15. Check the nodes use SeaweedFS** (each PC's copy of the config, and the client's). The
file already says `s3`; this only confirms nobody's copy was changed:
```bash
grep -n '^backend' config/nodes.lab.toml          # must show: backend = "s3"
```
If it shows `memory` (an old copy, or a leftover fallback), set it back before starting the node:
```bash
sed -i 's/^backend = "memory"/backend = "s3"/' config/nodes.lab.toml
```

**16. Start the node.** `--id 1` on PC1, `--id 2` on PC2, `--id 3` on PC3. Use the **same
run ID** on every PC (pick one name per run, for example `lab-nov1-smoke`):
```bash
./target/release/node --id 1 --config config/nodes.lab.toml --run-id lab-nov1-smoke
```
Within a few seconds the log should show `shared state backend=S3`, then `node listening`,
then `rejoin: ready`.

| You see | Fix |
|---|---|
| `addr ... is not ip:port` | A `REPLACE-ME` is still in the config: redo step 7 |
| `cannot reach the shared state` | SeaweedFS on this PC is not up: step 13 |
| No `rejoin: ready` | The node cannot hear its peers: firewall on port 50051 (step 4) |

---

## Part 7: smoke test (client machine)

The client machine needs the same `config/nodes.lab.toml`, and `IP1`, `IP2`, `IP3` set (step 6).

**17. All 3 nodes reachable:**
```bash
for ip in $IP1 $IP2 $IP3; do timeout 2 bash -c "</dev/tcp/$ip/50051" && echo "$ip open" || echo "$ip BLOCKED"; done
```
`BLOCKED`: firewall on that PC (step 4), or the wrong IP in the config.

**18. Mute test.** Nodes 1 and 3 should log `peer suspected down` within about 1.6 s; after
the 5 s, node 2 should log `rejoin: ready`:
```bash
./target/release/inject --node 2 --duration 5s --config config/nodes.lab.toml
```
Repeat with `--node 1` and `--node 3`: this is the only check that heartbeats flow both
ways between every pair of PCs.

**19. 30 requests end to end.** All 30 should come back `ok`:
```bash
./target/release/loadgen --config config/nodes.lab.toml --requests 30 --clients 3 --rate 10 --run-id lab-nov1-smoke
```

**If steps 17 to 19 pass, the cluster is up.** Post in the group chat so the Step C runs can start.

---

## Upgrading from 4.48 (all 3 PCs, about 10 min)

**Necessary, not optional.** 4.48 lets two writers both win a conditional write during a
lock-ring change, i.e. when a PC dies or rejoins (bug #12857, fixed in 4.55). Our commit path,
D-13 decision records and directory all rely on these writes.

**Wipe the old data directories: yes, on all 3 PCs.**
- **Old data is not worth keeping.** Everything in `~/rescuemesh-seaweed` is test data.
- **The in-place upgrade is untested.** We did not test 4.56 starting on 4.48's data directories, and 4.56 changes how the filer stores its metadata log (#13102).
- **Mixed versions are untested too.** So all 3 PCs go down and come back together.
- **Never wipe only one PC while the others run.** Its empty filer would re-import the others' copy and bring deleted claims back (see `scripts/lab-seaweedfs.sh`).

Do every step on **each** PC before moving to the next step:

- [ ] **1. Stop the node** on this PC (Ctrl+C in its terminal).
- [ ] **2. Stop the SeaweedFS stack and wipe it:** `./scripts/lab-seaweedfs.sh wipe`. This stops master, volume, filer and gateway, then deletes `~/rescuemesh-seaweed`. Check that `./scripts/lab-seaweedfs.sh status` shows 4 × `NOT running`.
- [ ] **3. Get the script that pins the version:** `git pull`. Then `grep '^SEAWEEDFS_VERSION' scripts/lab-seaweedfs.sh` must show `SEAWEEDFS_VERSION=4.56`.
- [ ] **4. Download the pinned binary and verify the checksum:** `./scripts/lab-seaweedfs.sh download`. It prints `OK` twice (SHA-256, then MD5) and ends with `weed 4.56 (604d39101): OK, pinned version`. A `MISMATCH` means the download is not used: retry, and if it repeats, stop and tell P4.
- [ ] **5. Restart with the same flags**, on all 3 PCs within about 8 s of each other (as in step 12): `./scripts/lab-seaweedfs.sh start <THIS-PC-IP> $IP1,$IP2,$IP3`. The flags are in the script, so they are the same as before. The script refuses to start if the binary is not 4.56.
- [ ] **6. Check the version that is running:** `./scripts/lab-seaweedfs.sh version`, then the loop in step 13. All 3 PCs must show `"Version":"30GB 4.56 604d39101"`.
- [ ] **7. Start the node again** (step 16). The first node to connect creates the `rescuemesh` bucket and writes the starting resources again.

## Between runs

**Reset the shared state**, from any one PC (in the repo folder, where `./weed` is), then restart
the 3 nodes with the new run ID:
```bash
echo "s3.bucket.delete -name rescuemesh" | ./weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888
```
This deletes the bucket with everything in it; the first node to connect creates it again.
Do not use `curl -X DELETE http://127.0.0.1:8333/rescuemesh`: SeaweedFS 4.56 refuses to delete
a bucket that is not empty (HTTP 409), so nothing is reset.
Never use a new bucket name per run instead: SeaweedFS gives every bucket its own storage
volumes and runs out after a handful (HTTP 500, "No writable volumes").

**Collect the logs after each run** into one folder named after the run ID:
- from each node PC: `logs/faults-nodeN.csv`, `logs/elections-nodeN.csv`,
  `logs/requests-nodeN.csv`, `logs/node_metrics-nodeN.csv`
- from the client machine: `results/<run-id>.csv` and `results/<run-id>.meta.txt`

## Fallback: SeaweedFS will not work

Skip Part 5. The file says `s3`, so switch **every** machine's copy (the 3 PCs and the client)
to memory instead of step 15, then continue from step 16:
```bash
sed -i 's/^backend = "s3"/backend = "memory"/' config/nodes.lab.toml
grep -n '^backend' config/nodes.lab.toml          # must show: backend = "memory"
```
Switch back to `s3` (step 15) once SeaweedFS works. On `memory` everything runs, but each node keeps
its own private copy of the state: a client retry on another node does not see the first plan. Tell
the team, so the report says which runs used `memory`.

## Do not demo: a PC switched fully off

While one PC's SeaweedFS is stopped, about 30% of saved objects cannot be read from the
other two PCs until it returns (P5's test, Nov 1; nothing is lost). Our injected faults
(the mute) stop only the node program and leave SeaweedFS running, so they are not
affected. A real power-off is: run it for the report (lab-setup.md, 6C), not in the demo.

## End of the day (each PC)

Stop the node with Ctrl+C, then:
```bash
./scripts/lab-seaweedfs.sh stop
```
To delete all SeaweedFS data on that PC as well: `./scripts/lab-seaweedfs.sh wipe`.
Never stop programs on a lab PC that are not ours.
