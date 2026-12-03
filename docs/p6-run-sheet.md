# P6 run sheet: every report test (issue #104)

Run after the code freeze (**Fri Dec 4, 8 PM**); submission **Sat Dec 5, 8 PM**. Every test below has
one command (or a demo panel preset), and each was tried once end to end on one laptop on Dec 3
(3 local nodes, memory backend; see "Tried on Dec 3" at the end). The lab is the real check.

The PCs: **PC1, PC2, PC3** run the nodes and SeaweedFS; **A, B, C** are the client PCs.
Set-up of the 6 PCs: [`lab-bringup.md`](lab-bringup.md), [`lab-clients.md`](lab-clients.md), and block 0 of [`p6-lab-tonight.md`](p6-lab-tonight.md)
(build everything on all 6, open ports 61000–61099 between the client PCs).

## Rules for every test

- [ ] **3 runs** of each test (`-r1`, `-r2`, `-r3`), same conditions; a run that goes wrong is redone as `-r4`, never reused.
- [ ] **Same commit on all 6 PCs**: `git log -1 --oneline` on each; write it in the notes.
- [ ] **Clock offsets before and after** the session: `chronyc tracking | grep "System time"` on each PC (`clockcheck` once #89 is merged).
- [ ] **Empty the storage between runs**, with a new run ID each time (below).
- [ ] **Enough operations**: after the first run of tests 1 and 5, check the counts (`requests` in the experiment summary; `n` of the discovery and peer latencies in `phase2`). Tens of thousands are needed; if short, lengthen the runs (`stage_secs`, `--secs`) for all 3 runs.
- [ ] **Keep the layout** `results/<run-id>/`: `phase1`, `phase2` and the panel's results tab read it.

### Between two runs (every test)

On the node PCs:
1. Stop the 3 nodes (Ctrl+C).
2. On one node PC: `echo "s3.bucket.delete -name rescuemesh" | ./weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888`
3. Wait 10 s, then start the 3 nodes with the new run ID: `./target/release/node --id N --config config/nodes.lab.toml --run-id <RUN-ID>`
4. Wait for `rejoin: ready` on all 3.

The Phase 1 experiments (tests 1–4) print their own run ID: start the experiment first, then reset with that ID, then press Enter.

### The Phase 2 simulator command

In every terminal on the client PCs, first:
```bash
MYIP=$(hostname -I | awk '{print $1}')
SIM="./target/release/simulator --config config/nodes.lab.toml --host $MYIP --base-port 61000 --secs 180"
```
Then, for a run (one person says "go", the three press Enter together):
```bash
$SIM --clients 100 --first-id 11000 --pc pc1 --seed <N> --run-id <RUN-ID> <EXTRA>   # client A
$SIM --clients 100 --first-id 12000 --pc pc2 --seed <N> --run-id <RUN-ID> <EXTRA>   # client B
$SIM --clients 100 --first-id 13000 --pc pc3 --seed <N> --run-id <RUN-ID> <EXTRA>   # client C
```
Each need goes through the client workflow (#102: Submit, the plan's recommended owner, fallback)
and is written to `logs/incidents-<pc>.csv`; `phase2` prints a "client workflow" block from it. For the
design B runs (plans over client offers), start the nodes with `--resource-count 0` so the cloud owns
nothing and every plan names a client owner; this needs #98, #99 and #100 merged (until then those
incidents only wait in the queue). `--flow direct` gives the old behaviour (no cloud plan).
The lab config now has `[planner] iterations = 3000` (about 2 ms a plan, DESIGN_LOG).
`<N>` is the run number (1, 2, 3). The first IDs and `pc1`–`pc3` are the same as the demo panel's, so
the panel and these commands give the same files. 180 s of load is about 40 seconds of registration and
exit on top, and gives tens of thousands of peer calls at 300 clients; check after the first run.

---

## Order and time

If time is short, the order is the issue's: **1, 5, 8** first, then **2, 3, 4, 6, 7**, then **9, 10, 11**.

| # | Test | How | One run | 3 runs + resets |
|---|---|---|---|---|
| 1 | Phase 1 normal operation (ramp) | `experiment experiments/ramp-lab.toml` | 2.5 min | ~15 min |
| 5 | Phase 2 baseline, 300 clients | simulator, no extra | ~4 min | ~20 min |
| 8 | Cloud node stopped and restarted | simulator + `p6-node-stop.sh` on PC2 | ~4 min | ~20 min |
| 2 | Phase 1 load imbalance | `experiment experiments/loaded-node-lab.toml` | 2 min | ~15 min |
| 3 | Phase 1 server failure and recovery | `experiment experiments/fail-recover-lab.toml` | 1 min | ~10 min |
| 4 | Phase 1 reliability (two mutes) | `experiment experiments/reliability-lab.toml` | 50 s | ~10 min |
| 6 | Scale 100 and 200 (300 = test 5) | simulator, fewer clients | ~4 min | ~40 min (both) |
| 7 | Client churn / offline peers | simulator, `--offline-every-ms 60000` | ~4 min | ~20 min |
| 9 | Storage stopped mid-run | simulator + `p6-storage-stop.sh` on PC1–3 | ~5 min | ~25 min |
| 10 | Hop limit 2 and 4 (3 = test 5) | simulator, `--hop-limit 2` / `4` | ~4 min | ~40 min (both) |
| 11 | Conflicting claim | simulator, contention + churn | ~4 min | ~20 min |
| | Copy everything off | `tar` on all 6 PCs | | ~15 min |
| | **Total** | | | **~4 h 10 min** (first group alone: ~55 min) |

---

## The tests

### 1. Phase 1 normal operation (ramp)
- **Run IDs:** printed by the runner (`ramp-lab-<n>`); write them down as std-r1..r3.
- **Command** (client A): `./target/release/experiment experiments/ramp-lab.toml`, then reset with the printed ID, then Enter.
- **Gives:** latency mean/p50/p95/p99, throughput per stage, elections per s, election duration, win share. Scenario 1 evidence: `elections-node*.csv`, the loadgen CSV (`executor_node`).

### 2. Phase 1 load imbalance
- **Run IDs:** `loaded-node-lab-<n>` → imb-r1..r3.
- **Command** (client A): `./target/release/experiment experiments/loaded-node-lab.toml`. When resetting, start **node 2 with extra work**:
  `./target/release/node --id 2 --config config/nodes.lab.toml --run-id <RUN-ID> --planner-iterations 30000` (nodes 1 and 3 as usual).
- **Gives:** win share per node against test 1 (node 2 should win clearly less). Scenario 2 evidence: `node_metrics-node2.csv` (load score), `elections-node*.csv`.
- **Tried Dec 3:** node 2 won 22.7% of elections, nodes 1 and 3 37.6% and 39.8%.

### 3. Phase 1 server failure and recovery
- **Run IDs:** `fail-recover-lab-<n>` → fail-r1..r3.
- **Command** (client A): `./target/release/experiment experiments/fail-recover-lab.toml`. The runner mutes node 2 at 17 s (8.4 s) and node 3 at 47 s (8 s), under the ramp.
- **Gives:** detection, failover, reroute and recovery time per failure; latency before / during / after. Scenarios 3 and 4 evidence: `faults-node*.csv` (`MUTE_START`, `MUTE_END`, `PEER_DOWN`, `READY`).
- **Tried Dec 3:** 2 failures found; detection 1.30 s, failover 2.16 s, recovery 0.22 s (mean).

### 4. Phase 1 reliability (two nodes muted in turn)
- **Run IDs:** `reliability-lab-<n>` → rel-r1..r3.
- **Command** (client A): `./target/release/experiment experiments/reliability-lab.toml`.
- **Gives:** reliability % per scenario (no failure, one node down), retried, lost.

### 5. Phase 2 baseline, 300 clients
- **Run IDs:** `p2-base-r1..r3`. **EXTRA:** nothing. Panel: "Baseline".
- **Gives:** discovery latency, peer delivery latency by call, duplicate rate, forwarding overhead, dissemination convergence, time to a resource, CPU / memory / network / queue per node. Scenarios 5, 6 and 9 evidence: `peer-calls-pc*.csv`, `dissemination-pc*.csv`, `sim-pc*.csv`, `directory-node*.csv`, `directory-digest-node*.csv`, `node_metrics-node*.csv`.
- **Also test 6's 300-client point and test 10's hop limit 3.**

### 6. Scale 100 and 200 clients
- **Run IDs:** `p2-scale100-r1..r3`, `p2-scale200-r1..r3`. Panel: "Scale 100", "Scale 200".
- **Change** `--clients` per PC: 100 in all = **34 / 33 / 33**; 200 in all = **67 / 67 / 66** (A / B / C). Everything else as in test 5.
- **Gives:** the metrics of test 5 as the number of clients grows (100, 200, 300).

### 7. Client churn / offline peers
- **Run IDs:** `p2-churn-r1..r3`. **EXTRA:** `--offline-every-ms 60000` (each client goes offline about once a minute for 2–20 s; 20% are kills). Panel: "Client churn".
- **Gives:** offline reconciliation delay, IN_RECONCILIATION by reason, notes delivered. Scenario 7 evidence: `offline-pc*.csv` (`logged_offline`, `note_delivered`, `reconnected`, `decided`), `client-faults-pc*.csv`.

### 8. Cloud node stopped and restarted mid-run
- **Run IDs:** `p2-nodestop-r1..r3`. **EXTRA:** nothing (as test 5).
- **At "go"**, also on **PC2**: `./scripts/lab/p6-node-stop.sh p2-nodestop-r1 70 30`. It stops PC2's node program 70 s after go (about 40% of the run), starts it again 30 s later with the same command line, and writes the times to `results/<run-id>/node-stop-<host>.csv`.
- **Gives:** Phase 2 with a Phase 1 failure: `no directory` should stay near 0 on every client; the restarted node's directory copy agrees again (`directory-digest-node*.csv`). The panel's "Cloud node stopped" only mutes the node; this stops the program.

### 9. Storage stopped mid-run
- **Run IDs:** `p2-storage-r1..r3`. **EXTRA:** nothing.
- **At "go"**, also on **PC1, PC2 and PC3 together**: `./scripts/lab/p6-storage-stop.sh p2-storage-r1 $MYIP $IP1,$IP2,$IP3 60 60`. SeaweedFS stops on all 3 at 60 s and starts again 60 s later; times in `results/<run-id>/storage-stop-<host>.csv`. Panel: "Storage stopped" does the same.
- **Gives:** registrations and queries go on from the nodes' own copies; the backup catches up after.

### 10. Hop limit 2 and 4
- **Run IDs:** `p2-hops2-r1..r3`, `p2-hops4-r1..r3`. **EXTRA:** `--hop-limit 2` or `--hop-limit 4` (the **same on all 3 PCs**). Panel: "Hop limit 2", "Hop limit 4".
- **Gives:** duplicate rate, copies per message and convergence against hop limit 3 (test 5). `phase2` prints each run's `hop_limit` and warns if runs with different settings are averaged.
- **Tried Dec 3:** with `--hop-limit 2` every message stopped after 2 hops (`hops_left` 1, then 0).

### 11. Conflicting claim
- **Run IDs:** `p2-conflict-r1..r3`. **EXTRA:** `--owner-share 0.1 --need-every-ms 3000 --offline-every-ms 30000` (few owners, frequent needs, frequent churn: many clients want the same resources while some are away).
- **Gives:** conflicts by type. **Until the lease manager (#58) is merged**, the owners are P1's stand-in and conflicts are counted from the `offline` log only (IN_RECONCILIATION by reason); with #58, also `leases-*.csv` (STALE, by `conflict_type`). Scenario 8 evidence: those two logs.

---

## Copy everything off (end of the session, all 6 PCs)

The nodes keep every run in the same log files (each row says its run), so copy once, at the end:
```bash
tar czf ~/lab-<PC>.tgz results logs        # <PC> = PC1, PC2, PC3, A, B or C
```
Bring the 6 files, the commit, the clock offsets and the notes (run IDs, anything odd) to one laptop.
There: each run folder gets the node logs and the B and C simulator folders, then:
```bash
phase1 results/<std-r1> results/<std-r2> results/<std-r3>          # tests 1-4, one line per test
phase2 results/p2-base-r1 results/p2-base-r2 results/p2-base-r3    # tests 5-11, one line per test
```

## Demo scenarios: which run shows each

| Scenario | Run | Log that shows it |
|---|---|---|
| 1. Normal cloud operation | test 1 | `elections-node*.csv`, loadgen CSV |
| 2. Load imbalance | test 2 | `node_metrics-node2.csv`, `elections-node*.csv` |
| 3. Server failure | test 3 | `faults-node*.csv` (`MUTE_START`, `PEER_DOWN`), loadgen CSV (`attempts`) |
| 4. Server recovery | test 3 | `faults-node*.csv` (`READY` after `MUTE_END`) |
| 5. Peer discovery | test 5 | `peer-calls-pc*.csv` (cloud rows), `directory-node*.csv`, `directory-digest-node*.csv` |
| 6. Direct P2P | test 5 | `peer-calls-pc*.csv` (in / out), `dissemination-pc*.csv` |
| 7. Offline peer | test 7 | `offline-pc*.csv`, `client-faults-pc*.csv` |
| 8. Conflicting claim | test 11 | `offline-pc*.csv` (IN_RECONCILIATION); `leases-*.csv` once #58 is merged |
| 9. Scale / stress | tests 5, 6, 8, 9 | all of the above, `node_metrics-node*.csv` |

Full use cases: [`report-use-cases.md`](report-use-cases.md).

## The demo panel and these scripts

The panel (`Phase2/unified-demo`) runs tests 5, 6, 7, 9, 10 as presets, and mutes or powers off a node.
It does not yet do the Phase 1 ramp, load imbalance, stopping and restarting one node program, the
two-mute reliability run, or emptying the storage between runs. **These are covered by the commands
above (P6); I am not adding them to the panel**, so there is no double work.

## Tried on Dec 3 (one laptop)

3 local nodes (`config/nodes.toml`, memory backend), the experiments in lab mode (nodes started by hand
with the printed run ID), node logs copied into the run folder, then `phase1` / `phase2`:
tests 2, 3 and 4 (lab configs), test 5 shape (3 simulator processes), test 8 shape (node 2 killed and
restarted), test 10 (`--hop-limit 2`). `p6-node-stop.sh` and `p6-storage-stop.sh` were run on Linux
(WSL) against stand-ins for the node and SeaweedFS. Not tried here: real SeaweedFS, real network,
the bucket reset between runs (tested in `experiment`'s own tests, #74).
