# P6 lab checklist: Thu Dec 3, 8 PM

> **For the runs after the code freeze, use [`p6-run-sheet.md`](p6-run-sheet.md)** (issue #104: all 11 tests,
> the demo panel's client IDs, and `scripts/lab/p6-node-stop.sh` instead of stopping node 2 by hand in block 3).

What we measure tonight, in order, with every command. Everything needed is on `main` (PR #88 merged:
the #74 bucket reset, the #81 version labels, `phase1`, `phase2`, the simulator).

| Block | What | Runs | Why | Time |
|---|---|---|---|---|
| 0 | Set up the 6 PCs (with the team) | – | – | ~45 min |
| 1 | Phase 1 standard experiment (ramp) | 3 | Fix 1 + Fix 4 re-measure, for "Changes after Phase 1 feedback" | ~20 min |
| 2 | Phase 2 simulator, 300 clients | 3 | The seven Phase 2 metrics | ~25 min |
| 3 | Phase 2 simulator with node 2 stopped | 3 | Grading: one scenario with a node stopped | ~25 min |
| 4 | Phase 1 reliability (two nodes muted in turn) | 3 | Reliability and failover numbers on the new code | ~20 min |
| 5 | Copy everything off the 6 PCs | – | I sort and average it on the laptop tomorrow | ~15 min |

Every block is 3 runs because grading needs every measured scenario at least 3 times (mean ± std dev).
If time runs out, cut block 4 first, never blocks 2 and 3.

Rehearsed on the laptop on Dec 3 (block 4 in lab mode against 3 local nodes, blocks 2 and 3 with 3
simulator copies and node 2 killed): `phase1` and `phase2` read the copied folders and printed every
metric. Conflicts stay `n/a` until P2's leases log exists.

**The PCs:** PC1, PC2, PC3 run the nodes and SeaweedFS. A, B, C are the client PCs.

**Write in the notes, for every run:** run ID, block, start time (`date +%T`), anything odd.

---

## Block 0: set up (with the team)

- [ ] **0.1** Node PCs: follow [`lab-bringup.md`](lab-bringup.md) Parts 1 to 7 (build, IPs, SeaweedFS 4.56, `backend = "s3"`, nodes, smoke test).
- [ ] **0.2** Client PCs: follow [`lab-clients.md`](lab-clients.md) Part 1 and Part 2. In Part 1, build **everything** (the simulator and the metric scripts are new), not only `-p loadgen -p injector`:
  ```bash
  cargo build --release
  ```
- [ ] **0.3** **Same code on all 6 PCs.** On each one, `git log -1 --oneline` must print the same commit. Write it down (it is the "loadgen version" in every result).
- [ ] **0.4** **Clocks**: write down each PC's offset (`chronyc tracking | grep "System time"`). Dissemination convergence compares clocks between the client PCs.
- [ ] **0.5** **New for Phase 2: client PCs talk to each other.** Each simulator client listens on its own port, 61000 to 61099. If `sudo ufw status` says `active` on a client PC:
  ```bash
  sudo ufw allow 61000:61099/tcp
  ```
  The ports only answer while the simulator runs, so the check is block 2's `messages delivered` (step 2.3).
- [ ] **0.6** In every terminal you use tonight, set the IPs first:
  ```bash
  IP1=<PC1-ip>; IP2=<PC2-ip>; IP3=<PC3-ip>
  MYIP=$(hostname -I | awk '{print $1}')
  ```

### Resetting between runs (used by every block)

Before **each** run, on **one** node PC (in the `RescueMesh` folder):
1. Stop the 3 nodes (Ctrl+C on PC1, PC2, PC3).
2. Empty the shared storage:
   ```bash
   echo "s3.bucket.delete -name rescuemesh" | ./weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888
   ```
3. Wait 10 s (SeaweedFS answers 403 for a few seconds after a reset), then start the 3 nodes with the run's ID:
   ```bash
   ./target/release/node --id 1 --config config/nodes.lab.toml --run-id <RUN-ID>    # --id 2 on PC2, --id 3 on PC3
   ```
4. Wait until all 3 show `rejoin: ready`.

---

## Block 1: Phase 1 standard experiment, 3 runs (client A only)

One run takes 2.5 minutes of load (1, 2, 4, 8, 16 clients, 30 s each).

- [ ] **1.1** On client A:
  ```bash
  ./target/release/experiment experiments/ramp-lab.toml
  ```
  It prints the run ID (`ramp-lab-<number>`), the reset command and the node commands, then waits.
- [ ] **1.2** Do the reset (above) with that run ID, then press **Enter** on client A.
- [ ] **1.3** At the end it prints the summary and `load results are in results/ramp-lab-<number>`. Check the first line says `loadgen version: <the commit from 0.3>`.
- [ ] **1.4** Write the run ID in the notes as std-r1. Repeat 1.1 to 1.3 for std-r2 and std-r3.

## Block 2: Phase 2 simulator, 300 clients, 3 runs (clients A, B, C together)

100 clients per client PC, 2 minutes of load, a fault per client about once a minute (disconnect or kill, 2 to 20 s).

For run N (1, 2, 3) the run ID is `lab-sim-rN` and the seed is N.

- [ ] **2.1** Reset (above) with `--run-id lab-sim-r1`.
- [ ] **2.2** One person says "go"; on the 3 client PCs at the same time:
  ```bash
  # client A
  ./target/release/simulator --config config/nodes.lab.toml --clients 100 --first-id 10000 --host $MYIP --base-port 61000 --secs 120 --offline-every-ms 60000 --seed 1 --pc a --run-id lab-sim-r1
  # client B
  ./target/release/simulator --config config/nodes.lab.toml --clients 100 --first-id 10100 --host $MYIP --base-port 61000 --secs 120 --offline-every-ms 60000 --seed 1 --pc b --run-id lab-sim-r1
  # client C
  ./target/release/simulator --config config/nodes.lab.toml --clients 100 --first-id 10200 --host $MYIP --base-port 61000 --secs 120 --offline-every-ms 60000 --seed 1 --pc c --run-id lab-sim-r1
  ```
  `--first-id` must differ per PC (10000, 10100, 10200), `--pc` too (a, b, c). Everything else is the same.
- [ ] **2.3** Each ends with `ran 120.0 s: … needs (… granted, … none available, … while offline, 0 no directory), … messages delivered`. Write the 3 lines in the notes.
  - `no directory` must be **0** (or close). Many = the client PC cannot reach the nodes.
  - `messages delivered` near 0 = the client PCs cannot reach each other: firewall (0.5).
- [ ] **2.4** Repeat for `lab-sim-r2` (`--seed 2`) and `lab-sim-r3` (`--seed 3`), with a reset before each.

## Block 3: Phase 2 simulator with node 2 stopped, 3 runs

Same as block 2, with run IDs `lab-simdown-r1`, `-r2`, `-r3` (seeds 1, 2, 3), plus:

- [ ] **3.1** About **40 s** after "go": on PC2, press **Ctrl+C** on the node. Write the time (`date +%T`).
- [ ] **3.2** About **30 s** later: start it again with the **same** run ID:
  ```bash
  ./target/release/node --id 2 --config config/nodes.lab.toml --run-id lab-simdown-r1
  ```
  Write the time. Each client's `no directory` should stay near 0: the other two nodes answer.

## Block 4: Phase 1 reliability, 3 runs (client A only)

50 s of load; node 2 muted at 10 to 20 s, node 3 muted at 30 to 38 s. The runner mutes them itself.

- [ ] **4.1** On client A: `./target/release/experiment experiments/reliability-lab.toml`, then reset with the run ID it prints, then Enter (as in block 1).
- [ ] **4.2** Write the run ID in the notes as rel-r1. Repeat for rel-r2 and rel-r3.
- [ ] **4.3** Its first summary says `0 node-down windows`: that is expected, since the mutes are in the nodes' logs, copied in later.

---

## Block 5: copy everything off (all 6 PCs, before leaving)

The nodes keep every run in the same log files (each row says its run), so copy once, at the end.

- [ ] **5.1** On **each** of the 6 PCs, in the `RescueMesh` folder (change the name to PC1, PC2, PC3, A, B or C):
  ```bash
  tar czf ~/lab-dec3-PC1.tgz results logs
  ls -lh ~/lab-dec3-PC1.tgz
  ```
- [ ] **5.2** Get the 6 `.tgz` files to the laptop: a USB stick, or upload to the group's Drive. Check you have 6.
- [ ] **5.3** Also bring: the commit from 0.3, the clock offsets, the notes table (run IDs, the node 2 stop and start times, anything odd).
- [ ] **5.4** End of the night, on PC1, PC2 and PC3: Ctrl+C the node, then `./scripts/lab-seaweedfs.sh stop`.

Tomorrow on the laptop: I put each node's logs into each run's folder, and the B and C simulator folders next to A's, then run:
```bash
phase1 results/<std-r1> results/<std-r2> results/<std-r3>
phase1 results/<rel-r1> results/<rel-r2> results/<rel-r3>
phase2 results/lab-sim-r1 results/lab-sim-r2 results/lab-sim-r3
phase2 results/lab-simdown-r1 results/lab-simdown-r2 results/lab-simdown-r3
```
Each prints mean ± std dev over its 3 runs, labelled with the loadgen version.

---

## If something goes wrong

| You see | Do |
|---|---|
| `could not bind` / `address in use` from the simulator | A port in 61000–61099 is taken: use `--base-port 62000` on that PC (and open 62000:62099) |
| `no directory` high on one client PC | That PC cannot reach the nodes: `lab-clients.md` Part 1 step 3 |
| `messages delivered` near 0 | Client PCs cannot reach each other: block 0.5 |
| The experiment stops with `REPLACE-ME` | `config/nodes.lab.toml` was not filled in on that PC: copy PC1's |
| Lots of `403` right after a reset | Wait 10 s more before starting the nodes |
| A run went wrong half-way | Note it, reset, and run it again under the next run ID (`-r4`); never reuse a run ID |

Do not run P4's storage tests (N1, N2, N3) at the same time as these blocks: they need the storage without our load.
