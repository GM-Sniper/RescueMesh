# Test plan (Phase 2 report, after the code freeze)

Every test the report uses, what it proves, how it runs and which log is its evidence. One script
runs all of it from the control PC over SSH: `scripts/lab/testplan.py`. This replaces the order in
`p6-run-sheet.md` (same tests, plus the ones below marked **new**); the panel stays for the demo and
for viewing results.

## The setup (every test)

- **6 lab PCs.** N1, N2, N3: one cloud node each, plus SeaweedFS (2 copies of every file). A, B, C:
  clients. The control PC (the 7th) runs the script and keeps every result.
- **The final design (Phase 2 tests).** The cloud owns nothing (`--resource-count 0`). About 30 % of
  the clients are owners with 1 or 2 resources of 1 to 3 units each. Every client has a need about
  every 10 s: it submits the incident to the cloud, the elected node plans it (severity decides 1, 2
  or 3 responders) and names each resource's owner, the client asks that owner directly, falls back
  to a directory search if the owner refuses, and releases the leases and resolves the incident at
  the end. Each need is also disseminated to its zone (hop limit 3, fan-out 3).
- **300 clients** (100 per client PC) for **180 s** per run, unless the test changes it.
- **Phase 1 tests** keep the Phase 1 workload (loadgen on client A, the cloud's own 10 resources) so
  their numbers compare with the Phase 1 report.
- **3 runs per test** (`<test>-r1..r3`, seed = run number), each from a clean start: nodes stopped,
  storage emptied, nodes started with the run's ID, old node logs moved away. Clock offsets are
  measured before and after every run (`clockcheck`, N8).
- **Same commit on all 6 PCs**, checked before every plan (`testplan.py check`). Every result
  folder records it.

## How to run it

On the control PC, once: `scripts/demo-up.sh <ssh-user>` (SSH keys and `demo/settings.json`), and on
all 6 lab PCs: `git pull && cargo build --release` on the `Phase2/unified-demo` branch.

```bash
python3 scripts/lab/testplan.py list                  # the tests (main, extra), time estimate
python3 scripts/lab/testplan.py check                 # SSH, binaries, same commit everywhere
nohup python3 scripts/lab/testplan.py run all > results/testplan.out 2>&1 &   # main first, then extra
tail -f results/testplan.log                          # progress (also results/testplan.out)
python3 scripts/lab/testplan.py analyze all           # results/analysis/<test>.txt per test (rebuilds the tools first)
python3 scripts/lab/testplan.py stop                  # stop the load and the nodes (--weed: SeaweedFS too)
```

`run` takes `main`, `extra`, `all` or test IDs, and `--reps`, `--first-rep`, `--secs`,
`--retry-failed`. A finished run gets `results/<run>/DONE` and is skipped next time, so a stopped
plan continues where it stopped (`--redo` to run one again). Each run folder holds `client-A/`,
`client-B/`, `client-C/`, `node1/` to `node3/` and `testplan-run.json` (settings, fault times).

## The tests

**Updated after the Dec 4 run (docs/phase2-fixes-after-run.md):** two groups instead of three
tiers. **Main** (3 runs each, run first, about 2.3 h): e2e, p1-ramp, p1-failrecover,
p1-reliability, p1-imbalance, p2-base, p2-scale100/200, p2-churn, p2-conflict, p2-nodestop (now
with churn), p2-nodemute, p2-storage. **Extra** (2 runs each, about 2.4 h): p2-scale400/500/600,
hops and fan-out, p2-clientfreeze, p2-load5s/2s, p2-autofaults, the p1 weights, p1-ramp-plenty and
a 15-minute soak. Phase 1 tests now resolve incidents after up to 1 s with 100 resources. The
"Tier" column below is from the first plan.

| ID | Tier | What it changes | What it proves | Evidence |
|---|---|---|---|---|
| `e2e` | 1 | the scripted check on client A | all 9 scenarios step by step, incl. the deliberate conflict with its version number | `client-A/e2e.out`, its `summary.md` |
| `p1-ramp` | 1 | Phase 1 ramp, 1-16 clients | latency (mean, p50, p95, p99), throughput, election rate and duration, which node wins as load grows | loadgen CSV, `elections-node*.csv` |
| `p1-failrecover` | 1 | nodes 2 and 3 muted in turn | detection, failover, recovery time; in-flight requests finish under the same ID | `faults-node*.csv`, loadgen CSV |
| `p2-base` | 1 | nothing (300 clients) | every Phase 2 metric (table below) | all logs |
| `p2-scale100`, `p2-scale200` | 1 | 100, 200 clients | how each metric grows with clients | all logs |
| `p2-churn` | 1 | clients offline about once a minute | notes delivered, offline reconciliation delay, IN_RECONCILIATION by reason | `offline-*.csv`, `client-faults-*.csv` |
| `p2-nodestop` | 1 | node 2's program stopped 30 s at 40 % | Phase 2 keeps working through 2 nodes; the restarted node rebuilds its copies | `peer-calls-*.csv` (`cloud` rows), `directory-digest-node*.csv` |
| `p2-conflict` | 1 | few owners, frequent needs and churn | conflicts by type; **no double hold** (audit) | `leases-*.csv`, `offline-*.csv` |
| `p1-imbalance` | 2 | node 2 does 10x planner work | its win share drops | `elections-node*.csv`, `node_metrics-node2.csv` |
| `p2-scale400/500/600` | 2 | 400, 500, 600 clients (**new**) | where the system bends, and what breaks first | all logs, `node_metrics` |
| `p2-hops2`, `p2-hops4` | 2 | hop limit 2, 4 | duplicate rate, copies per message, coverage vs. hop limit 3 | `dissemination-*.csv` |
| `p2-fanout2`, `p2-fanout4` | 2 | fan-out 2, 4 (**new**) | the same against fan-out 3 | `dissemination-*.csv` |
| `p2-nodemute` | 2 | node 1 muted 20 s (the spec's limit) | the spec's failure under Phase 2 load | `faults-node1.csv`, `peer-calls-*.csv` |
| `p2-storage` | 2 | SeaweedFS stopped on all 3 node PCs, 60 s | directory, notes and leases go on from the nodes' memory; plan commits wait | `peer-calls-*.csv`, `incidents-*.csv` |
| `p2-clientfreeze` | 2 | client PC B frozen 25 s (**new**) | 100 clients unreachable at once: callers fall back, presence marks them, they return | `peer-calls-*.csv` (`SILENT`), `directory-node*.csv` |
| `p1-reliability` | 3 | two mutes at a steady 4 clients | reliability % with one node down | loadgen CSV, `faults-node*.csv` |
| `p1-weights-queue/cpu/service` | 3 | load score from one signal only (**new**, N7) | why the combined weights: compare with `p1-imbalance` | `elections-node*.csv` |
| `p1-ramp-plenty` | 3 | 1000 resources (**new**, N9) | whether the 165 req/s ceiling is the storage or the conflicts | loadgen CSV |
| `p2-load5s`, `p2-load2s` | 3 | 2x and 5x the need rate (**new**) | Phase 2 throughput as load grows; CPU, memory, queue | all logs, `node_metrics` |
| `p2-soak` | 3 | 25 minutes, 1 run (**new**) | stability: memory flat, tens of thousands of operations in one run | `node_metrics`, all logs |
| `p2-autofaults` | 3 | the nodes' own elected random faults, 5 min (**new**) | the spec's "a node periodically fails" with Phase 2 clients running | `faults-node*.csv`, all logs |

Not in the report runs: pulling cables and switching PCs off. They are for the demo day; the mute,
the stopped program, the stopped storage and the frozen client PC cover the same failures here.

## Every required metric and scenario, and where it comes from

| Spec item | Tests | Computed by |
|---|---|---|
| Request latency (mean, median, p95, p99) | `p1-ramp`, every Phase 2 test (Submit latency) | `phase1`, `phase2` |
| Throughput as clients grow | `p1-ramp`, `p2-scale*`, `p2-load*` | `phase1`, `phase2` |
| Election frequency, duration, message overhead | `p1-ramp`, `p1-imbalance` | `phase1` |
| Load distribution, fairness | `p1-ramp`, `p1-imbalance`, `p1-weights-*` | `phase1` |
| Before, during, after a failure | `p1-failrecover`, `p2-nodestop`, `p2-nodemute`, `p2-storage` | `phase1` (failover), `phase2` |
| Recovery and convergence after a rejoin | `p1-failrecover`, `p2-nodestop` | `phase1`, `scripts/directory_metrics.py` |
| Discovery query latency, presence convergence | `p2-base`, `p2-scale*` | `phase2`, `scripts/directory_metrics.py` |
| P2P latency, duplicate rate, forwarding overhead | `p2-base`, `p2-hops*`, `p2-fanout*` | `phase2` |
| Offline reconciliation delay; conflicts by type | `p2-churn`, `p2-conflict` | `phase2`, `scripts/lab/lease_audit.py` |
| CPU, memory, network, queue | every test | `phase2` (`node_metrics`) |
| Scenarios 1-4 (Phase 1) | `p1-ramp`, `p1-imbalance`, `p1-failrecover` | |
| Scenarios 5-9 (Phase 2) | `p2-base` (5, 6, 9), `p2-churn` (7), `p2-conflict` and `e2e` (8), `p2-scale*` (9) | |

## The lease audit (new: `scripts/lab/lease_audit.py`)

Each owner now logs every decision to `leases-<pc>.csv` (`crates/client/src/lease_log.rs`: grant,
refusal, renew, release, expiry, revoke, STALE). `testplan.py analyze` runs the audit on every
Phase 2 test; it prints three things per run and the mean and SD over the runs:

1. **No double hold.** Each owner's decisions are replayed in the order it made them. At every
   grant, the units the owner's other live leases of that resource hold, plus the new lease, must
   fit in what it offers. Only one owner's own clock is used for each check, never two machines'.
2. **Conflicts by type.** Every refused renew or release (`STALE`): `stale_renew` / `stale_release`
   (an older version than the owner's: the deliberate conflict the versions exist for),
   `ended_renew` / `ended_release` (the right version, but the lease had already run out on the
   owner's clock), `unknown_lease` (a lease the owner no longer knows, e.g. after its restart).
3. **Lease reports at the cloud.** Each state change is sent to all 3 nodes as an AssignmentUpdate
   whose ID the owner logs and each node logs. Printed: the share of updates logged by 2 of 3
   nodes (the quorum) and by all 3, and the same for each lease's last version. Matched by ID, so no
   clocks are compared. Updates queued in the last moment of a run (as the simulator exits) are
   never sent, so a few per run show as "0 of 3"; this is the end of the run, not a loss.

## Limits to state in the report

- Times compared across PCs (dissemination convergence, presence convergence) are only as good as
  the clock sync; every run records the offsets before and after, to give as an error bar.
- The client PC freeze stops the simulator process, not the network: the clients' state survives,
  as it would behind a pulled cable.
- Plan commits still go through SeaweedFS (the referee); `p2-storage` shows that only they wait
  while the storage is down.
