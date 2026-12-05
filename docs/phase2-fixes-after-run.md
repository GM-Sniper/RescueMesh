# Phase 2 fixes after the first full lab run (Dec 4)

On Dec 4 we ran the whole test plan on the lab: 66 runs over about 8 hours, at commit `22b35fa`.
Most of the results were good:
- 0 double holds in 261,376 lease grants.
- About 99.9% of lease records reached all 3 nodes.
- Failover in about 2 s with nothing lost.
- The e2e check passed 15 of 15 steps, 3 times.

The runs also showed six problems in our code and a few problems in how we ran and analysed the
tests. This file says what each problem was, why it happened, what we changed, and what we
decided to leave as a design trade-off. Everything below is on `Phase2/unified-demo`; all tests
are rerun on that one commit.

## The six code fixes

### 1. The cloud's lease records slowed it down over time

- **What we saw:** in the 25-minute soak run, lease-update p95 on the nodes rose from 0.01 ms to
  16 ms, and node memory from about 35 MB to 72 MB (peak 110 MB).
- **Why:** each node keeps the record of every lease it was ever told about (the audit history).
  Each time the leader plans an incident, it counts the units lent right now by scanning all of
  those records while holding a lock. A lease update needs the same lock, so it waited longer and
  longer as the history grew (51,000 leases after 25 minutes).
- **Fix:** each node now also keeps a small list of the leases that are active right now.
  Planning and the owner's reload read only that list, so their cost follows what is lent now,
  not the whole history.
  - A lease that ended is forgotten from memory 10 minutes later. The storage keeps it for the
    audit.
  - This is safe because an owner resends an update only while its lease is active, so an old
    version of a forgotten lease can never arrive later and bring it back.
  - Code: `crates/node/src/assignments.rs` (`active`, `forget_ended_at`).
- **Effect:** update latency and memory stay flat however long the system runs. The soak test
  checks this.

### 2. Lease updates were lost when a client exited

- **What we saw:** in each run, 0.1–0.2% of lease updates reached no node at all.
- **Why:** an owner sends its lease changes to the 3 nodes from a queue that is emptied every
  200 ms. Changes made in the last moment before the client exits (a release at the end of a
  mission, an expiry) were still in the queue when the process ended.
- **Fix:** before exiting, the simulator sends whatever is still waiting, waiting at most 3 s.
  Code: `crates/loadgen/src/bin/simulator.rs`.
- **Effect:** every lease's last state reaches the cloud.

### 3. The reconnect check changed the thing it checked

- **What we saw:** "stale renew" was about 70% of all conflicts in the churn and conflict tests.
- **Why:** when a client comes back online, it asks each owner "do you still hold my lease at
  version v?". The protocol had no read-only call, so the question was sent as a Renew. A
  granted Renew raises the lease's version, so every check moved the version. A release or a
  later check racing it then carried the old version and was refused as stale. Many of our
  "conflicts" were created by our own check, not by real competition.
- **Fix:** the Renew message has a new field, `check_only`.
  - With it set, the owner answers "yes, you hold version v" (with the time left) and changes
    nothing: no new version, no update to the cloud, no row in the lease log.
  - A check that finds a real mismatch is logged as `stale_check` or `ended_check`, so the report
    can tell conflicts found by the check apart from refused renewals and releases.
  - Older senders never set the field, so they behave as before.
  - Code: `proto/rescuemesh.proto`, `crates/client/src/leases.rs` and `owner.rs`, and both
    checkers (`simulator.rs`, `bin/peer.rs`).
- **Effect:** the conflict counts now measure real conflicts.

### 4. Clients kept calling peers that had just stayed silent

- **What we saw:** under churn, 12–24% of peer calls went to clients that were not there, each
  costing up to the 1 s contact timeout. The fallback search also asked owners that had just been
  silent.
- **Why:** a crashed client stays listed until its 30 s registration lease runs out (see
  trade-off B below). A client that reports a peer as suspect still got it back from the
  directory: suspects are only sorted last, by our decision D-11, because a suspect mark is
  cleared only when the client registers again.
- **Fix:** each client now remembers, for 10 s, the peers that did not answer it.
  - It tries them last in its own searches.
  - It does not ask such an owner first even when the cloud's plan recommends it.
  - This is purely local: no protocol or node change, and nobody is hidden from other clients.
  - Code: `crates/client/src/presence.rs` (`note_silent`, `recently_silent`) and `acquire.rs`.

### 5. Every client asked the same owner first

- **What we saw:** 15–40 "busy" refusals per lease granted.
- **Why:** the fallback search ranks owners by available, then not suspected, then nearest, then
  lowest client ID. The map is a 5×5 grid, so many owners are at the same distance, and every
  client tried the same lowest-ID owner first. That is a classic "thundering herd": one owner is
  flooded while equally good owners sit idle.
- **Fix:** owners that tie on the first three rules are now in a shuffled order.
  - The shuffle is seeded by the client, the incident and the resource type, so it differs
    between clients but repeats in a rerun.
  - Code: `crates/client/src/acquire.rs` (`rank_spread`).

### 6. A resource took 2–3 s in whole-second steps

- **What we saw:** time to a resource had p50 of 2–3 s, in exact 1 s steps.
- **Why:** when nothing is free, the cloud puts the incident in a waiting queue.
  - Each node looked at the queue once a second.
  - The waiting client asked again once a second.
  - Each time it asked again, the cloud ran a full election and plan for it.
- **Fix:**
  - The queue is checked every 200 ms.
  - A node answers a client asking about an incident that is already waiting with "still
    waiting", after one storage read and with no election and no plan. The queue serves the
    oldest first, so this is also fairer.
  - The client asks again every 500 ms.
  - Asking twice as often now costs the cloud less than asking once a second did before.
  - Code: `crates/node/src/dispatch.rs`, `crates/node/src/service.rs` (`is_queued`),
    `crates/client/src/workflow.rs`.

## Design trade-offs we kept (explained in the report, not changed)

- **A. Discovery cost grows faster than the number of clients.** The fallback search asks for
  every owner of a type in the whole map, and every query goes to all 3 nodes, so a slow or dead
  node never slows a search down. Measured: query p50 1.2 ms at 300 clients, 7.7 ms at 600; node
  CPU 7% to 30%. In production we would search the nearest zones first, with a limit.
- **B. A crashed client looks online for up to 30 s.** The registration lease (3 missed
  heartbeats) is the classic failure-detection trade-off: a shorter one notices a crash sooner
  but causes more false alarms and more heartbeat traffic. We kept the Contract's 30 s; fix 4
  makes clients work around it locally.
- **C. Gossip repeats are expected.** With fan-out 3, every receiver gets about 3.9 copies of a
  message: 1 new and 2.9 repeats, so 1 − 1/3.89 ≈ 74% of Forwards are repeats. The receiver's
  cache drops them cheaply; real duplicate processing is 0%. Copies per *message* grow with
  clients because zones get bigger (always 25 zones); copies per client reached stay flat.

## Test and analysis fixes (not the system)

- **A. Phase 1 reruns measured almost nothing (0.01% of requests met).** Our test runner started
  the Phase 1 load without "resolve after N ms", so incidents were never resolved and the first
  few kept every resource. It now resolves after up to 1 s with 100 resources, as in the Phase 1
  report.
- **B. The client workflow section was missing from the analysis.** The analysis used an old
  `phase2` program left on the control PC. `testplan.py analyze` now always builds the analysis
  tools from the current checkout first, and writes that commit at the top of every file.
- **C. No dissemination coverage.** Nothing recorded which zone each client was in. The simulator
  now writes `clients-<pc>.csv`, and `phase2` prints coverage per message: the share of the
  origin zone's other clients reached. Hop-limit and fan-out runs can now be compared on coverage
  against cost.
- **D. Presence convergence was limited by the sampling.** Nodes logged a directory fingerprint
  only every 5 s; now every 0.5 s.
- **E. Node-stop showed no catch-up.** Nobody joined or left while node 2 was down, so it had
  nothing to catch up on. The node-stop test now has clients coming and going, and
  `scripts/directory_metrics.py` prints how long the restarted node took to match the others
  ("rejoin catch-up").
- **F. The e2e logs were thin.** Each e2e run now writes, inside its own run folder:
  - `steps.csv`: each step's result and start/end time.
  - `summary.md`, with the commit.
  - Every program's output.
  - The peers' logs.
  - `node-logs/`: this run's rows of the 3 nodes' logs.

  The analysis prints every step of every run.
- **G. The run order.**
  - The main tests now run first, 3 runs each: e2e, the Phase 1 ramp / failover / reliability /
    imbalance, and the Phase 2 base, 100/200 clients, churn, conflict, node stop, node mute and
    storage down. About 2.3 h.
  - The extras follow, 2 runs each: 400–600 clients, hops and fan-out, client freeze, load,
    auto-faults, weights, ramp-plenty and a 15-minute soak. About 2.4 h.
- **H. The downloaded analysis files had shuffled names.** The first line of each file names its
  real test; go by that.

## What to expect in the new results

- **Lower than before:**
  - time to a resource (fix 6)
  - busy refusals per grant (fix 5)
  - silent peer calls (fix 4)
  - "stale renew" conflicts (fix 3)
- **New numbers:**
  - dissemination coverage
  - rejoin catch-up
  - Phase 1 met % and throughput that mean something again
- **Flat over the 15-minute soak:** node memory and lease-update latency (fix 1).
- **About 0% of lease updates reaching no node** (fix 2).
- **Must hold, as before:** 0 double holds, and e2e 15 of 15.

## Changes made during the rerun (Dec 4 evening)

Every change is committed on `Phase2/unified-demo`, then the rebuild check is repeated on all 7
machines (`scripts/lab/buildcheck_all.sh`, written to `results/BUILD-CHECKS.md`). A change to
anything the runs execute invalidates every run made before it: that results folder is moved
aside as `results-<commit>` (nothing deleted) and the plan starts again.

| # | Problem | Evidence | Change | Commit | Runs invalidated |
|---|---|---|---|---|---|
| R1 | The soak test was 15 min, but ended leases are forgotten only after 10 min: 5 min left to show memory is flat, and not comparable with Dec 4's 25 min. | `testplan.py`: `p2-soak` `secs: 900` | `p2-soak` runs 1500 s (25 min). | `ea0eb9c` | none (before the plan) |
| R2 | Three lab fixes made during the Dec 4 run were never committed, so the new code lacked them. | Dec 4: e2e-r1 `FileNotFoundError: 'cargo'`; p2-scale600 `Too many open files` on client B; a repeated run counted 16,042 needs against 8,759 made (two attempts' logs mixed). | e2e loads `~/.cargo/env`; the simulator takes the full open-files hard limit; a repeated run first moves the unfinished attempt aside (control PC and client PCs). | `5982a53` | none (before the plan) |
| R3 | No scripted way to apply the rebuild rule on all 7 machines. | Dec 4 lost the client-workflow section to a stale `phase2` binary. | `scripts/lab/buildcheck.sh` (one machine, steps a-e) and `buildcheck_all.sh` (all 7, then `testplan.py check`). | `7286d7d` | none (tooling) |
| R4 | Nodes 1-3 failed "clean tree": `scripts/lab-seaweedfs.sh` had mode 100755 locally, 100644 in git (same content). | `results/BUILD-CHECKS.md`, first check | The file is executable in git (the runner starts it as `./scripts/lab-seaweedfs.sh`). | `0b5a2d6` | none (before the plan) |
| R5 | e2e-r1 failed: "the nodes did not start answering within 30 s". Node 1 could not listen: `Address already in use` on port 50051. Another group's node (`/home/cse1/G208-rescuemesh-run`, `./node --id n2`) listens on `10.7.57.240:50051` on client A. The e2e's port check only connected to `127.0.0.1:50051`, which that listener does not answer, so it passed. | `results-0b5a2d6/e2e-r1/client-A/e2e/node1.out` | The e2e uses its own cluster file `config/nodes.e2e.toml` (localhost, ports 50071-50073; no one else uses them). Its port check now tries to listen on `0.0.0.0:<port>` as the nodes do, so a listener on any address of the PC counts as busy. | `6feef8d` | e2e-r1 (failed) and the interrupted e2e-r2: all of `results-0b5a2d6/` |
| R6 | The client-side "move an earlier attempt aside" step ran only for load runs, not for the e2e. On client A, `results/e2e-r1` still held the Dec 4 summary (`summary-folder/e2e-20261204-145733`) and the failed 23:00 attempt's files, and the new e2e wrote into the same folder, so the collected run mixed attempts. The new files themselves were correct (summary.md: commit 465b33c, 15 of 15). | `results-465b33c/e2e-r1/client-A/summary-folder/` | The step now runs first for every kind of run, the e2e included. | `cea3e10` | e2e-r1 (and the interrupted e2e-r2): all of `results-465b33c/` |

## Findings of the rerun (all runs on `cddb1cf`; not fixed yet)

The full report with every number is in `results/analysis/REPORT.md`. The follow-ups as they were
written during the run are in `results/FOLLOW-UPS.md`.

- **L1. Past capacity, the Phase 1 queue collapses.** This is a limitation, by decision, to test
  separately later.
  - With 100 resources at 2 per plan, capacity is about 50-60 met/s.
  - Above it, a "queued" answer returns in about 2 ms and the loadgen sends again at once. The
    queue has no admission limit and is served oldest first.
  - p1-ramp met 29.9 ± 0.9%, and its stages swing (stage 2: 45.7 ± 17.0 met/s). 20 requests timed
    out at the peak (p1-ramp-r3: 2; p1-weights-service-r1: 18).
  - p1-ramp-plenty (1000 resources) meets 100% at up to 158 met/s.
  - To test later: cap the queue or answer "retry later"; pace the loadgen after "queued".
- **L2. Busy refusals per grant did not fall (fix 5).**
  - 22-31 per grant at 300 clients (Dec 4: 17.7 and 22.3). They grow with clients (6.7 at 100 to
    50 at 600) and with load (74-93 at a need every 2 s).
  - Only 28% of grants come from the recommended owner. Owners really are full, and the plans'
    offers are stale.
- **L3. stale_renew fell to 0, but the same events now count as stale_check.**
  - Every stale_check in p2-churn-r1 (497) is a lease that **expired while its holder was
    offline**, checked with the old version about 8-9 s later. These are real conflicts.
  - The owner tests the version before the state, so they are labelled stale_check, not
    ended_check.
- **L4. Silent peer calls did not fall (fix 4).** churn 11.8% (Dec 4: 12.0%), conflict 23.6% (23.6%).
  A client only remembers peers silent to itself, and rarely calls the same absent peer twice
  within 10 s.
- **L5. Node memory still grows without limit (a bug).**
  - In the 25-min soak, memory went 32 → 106 MB, about 3 MB/min after 10 min, the same as Dec 4.
  - Lease-update latency is now flat (p95 0.007 ms; Dec 4 rose to 37 ms), so fix 1 works for
    latency.
  - The election table keeps one entry per request forever (`crates/node/src/election.rs`,
    "Entries are never removed… TODO(P3)"): about 36k entries per node in the soak.
  - A fix (prune decided entries) changes the node, so it needs a full rerun of the plan.
- **L6. Dissemination coverage stays at about 78% at 300 clients, whatever the hop limit or
  fan-out.** hops 2/3/4: 77.7 / 78.2 / 78.7%; fan-out 2/3/4: 78.6 / 78.2 / 81.1%. Fan-out 2 gives the
  same coverage with 24% fewer copies. The missing 22% is not reach-limited: check how coverage is
  counted, and members that join a zone after the message.
- **L7. Time to a resource is bimodal.** It is fast when granted at once and about 2 s or more when
  queued. p2-base p50 per run: 73 / 50 / 1556 ms.
- **L8. A transient storage error at a node start.** "LIST incarnations/2/: HTTP 404" right after
  the bucket reset that follows the storage test (p2-scale400-r1). The runner's retry started the
  node 11 s later.

## Dec 5: the second round of fixes, after the rerun

### L6 found: the gossip relay sent every copy to the same few peers (fixed)

- **What we saw:** coverage stayed at about 78% at 300 clients whatever the hop limit (2, 3, 4) or
  fan-out (2, 3, 4). It fell as zones grew: 95% at 100 clients, 73% at 400 and more.
- **Reproduced on one laptop:** 3 simulators of 100 clients, started 1 s apart as the lab's 3
  client PCs are. Coverage 77.2% (lab 78.2%), 34.7 copies per message (lab 35.2), 73.8% repeats (lab
  73.8%).
- **Why, two causes together:**
  1. **Members join at different times.** A client subscribes at the zone members already
     registered, so the first PC's clients never subscribed at the later PCs' clients. Messages
     from a later PC reached about 33% of the first PC's zone members. That is realistic (clients
     join over time), and it is what passing messages on should cover.
  2. **Passing on did not spread.** A client picks the peers it passes a message to by a hash of
     (message ID, peer). Every client of a zone sees about the same candidates, so every client
     passing on the same message picked the same 3 peers. Passing on reached almost nobody new,
     which is why the hop limit and fan-out changed nothing.
- **Fix:** the hash now includes the client's own ID: (message ID, this client, peer). Each client
  still picks the same peers for one message every time, so runs repeat.
  - Code: `crates/client/src/dissemination/mod.rs` (`pick_targets`), with a new test.
  - Nothing else changed: no node, no protocol, and the defaults are the same (hop limit 3,
    fan-out 3).
- **Effect, same laptop setup:**

  | | Coverage | Messages reaching every zone member | Copies per message | Copies per client reached |
  |---|---|---|---|---|
  | Before | 77.2% | 37% | 34.7 | 3.82 |
  | After | 97.1% | 81% | 39.2 | 3.43 |

  More of the zone is reached with fewer copies per client reached.
- **The hop and fan-out sweep is rerun with this fix** (base, hops 2/4, fan-out 2/4). The defaults
  stay; if another setting wins on coverage against copies, the report names it as the
  recommended setting.
- **Coverage figures from before this fix are not used:** the scale, churn and load runs of the
  first rerun still show about 73-78%.

### L5, node memory: not fixed, reported as a known limitation

- Two things on a node grow by one entry per incident:
  - the election history (`crates/node/src/election.rs`, never cleaned: a leftover TODO);
  - the peer copy of every committed plan and resolution (`crates/node/src/peer_sync.rs`). This
    one is by design: it is a copy of the store's records, so a restarted node can refill from a
    peer (Phase 1 feedback N12).
- In the 25-minute soak that is about 74 MB per node over about 36,000 incidents, about 2 KB per
  incident (about 3 MB/min at 300 clients). Lease-update latency stays flat, which is what fix 1
  was for.
- Pruning only the election history would slow the growth, but not stop it. Kept as future work:
  prune decided elections after a few minutes, and keep the peer copies as periodic snapshots.

### L1: the Phase 1 failure tests now run below capacity

- With 100 resources, p1-failrecover and p1-reliability ran past capacity (18-22% met), so their
  numbers mixed the failure with the queue collapse.
- They now run with 1000 resources, as p1-ramp-plenty does, and so do p1-imbalance and the three
  weights tests. p1-ramp keeps 100 resources: it is the "past capacity" test.
- Failover stays about 2.1 s: it is bounded by the client's 2 s per-attempt timeout.

### New tests and checks for the Phase 1 feedback

- **p1-nodestop (N12):** node 2's program is stopped for 30 s under Phase 1 load and restarted. The
  restarted node's log says where its copy came from ("peer-sync: copy refilled"); the client's
  log shows nothing was lost.
- **`scripts/lab/feedback_checks.py`:** reads a run's logs and prints:
  - **N5:** for each mute, the requests in progress on the muted node, then every client request
    the mute caught, each followed by its request_id through every node's log to the node that
    finished it;
  - **N6:** split elections, how many had a missing bid, how often a node waited the full 300 ms
    bid timeout, late bids, and duration percentiles;
  - **N8:** clock offsets before and after the run, with error bars;
  - **N12:** the peer-copy refill lines.

  `testplan.py analyze` runs it for every Phase 1 test.
- **Named lists in `testplan.py`:**
  - `run dec5`: base, hops 2/4, fan-out 2/4, then p1-failrecover, p1-reliability, p1-nodestop
    (about 75 min).
  - `run dec5-extra`: scale600, p1-imbalance and the three weights tests (about 35 min).
