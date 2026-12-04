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
