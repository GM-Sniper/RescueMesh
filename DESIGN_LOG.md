# RescueMesh Design Log

## P2: Domain Types and Planner v1

### 1. Resource Match Scores

- Exact match: 1.0
- Partial match: 0.5
- No match: 0.0

### 2. Incident Age

Incident age is measured in minutes and contributes to the incident priority score.

### 3. Tie-Breaking

When resources receive equal scores, the planner selects the resource with the lowest resource ID to ensure deterministic results.

### 4. Assignment Policy

Planner v1 assigns at most one resource to each incident.

### 5. Determinism

Generators use a seed to produce repeatable outputs, and planner tie-breaking is deterministic.

### 6. Configurable Matching Workload

The planner performs deterministic incident-resource scoring for a configurable workload. The workload dimensions are controlled by `workload_incidents`, `workload_resources`, and `iterations`. The workload is generated using a fixed seed, so the same configuration produces the same workload inputs across nodes.

The extra workload is separate from the live snapshot. It adds CPU work but does not change the assignment returned for the incoming incident.

### 7. Planner Cost Benchmark

Measurements were collected using the release build with `cargo run --release -p common --example planner_benchmark`. Times are average milliseconds per planner call on the machine used for testing.

| Incidents | Resources | Iterations | Work units (N × M × I) | Average time (ms) |
|---:|---:|---:|---:|---:|
| 10 | 20 | 1 | 200 | 0.002942 |
| 50 | 50 | 1 | 2,500 | 0.025871 |
| 100 | 100 | 1 | 10,000 | 0.075175 |
| 200 | 200 | 1 | 40,000 | 0.197777 |
| 100 | 100 | 10 | 100,000 | 0.372429 |
| 300 | 300 | 1 | 90,000 | 0.533878 |
| 500 | 500 | 1 | 250,000 | 1.955595 |
| 500 | 500 | 10 | 2,500,000 | 17.585792 |
| 500 | 500 | 47 | 11,750,000 | 50.7293165 |

The measurements show increasing planning time with larger workloads. For Step C calibration, the configuration of 500 incidents, 500 resources, and 47 iterations measured an average of approximately 50.73 ms per call across two runs (48.53 ms and 52.93 ms). This is close to the target of approximately 50 ms. Actual timings depend on the machine and build environment; calibration on the demo machines is still pending.

**Benchmark limitation:** these timings include deterministic workload generation and scoring. The generated workload is used to add CPU cost; it is not a batch assignment of all generated incidents. The returned plan still concerns the original incoming incident.

### 8. Determinism and Validation

The common crate tests passed: 28 passed, 0 failed. The tests include deterministic planning and confirmation that adding the workload does not change the returned plan.

## P1: Protocol, Node, Transport, Fault Injection, Failure Detection

P1's entries are kept in their own file: [`docs/p1-design-log.md`](docs/p1-design-log.md).

## P3: Load Metric (LoadCollector)

Code: `crates/common/src/load.rs` (formula, config, `LoadReport`), `crates/node/src/load.rs` (sampling). Weights live in the `[load]` table of `config/nodes.toml`.

| Decision | Alternatives | Why |
|---|---|---|
| `load_score = 0.5 × queue + 0.3 × CPU + 0.2 × service time`, each normalized to 0-1 (queue / 10, CPU / 100 %, service / 100 ms, capped at 1) | Queue length only; CPU only | Queue length best predicts how long a new request waits. CPU catches load that the queue misses (the CPU-heavy planner, other programs on a lab machine). Service time catches a machine that is simply slower. Weights are in the config so stress tests can change them without rebuilding |
| Divide by the sum of the weights | Require weights to add up to 1 | The score stays in 0-1 even after someone edits one weight; with the default weights it changes nothing |
| Queue length is read **live** when a report is asked for; only CPU is sampled every 200 ms | Sample all three every 200 ms | With a 200 ms sample, requests arriving in the same 200 ms would all see the same scores and all go to the same node. The live counter is one atomic read, so it costs nothing |
| CPU sampled on its own OS thread | A tokio task | A busy async runtime (heavy planner) would delay a tokio task exactly when load is high. The thread keeps sampling on time |
| CPU sampled every 200 ms (never faster) | 50 ms; 1 s | sysinfo needs ≥ 200 ms between two readings to compute a correct percentage. 1 s would make the score lag a burst of requests |
| Whole-machine CPU | This process's CPU only | Another program using the machine also slows our planner down, so it should count against the node |
| Service time: EWMA with α = 0.2, starting at the first request's time | Plain average; last request only | A plain average never forgets old requests; the last request alone jumps around. α = 0.2 follows roughly the last 5 requests. Starting from the first value avoids a slow climb from 0 |
| Service time measured by P1's in-flight guard, from handler start to end | Timing only the planner call | The guard already wraps every Submit and runs even on early returns; a client feels the whole handler time, not only the planner's |
| NaN inputs count as 0 | Let NaN through | A NaN bid compares unequal to every other bid and would break the "lowest score wins" rule |
| The election winner is the node with the lowest load score, ties to the lowest node ID (modified Bully, survey Section 9) | Classic Bully (highest ID always wins); round robin; random | A fixed ID sends every request to the same node, and round robin and random ignore how busy a node is. The load score sends each request to the least busy live node. It also stops a node returning from a failure from taking everything just because of its ID |
| Round-trip time to the client is not part of the score | Include it (the survey lists it as a possible factor) | A node only learns a client's RTT once that client's request arrives, so for new clients it would be a guess. The weights are in the config, so it can be added in Phase 1 if the data shows it matters |
| The bid is measured when the request arrives (queue read live) and then fixed for that election | Use the last 1 s sample; recompute on every message | A burst of requests can make one node look idle to several of them at once; reading the queue live narrows that window. Fixing the bid once means every node compares the same number from each bidder. The experiments will show whether the load is shared fairly |

Checked: the plan's worked example (queue 4, CPU 50 %, service 20 ms) gives 0.39 in a unit test. Under artificial load (every core busy), sampled CPU rose from about 47 % to 99.7 % (`cargo test -p node -- --ignored --nocapture`). Live numbers: `RUST_LOG=info,node::load=debug cargo run -p node -- --id 1`.

**For P6 (node_metrics):** call `state.load_report()` once per second and log `queue_len`, `cpu_pct`, `service_ms`, `load_score`.


## P3: Election (Step C)

Code: `crates/node/src/election.rs`.

| Decision | Alternatives | Why |
|---|---|---|
| Tie rule confirmed by the team on Oct 30: lowest load score wins, ties go to the lowest node ID (see the load metric table above) | Ties to the highest ID; random | Every node reaches the same answer from the same bids with no extra message. Confirmed for Step C as the plan asked |
| A node still sends its bid to peers the detector suspects, but only waits for the peers it reports alive. With one node down that is 4 bid calls sent and 2 bids received per election (6 and 6 with all 3 up), not the 2 messages in the Step C plan's worked example | Send only to alive peers, so 2 calls per election | A peer suspected by mistake (a short network hiccup) still gets the bids and can still take part. The two extra calls cost no time, because nobody waits for them. Checked by `csv_row_with_a_node_down_has_two_bids_and_two_calls` |

Election on retry was already checked: `retry_after_the_winner_fails_elects_a_new_one_in_round_1` mutes the round-0 winner, and the client's retry elects a new winner in round 1 without it.


## P4: Store and Change Log

**SUPERSEDED on Oct 21** by "P4: Shared state in a distributed file system" at the end of this file. The log, `applied` map and replication path described here were removed from the code. Kept for history; the code is on branch `p4/backup-step-a-store`.

Code and usage: `crates/node/src/store.rs`, `docs/p4-changes.md`. This section holds the decisions only.

| Decision | Alternatives | Why |
|---|---|---|
| Two dedup layers: `(source_node, seq)` for log entries, `request_id` for client requests | Only one of them | They answer different questions (did I apply this entry? did I already answer this request?), so neither can replace the other |
| Order comes from `(source_node, seq)`; `timestamp_ms` is informational only | Wall-clock ordering | Machine clocks differ and nothing synchronizes them |
| `seq = applied[self] + 1`, assigned inside the write lock | Atomic counter outside the lock | Outside the lock, seq 6 could be written before 5 and leave a hole |
| `try_apply` re-checks `request_id` and that every planned resource exists and is free, inside the write lock; nothing is written on error | Hold the lock across snapshot + plan + apply | The planner runs between snapshot and apply. Holding the lock across it serializes every request, which defeats P3's load balancing. Re-checking costs only a rare retry |
| Gaps are rejected, not buffered (`Gap { expected }`) | Buffer out-of-order entries | A buffer needs a size limit, an expiry, and a rule for an entry that never comes. The caller can just `FetchLog` |
| A skipped entry (`Superseded`, `Invalid`) is still logged and still advances `applied[src]`, with a warning; state is untouched | Drop it | Otherwise the source looks like a gap forever and `entries_since` serves a log with a hole |
| No free resource: empty plan, incident logged as `Open`, plan kept in `by_request` | Reject the request; queue and re-plan | The request was processed and a retry gets the same answer. `TODO(P4)` in `try_apply`. **Superseded (Fix 1, #46):** an empty plan is no longer stored; the incident waits in the pending queue (see the row in "What changed and what stayed" below) |
| Starting resources are constants in `store.rs` (seed 42, 10 resources) | A `[resources]` table in `nodes.toml` | Avoids touching `config.rs` for now. Every node needs the same set. `TODO(P4)`: remove once clients can offer resources as log operations; make configurable only if experiments need a different resource count |
| `by_request` stores `(origin node, seq, plan)` | Plan only | Lets a later rule compare origins. Nothing depends on it yet |
| Recovery by log replay (`FetchLog`), decided in Step C | Snapshot transfer | Replay reuses the idempotent `apply_remote`. A snapshot needs a point-in-time cut that matches `applied` and a new RPC. Revisit if the log gets long, and add log trimming then |

### Invalid in-order entries (provisional; revisit in Step B, when replication calls `apply_remote`)

| Alternative | What happens | Trade-off |
|---|---|---|
| **Log, advance, warn** (chosen for now) | Entry kept in the log, `applied[src]` advances, warning | Replication keeps moving and nothing is lost. This node's state may differ from the others' until someone looks |
| **Stop and alert** | Do not advance; halt replication from that source until a person looks | Safest for consistency, but it blocks every entry behind the bad one |
| **Quarantine** | As the first option, plus a list of `(source, seq, reason)` | The entry can be reported and re-applied later. Costs the list and a way to re-apply |

The reason starts with `unsupported op` or `bad data`. `TODO(P4)` in `Store::apply_remote` points here.

### Same request_id from two origins (provisional; revisit all three before building the undo in Step B)

P3's Q4: keep the plan from the lower origin `node_id`. Step A: **first applied wins** (`Superseded`).

| Alternative | How it works | Limits |
|---|---|---|
| **Undo** | Apply as now. On a late lower-origin entry, release the loser's assignments, reset its incident, keep its log entry | Works with the current state. Needs a reversible apply, and the winner's resources may have been taken meanwhile |
| **Replay** | Rebuild the state from the log with "lowest origin per request_id counts" | Needs a clock-free canonical order of entries. We do not have one |
| **Avoid** | Wait for Coordinator confirmation before `try_apply` | Adds delay to every request, and a late Coordinator still leaves the problem |


## P4: Shared state in a distributed file system (DRAFT, for Yasmina to edit)

Code and usage: `crates/common/src/shared_state.rs`, `docs/p4-changes.md`. Replaces the section "P4: Store and Change Log" above. Status as of Oct 23: **SeaweedFS is the chosen candidate, pending the spike. The spike has run; its result changes how SeaweedFS can be used (see the last table).**

### What changed and what stayed

On Oct 21 the design changed: shared state lives in an existing distributed file system (DFS) instead of per-node stores kept equal by our own replicated log. Removed from the code: the log, the `applied` map, `entries_since`, `apply_remote`. Kept:

| Idea | Where it is now |
|---|---|
| `request_id` is the dedup key, because a client retry can land on a different node | `SharedState::commit` is create-if-absent on `request_id`; `lookup_request` reads it |
| Ordering comes from versions or counters, never from clocks | Left to the backend. The interface has no timestamps |
| The write path re-checks that every planned resource is still free, because `snapshot()` is a copy | `commit` returns `ResourceTaken` and writes nothing |
| A request with no free resource is recorded as `Open` with an empty plan | Changed by Fix 1 (#46): only an **empty** plan is queued (`pending/` + `queued/<request_id>`, nothing stored as the answer; the dispatcher serves it oldest first when a resource frees, and a retry answers "queued"). A **short** plan (fewer resources free than the severity asks for, P2 Fix 4) is committed as the final answer and never topped up later |

### Decisions

| Decision | Alternatives | Why |
|---|---|---|
| The interface is an `async` trait whose methods can fail | A synchronous, infallible trait (simplest for the in-memory store) | A DFS write is a network call and can fail. A synchronous trait now would make P1, P3 and P6 rewrite every call site later |
| `#[async_trait]` (boxed futures) | Native `async fn` in traits | Nodes hold `Arc<dyn SharedState>` so the backend is chosen at start-up. Native async fn in traits cannot be used behind `dyn` |
| `commit` returns an enum with four cases: `Committed`, `AlreadyCommitted(plan)`, `ResourceTaken`, `StateUnavailable` | `Result<Plan, Error>`; separate calls for "create" and "check" | Each case needs different caller behavior, and an enum makes the compiler force every caller to handle all four. A separate check-then-create has a gap in which two nodes both pass the check |
| `commit(request_id, incident, plan)`: the incident is a parameter | `commit(request_id, plan)` as first specified | A `Plan` holds only an incident id, and the stored state needs the incident (as `Open` when the plan is empty). Open question 1 in `docs/p4-changes.md` |
| An unknown resource is reported as `ResourceTaken` | A fifth variant for "unknown resource" | The spec had four variants and the caller's cure is the same (snapshot, plan again). Open question 2 |
| In-memory store stays behind the trait for now | Wait for the DFS backend before landing the interface | The interface unblocks P1, P2, P3 and P6 today. Each node's in-memory copy is NOT shared, so no cross-node guarantee exists until the DFS backend does |

### Report note (ready to paste)

SeaweedFS is a service we use. The consistency rules are ours: how create-if-absent is used on `request_id`, why a retry is safe (idempotency), and how a retry is answered with the stored plan. SeaweedFS stores the bytes; our code decides what a correct write is.

### DFS decision: SeaweedFS (chosen pending the spike) and the alternatives

| Alternative | Why it was ruled out |
|---|---|
| **Our own thin replication layer** with a file API | It is the replication we already had (a log and sync between nodes), plus the work of defining a file protocol. It moves the same problem rather than removing it |
| **GlusterFS, Ceph, Lustre, BeeGFS** | Linux-only or too heavy to install and run on the team's mixed lab machines. Platform support: UNVERIFIED for each, not checked in detail |
| **Windows DFS Replication** | Windows Server only, multi-master, and no atomic create-if-absent |
| **JuiceFS** | Keeps its metadata in a separate database (Redis, MySQL and similar), which centralizes the state |
| **XtreemFS** | Server runs only on Linux and Solaris. Maintenance status: UNVERIFIED |
| **etcd, ZooKeeper** | Strong atomic operations, but they are coordination stores, not file systems |
| **NFS** | One central server |
| **Syncthing** | Eventual consistency only: no atomic create |
| **Google Drive** | Central service; ruled out by Yasmina |
| **SeaweedFS** (chosen, pending the spike) | Runs as a single binary on Windows and Linux (Windows run verified on 4.48). Each filer can keep its own local metadata store (verified), so no central database is needed. Used over HTTP; nothing is mounted |

### Spike result that affects the decision (Oct 23, SeaweedFS 4.48, Windows 11, localhost)

| Finding | Evidence | Consequence |
|---|---|---|
| Plain filer HTTP `PUT` with `If-None-Match: *` does **not** create-if-absent | Second create returned 201 and overwrote the file | Cannot be used for `commit` |
| 24 concurrent creates over 3 filers all succeeded, and the filers sometimes ended up holding different winners | 0 of 8 rounds had exactly one winner; filers disagreed in 3 of 8 (4 of 8 and 6 of 8 in earlier runs) | The filers replicate metadata asynchronously, so writes to different filers are last-writer-wins |
| 3 filers with their own local stores do share metadata, with no central database | A write on one filer was readable on the others after 3 to 28 ms (median 7 ms, localhost) | Check passes, but the sharing is asynchronous |
| The **S3 gateway's** `If-None-Match: *` did give exactly one winner over two gateways on different filers | 8 of 8 scripted rounds, 11 of 11 earlier manual rounds, and 4 of 4 rounds with a filer killed | The only tested way to get create-if-absent from SeaweedFS. Why it works is UNVERIFIED (likely a shared lock among filers). **Needs Yasmina's decision**: use the S3 gateway, test the filer gRPC exclusive-create (UNVERIFIED), or reconsider |


## P6: Failure metrics (Step C)

How the report's failure numbers are measured. The scripts that compute them are in `crates/loadgen/src/bin/` (`reliability.rs`, `failover.rs`). Updated after GM-Sniper's review of PR #34: failover is the caught requests' latency, recovery uses P3's READY row. **Review: P5 (fault logs), P3 (readiness event), P1 (outcome column). The plan asks P6 to confirm these definitions, so they are open to change until reviewed.**

### Where the times come from

| Time | Source | Clock |
|---|---|---|
| Failure starts (`t_fail`) | `MUTE_START` in `logs/faults-node<N>.csv`, or `CUT_START` in `logs/faults-runner.csv` | Muted node, or the runner |
| Failure ends, node is back (`t_back`) | `MUTE_END` or `CUT_END` in the same files | Same |
| Peer suspected | First `PEER_DOWN` for node N in a live node's fault log | Live node |
| Request sent | `timestamp` in the request CSV (unix ms) | Client |
| Request done | `timestamp + latency_us` | Client |
| Node ready again (`t_ready`) | First `READY` row of node N in its fault log after `t_fail` (P3's rejoin rule, `rejoin.rs`; fault_id `startup` after a restart) | Node N |

### Definitions

| Metric | Definition | Worked example (plan) |
|---|---|---|
| **Failover time** | The latency (sent to plan) of the requests the failure **caught**, per failure: requests that (a) got a plan (outcome `committed` or `duplicate`), (b) from a node other than the failed one, (c) needed a retry (`attempts > 1`), and (d) ran while the node was down ([sent, done] overlaps [`t_fail`, `t_back`]). Reported as the median, with the count and the max. No such request = "not measured", never 0 | Request sent at the mute (10.0 s), first attempt lost, retry answered by a live node at 12.6 s: **2.6 s** (the plan's example, kept for the tests). P1's final values (`docs/p1-design-log.md`, section 13) have no 0.5 s backoff, so a winner that dies after taking a request gives about **2.1 s** (2.0 s deadline + ~25 ms pause + ~50 ms plan); GM-Sniper measured about 2 s on the retried requests |
| **Reroute time** (supporting number) | `t_answer - t_fail`: the first plan that could only have come without the failed node (sent at or after `t_fail`, or retried), from a live node, before `t_back` | A request sent just after the mute: the muted node does not bid, a live node wins after one 300 ms bid timeout. The local dry runs measured 0.3 to 0.6 s |
| **Detection time** (supporting number) | First `PEER_DOWN` for the failed node on any live node, minus `t_fail` | 11.5 - 10.0 = **1.5 s** (3 missed 500 ms heartbeats) |
| **Recovery time** | `t_ready - t_back`, per failure that ends inside the run. `t_ready` is the returning node's first `READY` row after `t_fail`: P3's rejoin rule passed (old decisions dropped, shared state reloaded, a peer heard). A cut node is restarted by the runner and writes `READY` with fault_id `startup`. If `READY` comes before `CUT_END` (the runner logs `CUT_END` only once the node accepts connections), recovery is 0, never negative | Back at 18.4 s (10.0 s + 8.4 s), ready at 20.1 s: 20.1 - 18.4 = **1.7 s** |
| **Reliability %** | Requests that ended with a plan (outcome `committed` or `duplicate`) ÷ all requests sent, × 100. Given per run and per scenario (no failure, node down, network cut) | 9,962 of 10,000 = **99.62%** |
| **Lost requests** | Requests that ended with no plan (outcome `failed`): all requests minus those with a plan. Each one is listed with its request_id, send time, attempts and last status, and is put in one of the three failure cases (below) | 10,000 - 9,962 = **38**, each explained |

### Which failure case a lost request was

The three cases are the ones the client handles (`crates/client/src/lib.rs`). The CSV does not say which node held a request, so the case comes from when the request ran ([sent, done]) and how it failed:

| The request ran during | Last status | Case |
|---|---|---|
| A network cut (`CUT_START`..`CUT_END`) | any | Network cut |
| A mute (`MUTE_START`..`MUTE_END`) | any | Winner died after taking the request |
| No failure window | `timeout` | Slow request |
| Anything else | | **Unexplained**: checked by hand in the node logs, and reported as such |

### Decisions

| Decision | Alternatives | Why |
|---|---|---|
| Failover is the latency of the requests the failure caught (retried, answered by a live node), median per failure | The first answer that could not have used the failed node (the first version); the moment the node is suspected | GM-Sniper's review of PR #34: the plan's 2.6 s example is a request caught by the failure, which needs a retry. The first answer without the failed node is usually a NEW request, which only waits one 300 ms bid timeout, so it measured 0.3 to 0.6 s and hid the 2 s a caught request really waits. That number stays as "reroute", a second line. The median, not the first or the worst, because many requests are caught at once under load |
| A failure with no qualifying answer before `t_back` is "not measured", never 0 or the full mute length | Report 0; report the mute length | Either number would be made up. With multicast, live nodes may answer quickly, so a short failover is a real result, but a missing one must look missing |
| Recovery ends at P3's `READY` row | The first election the node wins after `t_back` (the first version's stand-in); `PEER_UP` | The stand-in measured 0.00 s: a returning node has a load score of 0, so it won its first election at once, before it was really ready. `PEER_UP` only shows the node is alive, not that it reloaded the state. `READY` is written exactly when the rejoin rule passes |
| `duplicate` counts as reliable | Count only `committed` | `duplicate` means a retry found the plan already saved and the client got that plan: the request was answered exactly once. Not counting it would punish the retry that makes the system fault tolerant. "Committed" in the plan's example is read as "ended with a plan" |
| A plan with no resource (`assigned = false`, all resources taken) counts as reliable, and is reported separately | Count it as lost | The system answered correctly; it just had nothing free. Lost means no answer at all. Mixing the two would hide failures behind resource shortage, or the reverse |
| One CSV row per request_id; a retry is not a second request | Count every attempt | Reliability is about what the user of the system sees: did their request get a plan. `attempts` keeps the retry count for the failover numbers |
| A request belongs to a failure if its [sent, done] overlaps the failure window; a cut wins over a mute | Use the send time only | Already the rule in `reliability.rs` (Step B). A request sent just before a mute and stuck in it is exactly the one the mute hurt |
| Until P1's `outcome` column is merged, the scripts derive it: `status = ok` is a plan, anything else is `failed` | Wait for the column | The plan allows it (task 9: "P6 derives it from status and assigned"). The derived version cannot see `duplicate`, so it is counted as `committed`, which gives the same reliability % |

### Clocks

On one laptop every time comes from the same clock. On the lab machines they do not: failover mixes the node's clock (`t_fail`) with the client's (`done`), and recovery mixes two nodes' clocks. Every failover and recovery time is then off by up to the clock difference between those machines. P1's lab notes list clock sync as a to-do; the lab runs record each machine's offset (for example `w32tm /stripchart` on Windows) so the report can give it as the error bar. Latency and reliability % use one clock each and are not affected.

## P5: Shared-state backend (Step C, Oct 31)

Code: `crates/node/src/s3_store.rs` (backend), `gated_store.rs` (mute cuts state access), `mute.rs`, `[shared_state]` in `crates/common/src/config.rs`. Change notes: `docs/p5-changes.md`, Oct 31. Answers P4's open question 5 above.

### Decision: SeaweedFS through its S3 gateway

| Decision | Alternatives | Why |
|---|---|---|
| Shared state lives in SeaweedFS, reached through its **S3 gateway** over plain HTTP | Filer HTTP API; filer gRPC `o_excl`; in-memory store per node (fallback) | The filer HTTP API has no create-if-absent (P4's spike). gRPC `o_excl` is untested and needs SeaweedFS's proto files. The in-memory fallback shares nothing between nodes: a client retry on another node would not find the first plan, and "every node reads the same state" could not pass. The S3 gateway gave exactly one winner in every round tested (P4: 8 of 8 over two gateways; P5: 10 of 10 rounds of 24 racing creates) |
| One gateway per machine; each node uses `http://127.0.0.1:8333` | All nodes use one gateway | One gateway would be a single point of failure. A node whose own gateway is down gets `StateUnavailable` and the client retries elsewhere, which matches a node failure |
| No auth on the gateway, plain `reqwest` HTTP, no AWS SDK | AWS SDK with signed requests | Lab network only. Saves a large dependency and a credentials setup on 3 machines. Note: if `AWS_ACCESS_KEY_ID` is set in the gateway's environment, SeaweedFS turns auth on and every call gets 403 |
| `incidents` is empty in an S3 `snapshot()` | List every request record per snapshot | The planner only reads resources and assignments. Listing every request would make each request slower than the last (O(n) per request). The consistency check reads `requests/` directly |
| Per-call deadline 2.5 s, lease 10 s, config check `lease >= 4 x deadline` | 1 s deadline | Measured Oct 31: when writers race for one key the gateway's lock backs off, and losers waited up to about 1 s. At 1 s some racing commits timed out |

### The commit path

Objects: `resources/<id>` (written once, create-if-absent), `claims/<resource_id>` (a lease), `requests/<request_id>` (the commit point).

1. `requests/<id>` exists: return its plan (`AlreadyCommitted`).
2. Claim each planned resource, lowest id first (create-if-absent). An existing claim is taken over with `If-Match` (compare-and-swap, 1 of 24 racing swaps won in testing) only if it has the same `request_id` (an earlier attempt of this request, so a client retry does not wait) or it has expired and its request never committed with that resource. Otherwise release ours and return `ResourceTaken`.
3. Create `requests/<id>`. Won: mark the claims `confirmed`. Lost to another node: release the claims its plan does not use, confirm the rest, return its plan.

**D-13: commit vs takeover arbitrated by a per-attempt decision record; no timing assumption.** (Nov 30, P4: `decisions/<request_id>/<attempt_id>` is the commit point; replaces the half-lease row below; details in docs/p4-f4-check.md.)

| Decision | Alternatives | Why |
|---|---|---|
| Claims are leases with an expiry | Claims without expiry; rollback only | A node muted between steps 2 and 3 cannot roll back. Without expiry its resources would be held forever |
| The commit gives up if half the lease passed before step 3 | No check | Otherwise a claim could expire under a slow commit and another node could take the resource: two assignments |
| Expiry uses wall clocks (claimer's `expires_at_ms`, reader's clock) | No clocks | Expiry needs time. Safe while the clock offset between machines (P1 measures it, Step D) is far below 10 s. The only place a wall clock decides anything; stated as a limit in the report |
| `If-Match` on release | Plain DELETE | A plain DELETE could remove another node's newer claim |
| Muted node: every state call returns `StateUnavailable` at once (`MuteGatedStore`) | Wait until the mute ends | Waiting would commit a plan made from a snapshot up to 20 s old. Failing behaves like a crash |

**D-08: peer copies of committed records, Bayou-style sync; the store stays the referee and the fallback.** (Nov 30, P4: each node keeps an in-memory copy of committed plans and resolutions, numbered (origin, incarnation, seq) with the incarnation claimed by create-if-absent on `incarnations/<node_id>/<n>`; pushed after the store says `Committed`, gaps repaired with `SyncSince`, refilled from the first peer to answer on rejoin, else from the store after 2 s; lookups read through to the store on a miss. Claims stay store-only. S3 backend only. Code `crates/node/src/peer_sync.rs`; hooks and results in docs/p4-peer-sync.md.)
**D-08c: records a node loads from the store sync like any other.** (Dec 1, P4: the loader numbers them as its own, `(self, incarnation, 1..N)` in key order; the lowest id loads and the others wait for its READY copy (`SyncSinceReply.copy_state`): at most 5 s while it is STARTING, and while it is LOADING only as long as `load_progress` moves; then they load themselves; a second number for a key already held is recorded, not stored (contents differ: conflict and store re-read); closed streams of dead incarnations leave the vector once every node holds them whole, records kept (`IncarnationFloor`); the hash covers every record. Details and tests in docs/p4-peer-sync.md.)

### Evidence (Oct 31, localhost, SeaweedFS 4.48 on Linux, one gateway)

| Check | Result |
|---|---|
| Commit race: 3 stores commit the same request_id, 100 rounds | Exactly 1 `Committed` every round (run 3 times) |
| Resource race: 3 requests want the same resource, 5 resources | Exactly 1 winner per resource, 2 `ResourceTaken` |
| Abandoned claim (node died between claim and commit) | Blocks the resource until the lease ends, then it is free |
| Client retry of the same request on another node | Reuses its own claim at once |
| End to end: 3 nodes, 1,000 requests at 50/s, one node muted 8 s mid-run (twice: node 2, then node 1) | 1,000 ok, 0 timeout, 0 error. 1,000 records for 1,000 request_ids, no resource in two plans, all claims confirmed. Detection 1.32 s after the mute |

Not yet tested: two gateways on different machines under load (P4's spike tested two gateways, without load), a filer crash during a commit, and timing on the real network.

### Operations notes

- **Reset between runs = DELETE the bucket** (`curl -X DELETE http://127.0.0.1:8333/rescuemesh`), not a new bucket name. Each bucket gets its own volumes, and after a handful of buckets the volume server returned HTTP 500 "No writable volumes".
- Start `weed` with `-volume.max` raised (or `-master.volumeSizeLimitMB` lowered) on machines with small disks.

## P3: Rejoin readiness rule (Step C)

Code: `crates/node/src/rejoin.rs`, called by the mute hook in `service.rs` when a mute ends, and by `main.rs` when the node starts.

| Decision | Alternatives | Why |
|---|---|---|
| A node is not ready from the start of a mute until it has (1) dropped its election decisions from before the mute, (2) read the shared state once, (3) heard a heartbeat from at least one peer since waking. Only then do its bids carry `ready = true` | Ready as soon as the mute ends; a fixed wait (the plan's fallback: 3 s) | After a mute the node's load score is 0, so it would win every election at once with stale decisions and no proof it can reach the state or its peers. The three checks are the ones in Yasmina's placeholder (PR #30), so they test exactly what the node needs, and usually pass in well under a fixed 3 s |
| A not-ready node still answers bid calls, with `ready = false` | Stay silent until ready | It counts as answered, so peers do not wait the full bid timeout for it, but it cannot win (already in the election rule) |
| The reload is one successful `store.reload()` (P5, #33) | Read the state with `snapshot()` | `reload()` is the call P5 made for this rule, so a backend can do more there later. Today it is a `snapshot()`: nodes keep no copy of the state, so the read only proves the state is reachable. While muted, the gated store fails it at once. The rule retries every 50 ms while it fails |
| A freshly started node runs the same rule (fault log `READY` row with fault_id `startup`) | Start ready | A node restarted after a power-off has missed the same things as a muted one (Ramy's review, lab test B). Side effect: a node started alone stays not ready until a second node runs. Tests build nodes ready, so only the real binary does this |
| Dropped in-flight work = the election table is cleared | Keep old decisions | A request we had won may have been re-elected without us. A cleared table makes a client retry run a fresh election. Requests held at the mute gate are already dropped by the gate |
| The node writes a `READY` row to the fault log when the rule passes | Log only to the console | P6 measures recovery time as `READY` time minus `MUTE_END` time, on the same node, so no clock offset between machines |
| A node with no peers is ready once it can read the state | Wait for a heartbeat forever | Nobody could ever send it one. Only happens in single-node tests |

Expected recovery time: up to one heartbeat interval (500 ms) plus one state read. Measured on the real machines in Step D.

### P2 Fix 4 — Multiple resources per incident

The planner now selects resources based on incident severity:
- Severity 1–3: 1 resource.
- Severity 4–7: 2 resources.
- Severity 8–10: 3 resources.

Resources are sorted by assignment score in descending order, with ties broken by ascending resource ID. The planner selects up to the requested number of free resources. If fewer resources are available, it selects all available resources; if none are available, it returns an empty assignment list.

## P5: Fault injector uses the election (Phase 1 Fix 3, Nov 20)

Code: `crates/node/src/fault_round.rs`; hooks in `election.rs` (`bid_for`, `on_peer_bid`), `state.rs` (`faults`), `service.rs` (no Submit for a fault round). Replaces the coordinator rule of `docs/p5-auto-injector-design.md` (Step B).

| Decision | Alternatives | Why |
|---|---|---|
| The victim is elected with P3's election (design doc Section 7): election ID `fault-<round>`, each node bids a seeded score from `(seed, round, node_id)`, lowest wins, ties to the lowest ID | Keep the coordinator rule (lowest alive ID picks the victim) | The spec says the servers "elect" the machine to silence. The coordinator rule made node 1 decide every fault; now no node is special, and it reuses the election instead of a second mechanism |
| A fault happens only if all three bid and all are ready; otherwise the round is skipped and tried again after a new gap, as the next attempt of the same election | Inject with two bids | A missing or not-ready bid means a node is down or still recovering: silencing another would leave one node serving |
| The winner silences itself through `handle_inject_fault`; nobody sends a FaultCommand | The winner is told by a peer | Every node holding the same three bids picks the same winner, so the winner already knows. One less message that can be lost |
| Round numbers stay in step: a node that sees a bid for a newer round joins it; a victim does not mute if a newer round has started, and answers "not ready" to newer-round bids while it is about to mute | Trust that rounds never drift | Rounds can drift when one node misses a bid the others got. This keeps "never two silent at once" in that case too |
| Unchanged: seeded gap 10-30 s and duration 2-20 s, `busy_until`, the gap restarts when anyone is down, same seed = same sequence | | Same safety rules as before; tests kept and updated (12 tests, incl. 3 real nodes never two silent at once) |

Fault rounds appear in `logs/elections-node*.csv` with `request_id = fault-<round>` and the three seeded scores in `bids`. P6: filter them out of request-election statistics (`request_id` starting with `fault-`).

## P6: Counting "met" requests and leaving out fault rounds (Phase 1 Fixes 1 and 3, Nov 30)

Fix 1: a request now counts as **met** only when it ends with a resource, at once or later from P1's pending queue. loadgen writes a queued request's row when its follow-up ends, with two new CSV columns: `final` (assigned, assigned_later, gave_up, queued or none) and `queue_wait_ms`. `stats` reports met requests, the queue wait (mean / p50 / p95 / max), and time to a resource and throughput of met requests only. Older CSVs still read (met = ok with a resource). Fix 3: `elections` leaves out the injector's `fault-<round>` elections.

## P3: Notes mailbox and offline behaviour (Phase 2, Nov 30)

Code: `crates/client/src/offline/`. Policy: `docs/p3-offline-policy.md`. Delivery of notes (send, receive, duplicates, acks) is P1's `presence.rs`; P3's `Offline` is the `NoteHandler` it calls. Cloud-side note rules stay in P1's directory rules and P4's storage.

| Decision | Alternatives | Why |
|---|---|---|
| Notes are handled right after Register, before anything else: RETURN_RESOURCE from the owner drops the lease copy; NEED_RESOURCE becomes an incoming request only if the client still owns the resource; every handled note is acked | Replay notes in order as history | The Contract says notes are about the current state; a stale request must not act |
| The borrower keeps its own lease copy with a local timer started when the grant arrives, and may not use it after the timer ends, online or not | Trust the owner's expiry time | The owner's clock is not the borrower's; a local timer makes clock skew irrelevant |
| Actions taken while disconnected go into a local log, each speculative, at most 50, obsolete after 120 s or when a newer lease of the same resource replaces it | Block all actions while offline | Best effort: the client keeps working on what it holds and owns the risk openly |
| On reconnect, each logged action is KEPT, DROPPED or IN_RECONCILIATION against the owner's answer; a silent owner leaves it pending | Accept offline actions silently | The spec's conflicting-claim case must be visible, not hidden |

## P6: Planner load in the lab (#102, Dec 3)

The spec asks the cloud's planning to be real computational work. Until now `config/nodes.lab.toml` had no `[planner]` section, so the lab used P2's default of 10 incidents x 20 resources x 1 pass: about 0.003 ms per plan, nothing a load score or a client could notice.

**Measurement** (`cargo run --release -p common --example planner_load`, release build, one laptop, the 3 local nodes stopped; two runs, each case called for about 1 s):

| Incidents | Resources | Iterations | Work units | Mean ms (run 1 / run 2) | p95 ms (run 1 / run 2) |
|---:|---:|---:|---:|---:|---:|
| 10 | 20 | 1 | 200 | 0.003 / 0.003 | 0.005 / 0.005 |
| 10 | 20 | 1,000 | 200,000 | 0.67 / 0.67 | 1.0 / 1.1 |
| 10 | 20 | 3,000 | 600,000 | 2.2 / 1.8 | 3.7 / 2.7 |
| 10 | 20 | 5,000 | 1,000,000 | 7.8 / 8.4 | 9.0 / 10.6 |
| 10 | 20 | 10,000 | 2,000,000 | 15.6 / 17.2 | 17.7 / 23.4 |
| 10 | 20 | 30,000 | 6,000,000 | 46.5 / 53.3 | 50.0 / 65.1 |

| Decision | Alternatives | Why |
|---|---|---|
| `[planner]` in the lab config: 10 x 20 x **3000** passes, about 2 ms per plan | Keep 1 pass; P2's Step C calibration (500 x 500 x 47, about 50 ms) | 1 pass is no load at all. At 50 ms a plan, 300 clients (about 30 incidents a second, and a resend every second for each queued one) would keep a node's planner busy most of the time, so the Phase 2 numbers would measure a saturated planner, not the client workflow. 2 ms is about 600 times the default and shows in the service time, and the nodes stay well under capacity |
| Keep the 10 x 20 shape and change only the passes | A bigger shape | `--planner-iterations` (the loaded-node test) replaces only the passes. With the same shape, the loaded node's 30000 stays exactly 10 times the others' work |
| The loaded-node test keeps `--planner-iterations 30000` | A new value | About 50 ms against 2 ms: the loaded node is clearly heavier, as Phase 1 scenario 2 needs. (The old note said 30000 was about 10 ms: on this laptop it is about 50 ms.) |

Times depend on the machine: run the example once on a lab PC (under a minute) and note its numbers next to these. The extra work does not change the plan (P2, section 6 above), so the results stay comparable with the default.

