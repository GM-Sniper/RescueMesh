# RescueMesh: Phase 1 summary

State of `origin/main` at `2c2f707` (Nov 30, 2026). This describes what the code does. Where a comment or doc says something else, that is called out. **Guess** marks anything not confirmed in code.

## What it is

RescueMesh is a cloud of 3 equal Rust nodes (tokio, tonic/gRPC, prost; the proto is compiled with `protox`, so protoc is not needed) plus clients that report campus incidents. A client sends every request to all 3 nodes at once. The nodes elect one of themselves by load score to run a deterministic planner that assigns resources. The winner commits the plan to shared state (SeaweedFS through its S3 gateway, or an in-memory per-node fallback) with create-if-absent on `request_id`, and replies. Losers reply "no plan, winner is N". Faults are injected by muting a node for up to 20 s. Peers notice through their own heartbeats, the client retries with the same `request_id`, and a muted node rejoins only after a readiness rule passes. Phase 2 has started on the wire format (proto v4 adds `Directory` and `Peer` services). On `main` neither service is served yet.

## Build and run

```bash
cargo build --release                       # whole workspace
cargo run -p node -- --id 1                 # one per node: --id 1/2/3
cargo run -p client -- --count 5 --seed 1   # demo client: multicast, then a duplicate test, then resolve
cargo run -p loadgen -- --clients 10 --requests 1000 --rate 100
cargo run -p injector -- --node 2 --duration 10s
cargo run --release -p loadgen --bin experiment -- experiments/fail-recover-local.toml
```

**Node flags** ([crates/node/src/main.rs](crates/node/src/main.rs), `Args`):
- `--id` (required).
- `--config` (default `config/nodes.toml`).
- `--run-id`: written in every CSV row. Default `run-<unix secs>`.
- `--planner-iterations`: replaces `[planner] iterations` on this node only. This is the CPU-load knob (see Planner).
- `--resource-count`: default 10. It must be the same on every node, and with S3 only an empty bucket picks up a change.

**Config files:**
- [config/nodes.toml](config/nodes.toml): localhost, ports 50051-50053.
- [config/nodes.lab.toml](config/nodes.lab.toml): the addresses are `REPLACE-ME:50051`, so a node refuses to start until real IPs are filled in.

**Config sections** (all optional except `[[nodes]]`; parsed in [crates/common/src/config.rs](crates/common/src/config.rs)):
- `[timing]`: heartbeat 500 ms, suspect after 1500 ms, rpc deadline 1000 ms, connect timeout 500 ms.
- `[weights]`: 0.6 / 0.4 / 0.7 / 0.3.
- `[load]`: weights 0.5 / 0.3 / 0.2, `queue_max` 10, `service_cap_ms` 100.
- `[planner]`: `workload_incidents` 10, `workload_resources` 20, `iterations` 1.
- `[faults]`: the automatic injector, off by default.
- `[shared_state]`: `backend = "memory"` (the default) or `"s3"`, plus `endpoint` (default `http://127.0.0.1:8333`), `bucket` (`rescuemesh`), `lease_ms` (10000) and `request_timeout_ms` (2500).

**Env vars:**
- `RUST_LOG`: log level; `debug` shows heartbeats.
- `RESCUEMESH_S3`: only used by the ignored S3 integration tests ([s3_store.rs:1118](crates/node/src/s3_store.rs#L1118)).
- SeaweedFS script: `WEED_BIN`, `SEAWEED_DIR`, `S3_BIND`. `AWS_*` must be unset, or the gateway turns on auth and every call gets 403.

**Client and loadgen flags:**
- Client ([crates/client/src/main.rs](crates/client/src/main.rs)): `--config`, `--target N` or `--node addr` (single node, one try), `--count`, `--seed`, `--no-resolve`, `--resolve-only`.
- Loadgen ([crates/loadgen/src/main.rs](crates/loadgen/src/main.rs)) adds `--clients`, `--requests`, `--rate`, `--attempts` (default 3), `--attempt-timeout-ms` (default 2000), `--stages 1,2,4,8`, `--stage-secs`, `--run-id`, and a resolve-after-delay option.

**Lab bring-up:**
- [docs/lab-bringup.md](docs/lab-bringup.md): SeaweedFS on each PC, then `sed backend = "s3"`, then the nodes, then a smoke test.
- [demo/server.py](demo/server.py): a Python control panel on port 8090 that drives 6 lab PCs over SSH. Demo tooling only.

## Repo layout

| Path | Owns |
|---|---|
| [proto/rescuemesh.proto](proto/rescuemesh.proto) | Wire protocol v4 (`Node`, `Directory`, `Peer` services) |
| `crates/common` | Generated proto (`common::pb`, [build.rs](crates/common/build.rs)), domain types, conversions, planner, config, generators, load-score formula, `SharedState` trait |
| `common/src/domain.rs` | `Zone` (5x5, Manhattan), `Category`, `ResourceType::match_score`, `Incident`, `Resource`, `Assignment`, `Plan`, `Snapshot`, `Weights` |
| `common/src/conversions.rs` | pb ↔ domain conversions; `*_from_pb` rejects bad enums and zones |
| `common/src/planner.rs` | Pure planner + synthetic CPU workload |
| `common/src/shared_state.rs` | `SharedState` trait, `CommitOutcome`, `PendingIncident` |
| `common/src/load.rs` | `[load]` config and the `load_score` formula |
| `common/src/generators.rs` | Seeded incident/resource generators (resources: seed 42) |
| `crates/node` | The cloud node binary |
| `node/src/service.rs` | gRPC handlers; `handle_submit`, `handle_resolve`, `handle_inject_fault`, `start_or_join` |
| `node/src/election.rs` | `pick_winner`, `ElectionTable`, `elect`/`run_election`, bid and announce handlers |
| `node/src/broadcast.rs` | Parallel call to all peers with one deadline, one retry on fast `Unavailable` |
| `node/src/heartbeat.rs`, `failure_detector.rs` | Per-peer heartbeat senders, 100 ms ticker, pure detector |
| `node/src/mute.rs`, `gated_store.rs` | Mute switch; store wrapper that fails every call while muted |
| `node/src/rejoin.rs` | Readiness rule after mute or startup |
| `node/src/fault_round.rs` | Automatic injector (victim picked by election `fault-<round>`) |
| `node/src/store.rs` | `InMemoryStore` (per-node, nothing shared) and the default resources |
| `node/src/s3_store.rs` | `S3Store`: SeaweedFS S3 backend, claims/leases, sweeper |
| `node/src/dispatch.rs` | Pending-queue server: every 1 s, assign queued incidents oldest-first |
| `node/src/load.rs`, `node_metrics.rs` | CPU sampler / load collector; 1 Hz metrics CSV |
| `node/src/{request,election,fault}_log.rs` | CSV logs |
| `node/src/activity.rs` | One INFO summary line every 5 s |
| `node/src/peers.rs` | One lazy tonic channel per peer |
| `crates/client` | `ClientMiddleware` (multicast + retry) in `lib.rs`; demo `main.rs`; `bin/mock_server.rs`; `peer/` = Phase 2 peer-transport building blocks (no listener on main) |
| `crates/injector` | Manual fault CLI: one `FaultCommand` to one node |
| `crates/loadgen` | Load generator + analysis bins: `stats`, `elections`, `reliability`, `failover`, `experiment` |
| `experiments/*.toml` | Experiment-runner configs (fixed, ramp, loaded-node, reliability, fail-recover; local and lab) |
| `scripts/` | `lab-seaweedfs.sh` (SeaweedFS per PC), `lab-client.sh`, `check-bucket.py` (state vs client CSV), `s3-readback.py` |
| `spike/seaweedfs/` | Oct 23 spike: local 3-master cluster, `run_checks.py` create-if-absent race checks |
| `demo/` | Python demo panel + static page |
| `docs/`, `DESIGN_LOG.md` | Per-person change notes, design log, lab runbooks |

## Protocol (`proto/rescuemesh.proto`, package `rescuemesh.v1`)

### `service Node`: used in Phase 1

| RPC | Caller | Purpose |
|---|---|---|
| `Heartbeat(HeartbeatRequest{from_node, seq}) → HeartbeatReply{node_id, seq}` | `heartbeat::send_loop`, every node → each peer every 500 ms | Liveness. Both the reply and the incoming request count as "heard from" |
| `Submit(SubmitRequest) → SubmitReply` | `ClientMiddleware::send_to_all` (client/loadgen) | Report an incident or resolve one |
| `InjectFault(FaultCommand) → FaultAck` | `injector` CLI. The auto injector calls `handle_inject_fault` locally, not over gRPC | Mute this node for `duration_ms` (at most 20 s) |
| `ExchangeBid(BidRequest{bid, request}) → Bid` | `election::run_election` via `broadcast_until` | Swap bids. Carries the full request so a peer that missed the client's copy can still plan |
| `AnnounceWinner(Coordinator) → CoordinatorAck` | `election::announce_winner`, in the background after a win | Detect split decisions |

Key messages:
```proto
message SubmitRequest { string request_id = 1; oneof kind { Incident incident = 2; ResolveIncident resolve = 3; } }
message SubmitReply   { string request_id = 1; uint32 executor_node = 2; Plan plan = 3; bool duplicate = 4; }
message Bid           { string request_id = 1; uint32 node_id = 2; double load_score = 3; uint32 round = 4; bool ready = 5; }
message FaultCommand  { string fault_id = 1; uint32 target_node = 2; uint64 duration_ms = 3; uint32 issuer_node = 4; uint64 term = 5; }
message Plan          { uint64 incident_id = 1; double priority = 2; repeated Assignment assignments = 3; } // comment says "v1: at most one": stale, planner now gives up to 3
```

Domain messages: `Incident`, `Resource` (v4 added `owner`, `lease_duration_ms`), `Assignment` (v4 added `created_at_ms`, `expires_at_ms`) and `Zone`. The v4 fields are always sent as 0 ([conversions.rs](crates/common/src/conversions.rs) `resource_to_pb`, `assignment_to_pb`), because the domain types do not have them yet. `FaultCommand.term` is unused ("to be used later").

### `service Directory` and `service Peer`: proto v4, not served on `main`

`main.rs` only adds `NodeServer`. There is no `DirectoryServer` or `PeerServer` anywhere on `main`. See **Directory service (P4)** and **Unmerged branches** for where they live.

## End-to-end request flow (as built)

1. **Client multicast** ([client/src/lib.rs](crates/client/src/lib.rs) `submit_with_id`): a UUID v4 `request_id` is sent to all 3 nodes in parallel with one 2 s deadline per attempt. The first reply that has a `plan` wins. Replies without a plan are counted as `no_plan_replies`, and later plans are counted as `late_plans`.
2. **Node entry** (`service.rs` `submit`): the mute gate runs, then `start_or_join` runs the work in its own task, keyed by `request_id` in `state.in_progress`. A retry, or a peer's bid for the same id, waits for the same task instead of planning twice. The task outlives the client's call.
3. **`handle_submit`**:
   1. Empty `request_id` → `InvalidArgument`.
   2. `store.lookup_request`. A stored plan → reply `duplicate = true`.
   3. `incident_from_pb` checks the incident.
   4. Election.
   5. Up to 3 tries of snapshot → plan → commit.
4. **Bids** (`election::run_election`): each node fixes its own bid once per request and round (`ElectionTable::my_bid`). The score is `load_score` = (0.5·queue + 0.3·CPU + 0.2·service-time), each normalized to 0-1. The node sends `ExchangeBid` to all peers and waits at most `BID_TIMEOUT` = 300 ms (a hardcoded const), but only for peers the detector reports alive. A missing bid means that node is out. The peer's handler records the bid and replies with its own. If the bid was its first sight of the request, or it moved the peer to a newer round, the peer also calls `start_or_join` ([service.rs](crates/node/src/service.rs) `exchange_bid`). In practice every node runs `handle_submit` for every request.
5. **Election rule** ([election.rs](crates/node/src/election.rs)): every node holding the same bids picks the same winner. Bids with `ready = false` are skipped; if no bid is ready, the result is `None`, the node returns `Unavailable`, and the client retries.
   ```rust
   pub fn pick_winner(bids: &[Bid]) -> Option<NodeId> {
       bids.iter().filter(|b| b.ready).min_by(|a, b| compare(a, b)).map(|b| b.node_id)
   }
   fn compare(a: &Bid, b: &Bid) -> Ordering {
       a.load_score.total_cmp(&b.load_score).then(a.node_id.cmp(&b.node_id))  // tie → lowest node_id
   }
   ```
   - **Retry of a decided request** (`elect`): if the remembered winner is this node or still alive, that winner stands. If it is suspected, `start_next_round` runs (round + 1, fresh bids), and peers follow a higher round through `join_round`.
   - **Split decisions**: `AnnounceWinner` counts them and sets `stepped_aside` if a lower node id also announced. **Nothing reads `stepped_aside`** (grep shows only the table and its tests), so a node that "steps aside" still plans and commits. Create-if-absent makes this safe: the second committer gets `AlreadyCommitted`.
6. **Loser**: replies `SubmitReply{executor_node: winner, plan: None}`.
7. **Winner**:
   1. Announces in the background.
   2. Takes a `snapshot()`.
   3. Runs the planner in `spawn_blocking`.
   4. Calls `commit(request_id, incident, plan)` and acts on the outcome:

   | Outcome | What happens |
   |---|---|
   | `Committed` | Reply with the plan, `duplicate = false` |
   | `AlreadyCommitted(p)` | Reply with the stored plan, `duplicate = true` |
   | `ResourceTaken` | Plan again, up to `MAX_PLAN_ATTEMPTS` = 3 tries, then `Aborted` |
   | `Pending` | No free resource: reply with the empty plan, and the incident joins the queue |
   | `IncidentResolved` | `FailedPrecondition` |
   | `StateUnavailable` | `Unavailable` |
8. **Pending queue** ([dispatch.rs](crates/node/src/dispatch.rs)): every node, every 1 s, takes the oldest 20 queued incidents. It drops expired ones (`ttl_secs`, counted from `since_ms`) and ones that already have a plan, then plans and commits under the client's original `request_id`. It stops at the first incident that still finds nothing free. A client asking again with the same id finds that plan.
9. **Resolve** (`Submit` with `ResolveIncident`): no election. Any node runs `store.resolve`, which records the resolve request_id and a `resolved/<incident>` marker and releases the incident's claims. It replies `plan: None`. The client side is `ClientMiddleware::resolve`.
10. **Duplicate/retry handling via `request_id`** has four layers:
    1. The per-node `in_progress` join.
    2. `lookup_request` before the election.
    3. Create-if-absent in `commit`.
    4. The client keeps only the first plan.

    With `backend = "memory"` (the **default**), layers 2 and 3 only work within one node. A retry won by a different node gets a second, independent plan on that node's private copy.

## Failure handling (as built)

- **Heartbeats** ([heartbeat.rs](crates/node/src/heartbeat.rs)): one task per peer sends every `heartbeat_interval_ms` (500). Each call is its own task with a 1000 ms deadline. The reply must have the right `node_id` and `seq`.
- **Suspicion** ([failure_detector.rs](crates/node/src/failure_detector.rs)): a peer is suspected after `suspect_after_ms` = 1500 ms of silence (3 missed beats). The ticker checks every 100 ms. Peers start as Alive. There is no phi-accrual or adaptive timeout. Events go to the fault CSV as `PEER_DOWN` and `PEER_UP`.
- **Mute** (`handle_inject_fault`, [mute.rs](crates/node/src/mute.rs)): a command is refused if `target_node != id`, the duration is 0, or it is over 20 s. When accepted, the node sets `ready = false` and stores `muted_until`. While muted:
  - incoming RPCs are held until the mute ends and then dropped with `Unavailable`;
  - outgoing calls are suppressed (`peer_for_sending` returns `None`);
  - every store call fails at once ([gated_store.rs](crates/node/src/gated_store.rs)).

  The ack is still sent. A muted node ignores new fault orders.
- **Automatic injector** ([fault_round.rs](crates/node/src/fault_round.rs), `[faults] enabled = true`):
  - Runs only while all 3 nodes are alive and ready.
  - Waits a seeded random gap of 10-30 s, then runs an election `fault-<round>` with seeded scores.
  - The winner mutes itself for a seeded 2-20 s.
- **Client deadlines** ([client/src/lib.rs](crates/client/src/lib.rs)): `RetryPolicy::default()` is 3 attempts of 2 s each.
  - Before each retry the client pauses a random 0-50 ms.
  - When an attempt gets no plan, the client waits out its full deadline before retrying.
  - When the winner answers `Aborted` (contention), the client does quick retries instead: up to `MAX_QUICK_RETRIES` = 8, with backoff growing from 25-50 ms to 400-800 ms. These do not use up attempts.
  - Single-node mode uses `DEFAULT_TIMEOUT` = 5 s and one try.
- **Node-to-node**: `broadcast` retries once, only after a fast `Unavailable`, and only within the deadline.
- **Rejoin** ([rejoin.rs](crates/node/src/rejoin.rs)), run after every mute and at **startup**:
  1. Clear the `ElectionTable`.
  2. Loop on `store.reload()` until it succeeds. For S3 this re-reads the resource definitions and a snapshot.
  3. Wait until any peer has been heard since waking.

  Then `ready = true`, and a `READY` row goes to the fault CSV. The detector is reset on unmute. "Convergence" is not a separate step: nodes keep no state copy and read the store per request. Consequences:
  - A node started alone stays not-ready, so no bid is ready and every submit to it returns `Unavailable` until a peer comes up.
  - With the memory backend, a restarted node has lost all of its state.

## Shared state (as built)

- **Backend choice**: `[shared_state] backend`. The default in both checked-in configs is **`memory`**, which is `InMemoryStore` ([store.rs](crates/node/src/store.rs)): one `RwLock` per node, **nothing shared between nodes**. `s3` is `S3Store` ([s3_store.rs](crates/node/src/s3_store.rs)): SeaweedFS 4.48 accessed **through its S3 gateway over plain HTTP**. The HTTP client is `reqwest` (no TLS, no AWS SDK, no auth, `no_proxy()`); there is no FUSE mount and no filer API. Each node talks to its own PC's gateway at `127.0.0.1:8333`, with at most 128 HTTP calls in flight (`MAX_INFLIGHT_CALLS`).
- **Objects** in bucket `rescuemesh`:

  | Key | Contents |
  |---|---|
  | `resources/<id>` | Resource definition |
  | `claims/<resource_id>` | `Claim{request_id, assignment, expires_at_ms, confirmed}`: a lease |
  | `requests/<request_id>` | `RequestRecord{incident, plan}`. **Its existence is the commit** |
  | `pending/<since_ms 15-digit>-<request_id>` | Pending-queue entry |
  | `queued/<request_id>` | Marks a request already waiting |
  | `resolutions/<request_id>` | Resolve record |
  | `resolved/<incident_id>` | Resolved marker |

  The module doc table lists only the first five; `resolutions/` and `resolved/` are missing from it.
- **Conditional writes are used everywhere that matters.** All of them go through one helper:
  ```rust
  // S3Store::put (s3_store.rs)
  let req = match cond {
      Cond::IfAbsent => req.header("If-None-Match", "*"),
      Cond::IfMatch(etag) => req.header("If-Match", etag),
  };
  match resp.status() {
      StatusCode::PRECONDITION_FAILED => Ok(Put::Lost),
      s if s.is_success() => Ok(Put::Done(etag_of(&resp))),
      s => Err(unavailable(format!("PUT {key}: HTTP {s}"))),
  }
  ```
  Deletes use `If-Match: <etag>` (`try_delete_if_match`). Claims are taken over with a CAS through `If-Match` on the ETag.
- **Commit path** (`S3Store::commit`):
  1. `requests/<id>` exists → `AlreadyCommitted`.
  2. `resolved/<incident>` exists → `IncidentResolved`.
  3. Empty plan → write `pending/…`, then `queued/…`, both create-if-absent → `Pending`.
  4. Any unknown or duplicated resource → `ResourceTaken`.
  5. Claim each resource, lowest id first (`claim()`). A create-if-absent claim is tried first. If one is already there, it is reused when it is ours, taken over with `If-Match` when its lease has expired and its request never committed with it, and otherwise the resource counts as held → release the claims taken so far → `ResourceTaken`.
  6. If claiming took more than `lease/2` (5 s) → release → `Unavailable`.
  7. Check for resolve again.
  8. **`PUT requests/<id>` with `If-None-Match: *`: the commit point.** On success, confirm the claims (or release them if resolved meanwhile). On a 412, read the winner's plan, release the claims it does not use, confirm the ones it does, and return `AlreadyCommitted`.

  The in-memory store does the same checks inside one write lock.
- **`snapshot()`**:
  - S3: the resources come from a **cache filled at connect and on `reload()`**, never per request. The assignments come from **one `ListObjectsV2` of `claims/`**: each claim key becomes an `Assignment{incident_id: 0, resource_id, score: 0}`. **`incidents` is always empty.** Expired claims still count as taken until the sweeper removes them.
  - Memory: a full copy of the maps.
- **Sweeper**: an S3-only task in `main.rs`, every 5 s on every node (`sweep_claims`). It releases claims of resolved incidents, repairs claims that were committed but never confirmed, and deletes expired, uncommitted claims.
- **Clocks**: claim expiry compares the claimer's wall clock with the reader's. That is safe only if the skew is far below `lease_ms` (10 s). [docs/lab-bringup.md](docs/lab-bringup.md) step 5 asks for an offset under 0.1 s.

### SeaweedFS deployment ([scripts/lab-seaweedfs.sh](scripts/lab-seaweedfs.sh), [docs/lab-bringup.md](docs/lab-bringup.md))

Each of the 3 node PCs runs the same 4 processes, each under a bash supervisor that restarts it if it exits:

| Process | Port | Settings |
|---|---|---|
| Master | 9333 | `-peers=<all 3>`, so 3 masters in Raft that need 2 of 3. `-electionTimeout=3s`. `-volumeSizeLimitMB=256` |
| Volume server | 8080 | `-max=50` |
| Filer | 8888 | `-filerGroup=rescuemesh`, `-defaultStoreDir=$DIR/filer`: its own local embedded store on each PC, no shared metadata DB. **Guess:** with no `filer.toml`, SeaweedFS defaults to its embedded leveldb store. The filers sync metadata to each other asynchronously |
| S3 gateway | 8333 | Binds 0.0.0.0. `-filer=<own>,<other two>` |

- **Replication**: `-defaultReplication=001` on the master command line. That means one extra copy on a different server, so 2 copies of every file. The local spike in [spike/seaweedfs/start_local_cluster.sh](spike/seaweedfs/start_local_cluster.sh) uses `000`.
- **Known limits** (from the script and doc comments, not verified in code):
  - Filer-to-filer sync is not crash-safe in 4.48; entries can go missing after a power cut.
  - About 30% of objects are unreadable while one PC's SeaweedFS is down.
  - Each new bucket name costs volumes, so a reset means DELETE the bucket, never a new name per run.

## Planner ([crates/common/src/planner.rs](crates/common/src/planner.rs))

- **Inputs**: `plan_with_workload(incident, snapshot, weights, now_ms, planner_config)`.
- **Output**: `Plan{incident_id, priority, assignments}`.
- **Algorithm**: pure, with no clock, no RNG and no I/O.
  1. A resolved incident gets an empty plan.
  2. `priority = 0.6·severity + 0.4·age_minutes`, where `age_minutes` is measured from `incident.timestamp`.
  3. A resource is free if it is `available`, has `quantity > 0`, has no live `lease_expiry`, and is not in `snapshot.assignments`.
  4. Each free resource gets `score = 0.7·match_score − 0.3·manhattan_distance`, where `match_score` is 1.0, 0.5 or 0.0.
  5. Sort by score descending, ties to the lowest resource id.
  6. Keep the top **1 / 2 / 3** for severity **1-3 / 4-7 / 8-10** (merged Nov 20, `36174d8`).
- **Load knob**: there is **no `extra_work_ms`**. The knob is `[planner] iterations`, per node via `--planner-iterations`. `perform_matching_workload` scores a fixed seeded 10×20 synthetic snapshot `iterations` times and `black_box`es the result. The `main.rs` doc says 1 iteration ≈ 0.32 µs, 30 000 ≈ 10 ms and 9 000 000 ≈ 3 s. It never changes the plan.

## Metrics and experiments

Node CSVs go to `logs/` in the node's working directory. They are appended to, and the header is written once:

| File | Columns |
|---|---|
| `requests-node<N>.csv` | `run_id,node_id,request_id,event,detail,duration_us,wall_ts_us` (START / SNAPSHOT / COMMIT / END) |
| `elections-node<N>.csv` | `run_id,node_id,request_id,round,bids,winner,duration_us,waited_full_t,late_bids,split_decision,bid_calls_sent,wall_ts_us`, written 300 ms after the decision so late bids are counted |
| `faults-node<N>.csv` | `run_id,node_id,event,fault_id,peer_id,duration_ms,wall_ts_us` (MUTE_START / MUTE_END / PEER_DOWN / PEER_UP / READY) |
| `node_metrics-node<N>.csv` | `node_id,wall_ts_us,queue_len,cpu_pct,service_ms,load_score`, 1 row per second |

- **Loadgen** writes `results/<run_id>.csv` with `run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,stage,attempts,no_plan_replies,outcome`, plus `results/<run_id>.meta.txt` (flags, seed, git commit, totals).
- **Analysis** (all in `crates/loadgen/src/bin`):

  | Bin | Reports |
  |---|---|
  | `stats` | Counts, mean / p50 / p95 / p99 latency, throughput, per stage |
  | `elections` | Elections, re-elections, splits, late bids, duration percentiles, bid calls, win share per node and per time window |
  | `reliability` | ok / retried / lost % by scenario (no failure, node down, cut) |
  | `failover` | Detection, failover, reroute and recovery times; latency before, during and after each fault |
  | `experiment` | Runs one `experiments/*.toml` end to end into `results/<run_id>/` (see below) |

  In local mode, `experiment` starts the nodes, applies `mute` and `cut` faults, collects the logs and runs all of the above. A cut kills the node program and restarts it, and the runner logs it to `logs/faults-runner.csv`. Lab mode prints instructions and waits for Enter; collecting the node logs is not automated ("not done yet").
- **Other scripts**: [scripts/check-bucket.py](scripts/check-bucket.py) compares the bucket against the client CSV after a run. `results/` and `logs/` are git-ignored.

## Tests

- **Where**: unit tests sit in each module. The node tests use `tokio::test(start_paused = true)` to fake time, and the client tests spin up mock tonic servers on 127.0.0.1:0.
- **Ignored tests**: 12 in `s3_store.rs` need a live gateway, and 1 in `node/src/load.rs`.
- **How to run**: `cargo test --workspace` for everything; `RESCUEMESH_S3=http://<ip>:8333 cargo test --release -p node s3_store -- --ignored --test-threads=1` for the S3 tests. [docs/lab-bringup.md](docs/lab-bringup.md) says this ends in "7 passed", but there are now 12 ignored S3 tests.
- **Result now**: see **Test run (Nov 30)** at the end.

## Gaps and loose ends

**Stubs and unfinished work:**
- **Directory and Peer services are not served on `main`.** The proto exists. `client/src/peer/` has only building blocks: the handler trait, the reply cache, the fault switch and the log, with no listener.
- **v4 fields are always 0**: `Resource.owner`, `lease_duration_ms`, `Assignment.created_at_ms`, `expires_at_ms` (`conversions.rs`). The domain types do not have them.
- **The S3 backend caches resource definitions** from connect time, and `reload()` re-reads only the ids it already knows. Resources added later, such as Phase 2 client offers, would never be seen. The resource set is fixed by `DEFAULT_RESOURCE_SEED = 42` / `--resource-count` (`store.rs`, `TODO(P4)`).
- **`S3Store::snapshot` returns no incidents**, so planner priority can never depend on other incidents. Fine today, because the planner ignores `snapshot.incidents`.

**Dead code and stale comments:**
- **`stepped_aside` is dead**: set by the split handling, never checked before planning.
- **Stale TODO** at [election.rs:430](crates/node/src/election.rs#L430): it says a peer's bid does not start our own work, but `service.rs` `exchange_bid` already does that.
- **Stale `#[allow(dead_code)]` comments** in `main.rs`: "election: No caller yet" and "broadcast: No caller in Step A". Both are used now.
- **`shared_state.rs`**:
  - The doc still says the DFS backend comes "later".
  - The `StateUnavailable` variant's doc comment is merged into `IncidentResolved`'s.
- **[docs/p4-team-note.md](docs/p4-team-note.md)** (Oct 23) says an empty plan is a normal commit. It is not any more: it is queued (`Pending`).
- **The proto comment `Plan.assignments // v1: at most one` is wrong**: the planner gives up to 3.
- **[README.md](README.md)**: the status stops at Oct 21, and the layout lacks `injector` and `demo`.

**Hardcoded values:**
- **Constants**:
  - `BID_TIMEOUT` 300 ms (`TODO(P3)`: move it to config).
  - Dispatcher `BATCH = 20`, every 1 s.
  - Sweeper every 5 s.
  - `MAX_PLAN_ATTEMPTS = 3`.
  - `MAX_MUTE_MS = 20 000`.
  - Rejoin check every 50 ms.
  - `MAX_INFLIGHT_CALLS = 128`.
- **Addresses**:
  - Localhost ports 50051-50053.
  - S3 at `127.0.0.1:8333`.
  - SeaweedFS ports 9333, 8080, 8888, 8333 (plus 19333, 18080, 18888 gRPC).
  - Demo panel on 8090.
  - No real lab IPs are checked in.

**Behaviour that looks wrong or inconsistent:**
- **The `ElectionTable` grows without limit** (`TODO(P3)`). So does `in_progress` while requests run, which is fine.
- **Resolve reuse error is retriable**: reusing a resolve `request_id` for another incident returns `StateUnavailable`, which reaches the client as the retriable `Unavailable`. It should be a non-retriable error.
- **`request_timeout_ms` (2.5 s) is longer than the client's `attempt_timeout` (2 s)**, so one slow gateway call can outlast a client attempt. **Guess**: this adds to retries under storage stress.
- **Default `backend = "memory"`** means a local run does not demonstrate shared state at all. [docs/lab-bringup.md](docs/lab-bringup.md) "Fallback" says so.

## Recent history (last 30 commits on `main`, Nov 2-30)

- **Phase 2 start**:
  - Proto v4 with `Directory` and `Peer` (`38712ad`, Nov 21).
  - Client IDs start at 10000 (`1488d9f`).
  - P5's peer-transport building blocks (`97674e2`, PR #49, Nov 29).
- **Phase 1 fixes (Nov 20-24)**:
  - Planner assigns 1-3 resources by severity (`36174d8`, `fe6091e`, PR #43).
  - Incidents with no free resource go to a pending queue served by `dispatch.rs`, instead of storing an empty plan (`7fdb9b1`, `9d715ee`, PR #46).
  - The auto injector picks its victim through the election instead of a coordinator (`84bc4cc`, PR #44).
- **Demo (Nov 7-8)**: the Python demo panel for 6 lab PCs, power-cut and storage-repair buttons, and a faster S3 snapshot from one claims listing (`0c3cc5b`, `2191047`, `b82dd44`, `dbb80a8`).
- **Step C/D measurement (Nov 2-4)**:
  - Incident resolution and resource release (`7eab8b3`, `b96f763`).
  - SNAPSHOT and COMMIT timing rows in the request log (`ed4978f`, `94159ed`).
  - Failover metrics and lab-setup docs (`241e601`, `9e151c3`, `8ab94bd`).

## Unmerged branches

**`origin/Phase2/P1-Tasks`** (GM-Sniper, 5 commits, Nov 24-30). Adds the Directory stand-in. It touches `config/client.example.toml`, `common/src/config.rs` (+222 lines: `ClientIdentity`, `DirectoryConfig` with `registration_lease_ms` 30 min, `note_lifetime_ms` 120 s and `notes_per_client` 20, plus `FIRST_CLIENT_ID`), `common/src/lib.rs`, new `node/src/directory.rs` (852 lines), `directory_service.rs`, `directory_log.rs`, and `node/src/main.rs`. In `main.rs` it serves `DirectoryServer` next to `NodeServer` on the same port, backed by `MemoryDirectoryStore` (hardwired; there is no backend switch yet), and writes `logs/directory-node<N>.csv`.

The interface it exposes is a storage trait plus a rules layer:

```rust
pub type Version = String;  // opaque; "S3 store can use the ETag as is"
#[async_trait] pub trait DirectoryStore: Send + Sync {
    async fn get(&self, client_id: ClientId) -> Result<Option<(pb::Registration, Version)>, DirectoryError>;
    async fn put(&self, reg: pb::Registration, expected: Option<Version>) -> Result<bool, DirectoryError>; // None = only if absent
    async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError>;
    async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError>;          // create-if-absent on (to, note_id)
    async fn notes_for(&self, client_id: ClientId) -> Result<Vec<StoredNote>, DirectoryError>;
    async fn ack_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError>;   // tombstone
    async fn delete_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError>;
}
```

`DirectoryRules::new(Arc<dyn DirectoryStore>, DirectoryConfig)` implements epoch order, expiry, query filters and order, suspects, note lifetime, the cap and tombstones. It keeps no request_id table, because every call is idempotent by design. The branch does not change Phase 1 behaviour; it only adds a service. It will conflict with `P5/Peer-Transport` in `config.rs` (**guess**: both edit the same parsing code).

**`origin/P5/Peer-Transport`** (Ziad Gaballah, 1 commit, Nov 30). Adds the client-side Peer service. New files in `client/src/peer/`: `server.rs` (the listener), `caller.rs` (outgoing calls), `node.rs`, `subscriptions.rs`, `tests.rs` and `review_tests.rs`. It also reworks `dedup.rs`, `faults.rs`, `log.rs` and `mod.rs`, adds a `[peer]` config in `common/src/config.rs`, and adds a `[peer]` section to both node configs (`contact_timeout_ms` 1000, `reply_memory_ms` 120000, `max_failed_pushes` 2). It does not change Phase 1 behaviour: client and config only, and no node code.

**`origin/Phase1Fixes/P6`** (HabibaSeif, 1 commit, Nov 30). Changes Phase 1 **measurement**, not node behaviour, in `loadgen/src/main.rs`, `bin/stats.rs`, `bin/elections.rs` and `DESIGN_LOG.md`:
- A request counts as "met" only once it has a resource, now or later from the pending queue.
- Loadgen gains CSV columns `final` and `queue_wait_ms`, and writes a queued request's row when its follow-up ends.
- `stats` reports met requests, the queue wait, and latency and throughput of met requests only.
- `elections` skips the injector's `fault-<round>` elections.

It does change the loadgen CSV format and the reported numbers, so Phase 1 results recomputed after it merges will differ from earlier ones.

## Directory service (P4 view)

**RPCs** (proto v4): `Register`, `Query`, `ReportSuspect`, `LeaveNote`, `AckNotes`.

**Fields:**

| Message | Fields |
|---|---|
| `RegisterRequest` | `request_id`=1, `client_id`=2, `role`=3, `zone`=4, `endpoint`=5, `offers`=6 (`repeated Offer`), `epoch`=7 |
| `RegisterReply` | `expires_in_ms`=1, `notes`=2 |
| `QueryRequest` | `zone`=1 (missing = any), `capability`=2 (`ResourceType`, UNSPECIFIED = any), `online_only`=3, `limit`=4 (0 = no limit) |
| `QueryReply` | `registrations`=1 |
| `ReportSuspectRequest` | `request_id`=1, `reporter`=2, `target`=3 |
| `LeaveNoteRequest` | `request_id`=1, `note`=2 |
| `AckNotesRequest` | `request_id`=1, `client_id`=2, `note_ids`=3 |
| `ReportSuspectReply`, `LeaveNoteReply`, `AckNotesReply` | Empty |

**Supporting messages:**

| Message | Fields |
|---|---|
| `Offer` | `resource_id`, `owner`, `resource_type`, `quantity`, `available`, `location`, `lease_ms` |
| `Registration` | `client_id`, `role`, `zone`, `endpoint`, `offers`, `epoch`, `expires_at_ms`, `suspect` |
| `Suspect` | `reporter`, `reported_at_ms` |
| `Note` | `note_id`, `to`, `from`, `kind`, `resource_id`, `lease_id`, `urgency`, `created_at_ms`, `expires_at_ms` |

**Against the Contract** list you gave: Register (request_id, client_id, role, zone, endpoint, offers, epoch) and Query (zone, capability, online_only, limit) **match field for field**. ReportSuspect, LeaveNote and AckNotes are present. Differences worth knowing:
1. `QueryRequest` has no `request_id`, which is fine because it is read-only.
2. Query's "capability" is typed as `ResourceType`, not a string.
3. The replies to ReportSuspect, LeaveNote and AckNotes are empty, so the client cannot tell "new" from "duplicate".
4. On `main` the service is **not served**; only `Phase2/P1-Tasks` serves it, from memory.
5. The comments name the storage keys `directory/<client_id>` and `notes/<to>/<note_id>`. That is the layout an S3 `DirectoryStore` would be expected to use; nothing implements it yet.

## Test run (Nov 30)

Run on `main` at `2c2f707` with `cargo build --workspace` and `cargo test --workspace` (Windows 11, debug profile).

- **Build**: succeeds, about 2 min 14 s from a mostly cold cache.
- **Tests**: **266 passed, 0 failed, 13 ignored** across the workspace. The largest test binary is `node`: 172 passed, 13 ignored. The ignored tests are the 12 S3 integration tests plus 1 in `node/src/load.rs`; they were not run, because there is no SeaweedFS gateway here.
