# P4 — Peer copies of committed records, Bayou-style sync (D-08)

Date: 2026-11-30. Branch `p4/peer-sync` (from `origin/p4/f4-check`, which has D-13 and the fake S3 gateway).
Code: `crates/node/src/peer_sync.rs`. Tests: `crates/node/src/peer_sync_tests.rs`.
Run with `cargo test -p node peer_sync -- --nocapture`.
Nothing was run against SeaweedFS or Docker. All tests use the in-process fake S3 gateway (`fake_s3.rs`).

## 1. What it does

Each node keeps its own in-memory copy of the committed records. When a node rejoins, it refills its copy from a live peer.

- **The store stays the referee.** Nothing in `peer_sync.rs` decides a commit. A record enters the copies only after the store returns `Committed` (create-if-absent / the D-13 decision record) or a resolve returns `Ok`.
- **The store stays the fallback.** A lookup the copy cannot answer goes to the store, exactly as it does today. Correctness never depends on the copy being complete.

### Scope

| Copied | Not copied (store-only) |
|---|---|
| Committed plans (`requests/<id>`), with their incident | Claims (`claims/`) |
| Resolutions (`resolutions/<id>`) | Decision records (`decisions/`), the pending queue (`pending/`, `queued/`) |

Records are keyed by the store key they mirror. Plans and resolutions are written once, so two records with one key must be equal. The merge keeps the first and counts any difference as a conflict, and every test checks that count stays 0. **Directory entries** can be added as a third record kind (field 6 in the proto's `oneof`). Their merge rule would keep the highest epoch; that rule goes in `Copy::apply`.

The copy currently answers `lookup_request`, the duplicate check a Submit makes first. The planner's `snapshot()` still reads the store, because claims are not in the copy.

### Numbering

Every record a node commits gets `(origin node_id, incarnation, seq)`.

- **Incarnation**: claimed once at startup with create-if-absent on `incarnations/<node_id>/<n>`, taking the next free `n`. The node lists the prefix, then tries `max + 1` and moves up on a 412.
- **seq**: starts at 1 in each incarnation.
- **Version vector**: for each `(origin, incarnation)`, the highest *contiguous* seq this node holds. Records past a gap are kept, but the vector does not advance past the gap.

A restarted node never reuses a number it may have given out before it died. This holds even when no live peer has that record, which is the case the incarnation test covers.

### Messages (new `PeerSync` gRPC service on the node's port)

| When | What |
|---|---|
| After a successful commit or resolve | `PushRecords` to every peer, through **one ordered outbox per peer**. The outbox batches a backlog of up to 500 records per call and has a 1 s timeout per call. Fire-and-forget: the commit reply never waits for it. A full outbox (10,000 records) drops the push, and that loss is repaired like any other lost push. |
| A receiver sees a gap (12 arrives without 11) | `SyncSince` for that one stream (`only_listed = true`), asked of the sender first and then of the other peers. |
| Rejoin (startup, or the end of a mute) | `SyncSince` with the full vector **to every peer at once**. The node syncs from the first peer whose copy is **READY** (D-08c). It then pushes back what that peer lacked (from the reply's `has` vector) and runs the same exchange with the other peers in the background. If no ready copy answers within **2 s**: wait for a lower-id node that is still starting or loading, else load `requests/` and `resolutions/` from the store and number them (D-08c, below). |
| Every 10 s | Anti-entropy: the same exchange with one peer, in turn. This repairs a lost *last* push, which no later push would reveal as a gap. |
| Debug | `SyncSince` with `only_listed = true` and an empty vector returns no records, only `copy_hash` and `copy_records`. To print all three and say MATCH or DIFFER: `cargo run -p node --example peer_copy_hash -- --config config/nodes.lab.toml`. |

`copy_hash` is FNV-1a 64 over every record in the copy, sorted by key (`requests/<id>`, `resolutions/<id>`). Two equal copies give the same hash. Since D-08c every record in a copy is numbered, including those loaded from the store, so the hash covers all of them.

A muted node sends nothing (its outboxes skip) and answers nothing: incoming calls are held until the mute ends, then dropped, like the Node service's gate.

**Backend:** peer sync runs only with the S3 backend. With `backend = "memory"`, each node has its own unshared store, so a copy would answer lookups for plans that the node's own store never saw. With the memory backend nothing changes.

### D-08c: records loaded from the store sync like any other (Dec 1)

Before D-08c, a node that loaded from the store kept those records in a separate unnumbered map. They served lookups, but they never travelled to peers and were not in the hash. So after a whole-cluster restart the first node held everything, its peers held nothing, and `peer_copy_hash` still said MATCH (the live fallback run below). D-08c makes these records ordinary.

1. **Store-loaded records are numbered.** The loading node numbers every record it reads as its own, `(self, incarnation, next seq)` in key order: 1..N in a fresh process. Ordinary `SyncSince` then carries them. The loaded records are not pushed through the outboxes. Peers fetch them by `SyncSince`, either on their own rejoin or by anti-entropy.
2. **Lowest id loads, the others wait.** A rejoining node syncs only from a peer whose copy is READY. If none answers within 2 s, it checks the peers that did answer. If a lower-id one is still STARTING or LOADING, it polls that node every 100 ms. Once that node's copy is ready, it syncs from it. Each wait is only for a lower id, so waits cannot form a cycle. The state travels in `SyncSinceReply.copy_state`: STARTING, LOADING or READY. A node without D-08c sends UNSPECIFIED, which counts as READY.
   - **STARTING: at most 5 s**, counted from that node's first "starting" answer. A healthy node turns LOADING or READY well within that. One hung in its boot must not keep the others unready past the 20 s failure budget.
   - **LOADING: only while it makes progress.** The loader reports `SyncSinceReply.load_progress`: keys listed plus records read so far. The wait lasts as long as that number moves. 5 s without progress ends it.
   - **No answer:** the wait ends at once.
   - **When a wait ends without a ready copy,** the node loads from the store itself, straight away, with no second round of asking. If the lower node loads too after all, the safety net (item 3) records the second numbers without storing anything twice.
   - *Beyond the brief:* the brief said to wait for a lower id that is *loading*. Waiting for one that is still *starting* as well is what makes a simultaneous boot of all three load once rather than three times (tested).
3. **Safety net.** Some records arrive under a number this node doesn't hold, for a key (request id) it already holds. Two loaders produce these, and so does a store load meeting copies of the same commits.
   - **Identical contents:** the record is not stored again. The number *is* recorded: the stream's entry points at the record already held (the same allocation), so the vector advances and nothing is resent or seen as a gap. Counted in `duplicates`.
   - **Different contents** (should never happen with write-once records): the copy counts a conflict and re-reads the key from the store, which is the referee.
4. **Closed streams retire.** A stream `(origin, incarnation)` is closed once a later incarnation of that origin is known: the process that numbered it is gone, so its set of records is final. A node retires the stream when all of these hold:
   - it holds the stream with no gap;
   - every peer's vector shows the same position, or a floor past it;
   - each of those vectors was heard *after* this node knew the stream was closed.

   The stream then leaves the advertised vector, and the origin's **floor** moves past it (`IncarnationFloor`, in `SyncSince` both ways). The records stay, numbers included. A peer with that floor is sent nothing for the stream, but a node without it (one just restarted) still gets all of it and retires it in turn. So the vector holds about one line per live node instead of growing with every restart.
   - *Why views heard after closure:* a stale view could miss a record that a peer received later, which is the incarnation test's shape (101 held only by A). After closure no holder can gain a record that no holder had, so a view heard after closure cannot miss one.
   - *Why a floor rather than deleting the line:* a peer that has not retired yet would see the stream missing from the vector and resend all of it every round. And a restarted node could never get the stream at all.
5. **The hash covers every record by key.** With no unnumbered map left, `copy_hash` and `copy_records` describe the whole copy.

Proto (new fields only): `SyncSinceRequest.floors = 5`; `SyncSinceReply.copy_state = 7`, `floors = 8` and `load_progress = 9`; new `enum CopyState` and `message IncarnationFloor`.

## 2. The hooks in other people's code

Everything else is new files: `peer_sync.rs`, `peer_sync_tests.rs` and `examples/peer_copy_hash.rs`. Each hook line is marked `// P4 peer-sync hook (D-08)`.

| Hook | File (owner) | Lines | What it does |
|---|---|---|---|
| (a) push after a successful commit | `main.rs` (P1; the S3 branch is P5's) | `+12 −1` | Wraps the S3 store with `PeerSync::wrap`. The wrapper calls the real store and, only on `Committed` or a successful resolve, numbers the record and queues the push. Also `attach` (mute and readiness handle, anti-entropy) and one `add_optional_service` line to serve the RPCs. Plus the `mod peer_sync;` line. |
| (b) extra readiness condition | `rejoin.rs` (P3), `state.rs` (P1) | `+4`, `+4` | `rejoin.rs`: one call, `peer_sync::rejoin_condition(state)`, after the store reload and before "a peer was heard". `state.rs`: one `peer_sync` field (a `OnceLock`, empty on the memory backend) so the rule can reach the copy. |
| (c) the two RPCs | `proto/rescuemesh.proto` (P1) | `+98` | A new `PeerSync` service and new messages at the end of the file (76 lines for D-08, 22 for D-08c's new fields, enum and message). No existing field, message or service changed. |

### Where this differs from the brief, and why

1. **Hook (a) is a store wrapper installed in `main.rs`, not a call inside `handle_submit`.** Three code paths commit: Submit (`service.rs`), the pending-queue dispatcher (`dispatch.rs`) and Resolve (`service.rs`). Read-through also needs a hook on `lookup_request`. All four already go through the `SharedState` store, so one wrapper covers them with **zero lines changed in `service.rs` and `dispatch.rs`**. The push still happens right after the store's `Committed`, in `PeerSyncStore::commit`.
2. **The RPCs are a new service, not new methods on `Node`.** Adding methods to `Node` would force edits in four implementations of it: `NodeService`, the client's `mock_server`, the client's test `Fake`, and the election test's `UnavailableNode`.
3. **Two small additions beyond the brief.**
   - **Push-back on rejoin:** the rejoining node sends the peer what the peer lacks. Without it, a record that only the rejoining node holds never spreads, and the incarnation test does not converge.
   - **Periodic anti-entropy:** repairs a lost last push.

   Both live inside `peer_sync.rs`.

### Who to brief

- **P1**: the proto section and the `state.rs` field. `main.rs` changes in 4 places, all marked: the mod line, the wrap, attach, and the extra service.
- **P3**: the one line in `rejoin.rs`. After a mute, readiness waits for the peer sync too. This normally adds about 40 ms (a peer answers, since only one node is muted at a time). If no peer answers, it adds 2 s plus a full store load. **P6** should know this, because it lengthens MUTE_END → READY in that case.
- **P5**: the S3 branch of `main.rs` now passes the S3 store through `PeerSync::wrap`. The sweeper still uses the bare S3 store, as before.

### Readiness, and a node started alone

The condition is "peer sync done, or the store fallback used". It never blocks forever:
- With no peers configured, the store fallback runs at once.
- If peers are configured but none answers, the fallback runs after 2 s.
- If the store load fails, it is retried every 200 ms. The rule's own step 2 has already proved the store reachable.

A node started alone in a 1-node config becomes ready through the fallback (tested through `rejoin.rs`). In a 3-node config, P3's existing step 3 ("a peer was heard") still keeps a lone node not ready until a second node runs. That is unchanged behaviour, already documented in DESIGN_LOG ("P3: Rejoin readiness rule").

## 3. Test results

Each test runs in-process: 3 nodes, real gRPC between them over localhost, one fake S3 gateway, debug build, Windows 11. The whole set was run 5 times: 40 of 40 passed. The full workspace is green (node: 193 passed, 13 ignored; the ignored ones are the existing live-gateway tests).

| Test | What it shows | Result |
|---|---|---|
| `rejoin_after_2000_commits_matches_the_peers` | Nodes 1 and 2 commit 1,000 plans and 1,000 resolves while node 3 is down. Node 3 then starts with an empty copy and rejoins. | Node 3 gets all 2,000 from a peer. Its key set equals node 1's, and the 3 hashes are equal. The store fallback loads the same 2,000 keys. 0 conflicts. |
| `a_dropped_push_is_detected_as_a_gap_and_filled` | Node 1's push of seq 11 to node 2 is dropped. | Node 2: `gap_requests = 1`, `gaps_filled = 1`. All three copies hold 20 records with the same hash (`1312ef637aeba8ef`, identical in all 5 runs). Node 3 made no gap request. |
| `a_dropped_last_push_is_repaired_by_anti_entropy` | Seq 20 to node 2 is dropped, and nothing comes after it. | No gap is seen (node 2 holds 19). Anti-entropy brings it to 20, and the hashes match. |
| `incarnations_let_copies_converge_after_a_restart` | Node 1 pushes record 101 to A (node 2) only. A goes away. Node 1 restarts (incarnation 2) while only B (node 3) answers, then commits 50 more. A returns and rejoins. | All three converge to 151 records with one hash. Each holds `q101`. 0 conflicts. |
| `naive_renumbering_diverges` | The same run with naive numbering: no incarnation, and the restarted node continues from B's seq. | **Diverges, as expected.** The restarted node numbers its first new record 101 again. A believes it already has 101, so it never gets `q102`, and B never gets the old `q101`. Both hold 150 records but the hashes differ (A `700f4a1b…`, nodes 1 and B `8e6cb475…`). No error is raised anywhere. |
| `a_commit_never_pushed_is_still_found_through_the_store` | The edge case (section 4). | Passes. The test also checks the debug call: on all 3 nodes, `SyncSince(only_listed, ∅)` returns the same hash as the copy. |
| `no_peer_answers_so_the_store_is_used_after_2_s` | Peers are configured, none answers. | The copy comes from the store after 2.0–4.0 s (asserted). The restart took the next incarnation (n + 1). |
| `a_node_started_alone_becomes_ready_through_the_store_fallback` | A 1-node config, run through `rejoin.rs` (hook b). | Ready. Source: Store, 1 record. The lookup is answered from the copy. |

**D-08c tests** (after rebasing on `p4/f4-check` 7fc0ec0). All 13 peer-sync tests ran 4 times: 52 of 52 passed. After the 5 s cap was added there are 14, run 3 times: 42 of 42. The full workspace is green: node 200 passed, 15 ignored (the live-gateway tests). The other session's SeaweedFS tests were running at the same time, so these timings are about 4× the quiet-machine ones.

| Test | What it shows | Result |
|---|---|---|
| `full_restart_sequential_boots_sync_from_the_first_loader` (a) | 200 records committed, then all three nodes die. Node 1 boots alone, then node 2, then node 3. | Node 1 loads 200 from the store (about 2.1 s: the 2 s wait plus the load). Its vector is one line, `(1, new incarnation)` 1..200. Node 2 syncs from node 1 in about 25 ms, and node 3 from a peer in about 20 ms. All three hold every store key, and the hash is **non-zero and equal to the hash before the restart** (`5126935a3bea8559`, 200 records). So the store's version of each record equals the commit path's. 0 conflicts, 0 duplicates. |
| `two_loaders_store_nothing_twice_and_go_quiet` (b) | Nodes 1 and 2 restart at once and cannot hear each other or node 3, so both load: two loaders. Node 3 kept its copy from the commits. Anti-entropy every 100 ms. | MATCH at 200 records on all three. Each node stores **200 records** (distinct allocations) and recorded **400 second numbers** without storing them. 0 conflicts, 0 gap requests. Traffic goes quiet, and **no record moves** over the next 2 s (about 20 rounds per node). |
| `simultaneous_boot_lowest_id_loads_and_the_others_wait` (b) | All three boot at once. | Only node 1 loads (Store, 58–132 ms, with no 2 s wait since every peer answered "starting"). Nodes 2 and 3 wait, then sync from a ready peer (115–200 ms). 0 duplicates anywhere, so there was one loader. |
| `closed_streams_retire_and_the_vector_shrinks` (c) | Node 1 commits 10, restarts, commits 5 more. Then three rounds of exchanges. | Vector lines **[2, 2, 2] → [1, 1, 1]**, floors `{1: 2}` on every node. 15 records still on each. Node 3 is then restarted (no floor): it gets all 15, the retired stream's included, and retires it in turn. |
| `two_versions_of_one_key_are_a_conflict_and_reread` | Unit test of the safety net. | The same record under a second number is recorded as a duplicate. A different version is a conflict, and the key is queued for a store re-read. Every number is in the vector. |
| `a_lower_node_hung_in_startup_delays_the_others_at_most_5_s` | Node 1 answers but stays STARTING forever (its rejoin never runs). Node 3 is down. Node 2 boots. | Node 2 waits for node 1 for 5 s, then loads its 20 records from the store. **Ready after 5,042–5,087 ms** (3 runs; asserted between 5 and 7 s). Node 1 is still STARTING. |

### Rejoin times, 2,000 records (5 runs; the peer path and the store load 3 times per run)

| Path | Time |
|---|---|
| **Peer sync** (`SyncSince`, one page of 2,000 records) | **35–64 ms, typically ~42 ms** |
| Store load alone (list `requests/` + `resolutions/`, 2,000 GETs at 32 in parallel) | 285–332 ms, typically ~300 ms |
| Whole fallback rejoin (no peer answers: 2 s wait, then the store load) | 2,310–2,412 ms |

So the peer path is about **7× faster than reading the store**. Against the full fallback, which a node only takes when no peer answers, it is about **55× faster**.

These are localhost numbers against an in-process fake, in a debug build. In the lab the store side will be slower: SeaweedFS is behind a real gateway and each GET is a network round trip. The peer side is one gRPC message of about 300 KB. **Neither number has been measured on the lab machines yet.**

### Live run: real binaries + SeaweedFS 4.56, after D-08c (2026-12-01, rerun)

Three release `node` binaries built from `d7313f2` on one laptop, `backend = "s3"`, bucket `p4sync`, each node on its own gateway (8331/8332/8333) of a fresh `deploy/seaweedfs-docker` cluster (4.56). Load: `loadgen`, 8 clients, 40 req/s, resolves after up to 400 ms (one 1,800-request run per round; seeds 100,000 apart, since the incident id is `seed + n`). In each round a node was killed with TerminateProcess (the Windows SIGKILL) 5 s into the load, stayed down 20 s under load, then restarted. Then the two full-restart cases. After each case, `peer_copy_hash`. "Start to READY" is the node's own `rejoin: ready took_ms` (from the start of its readiness rule; the process itself starts in about 0.1 s).

| Case | Refill on restart | Refill time | Start to READY | `peer_copy_hash` |
|---|---|---|---|---|
| Round 1: kill node 1 | from node 3, 1,398 records | 7 ms | 24 ms | MATCH, 3,459 records on each node |
| Round 2: kill node 2 | from node 1, 4,852 records | 26 ms | 50 ms | MATCH, 6,901 |
| Round 3: kill node 3 | from node 2, 5,000 records (first page; the rest followed in the background) | 34 ms | 52 ms | MATCH, 10,324 |
| All 3 killed, restarted one after another, 5 s apart | node 1: from the **store**, 10,325 records, numbered as its own; node 2: from node 1, 10,325; node 3: from node 1, 5,000 (first page) | 1,513 ms; 57 ms; 35 ms | 5,065 ms (it also waits to hear a peer, P3 step 3, until node 2 starts); 78 ms; 60 ms | **MATCH, 10,325**; after 400 more requests, MATCH, 11,125 |
| All 3 killed, restarted at the same moment | node 1 (lowest id) loads from the store, 11,125 records; nodes 2 and 3 wait for it, then sync from it | 1,618 ms; 1,667 ms; 1,667 ms | 1,637 ms; 1,690 ms; 1,691 ms | **MATCH, 11,125**; after 400 more requests, MATCH, 11,925 |

- **D-08c works live.** After a full restart, every node holds every record and the hash covers them. In the first live run (before D-08c) the store-loaded records stayed unnumbered, and the copies MATCHed over 0 records. In the simultaneous case only node 1 loaded; the other two waited about 1.6 s for it, then synced.
- **No errors on the D-08 path.** No ERROR lines, no peer-sync warnings, no merge conflicts, every restarted node READY.
- **Load:** rounds 1 and 2: 1,800 of 1,800 requests ok. Round 3: 1,798 of 1,800. The two failures are on the claim path, not on D-08's: one request lost on `resource_taken` in all 3 plan attempts (10 resources at 40 req/s) and then a 2.5 s store timeout; the other ran out of attempts on `resource_taken`. The nodes logged about 80 `shared state unavailable (the client retries)` gateway timeouts on claim writes over the whole run, as in the first live run.
- Each restart claimed the next incarnation from the store.

**The first live run (before D-08c, same day):**
- **Rounds 1–3:** refill times of 6, 67 and 35 ms; MATCH at 2,983, 6,161 and 9,270 records.
- **Fallback (node 1 restarted alone after all 3 died):** 18,868 records from the store in 3,143 ms. The copies MATCHed over **0 numbered records**, which is the limit D-08c fixes.

## 4. The edge case: a commit that was never pushed

Node 1's commit reaches the store, and node 1 dies before its push leaves. The test commits through node 1's bare S3 store, so nothing is numbered or pushed, and then kills node 1.

- Nodes 2 and 3 do not have the record (`lookup_plan` returns `None`).
- `lookup_request("edge")` on node 2 and node 3 still returns the plan: the copy misses, and the call reads through to the store.
- Node 1 restarts and rejoins from a peer. Its copy cannot know about the record either. Its `lookup_request` also returns the plan, through the store.

What this means:
- A record like this stays **only in the store** while the copies are fed by peers. Since none of them ever got it, the three hashes still match.
- Once any node loads from the store (D-08c), it numbers this record with the rest, and from then on it syncs to every copy like any other.

Read-through is what keeps answers correct here.

## 5. Limits

- **The copy is never truncated.** It grows with the committed records, about 150 bytes each. That is fine for lab runs. A long-lived system would need Bayou's truncation, with the store as the base.
- **A store load numbers records the peers may already hold** (two loaders, or a load while other copies survive). The safety net records those numbers without storing anything twice, but each number still crosses the network once. That is the price of making a store load ordinary. It is paid only on the fallback path.
- **Retirement needs every node.** A stream retires only after this node hears every configured peer's vector following the closure. While a node is down, closed streams stay in the vector. That is correct, just not compact.
- **A record past a gap that no node can fill** stays out of the retired stream's numbers on the nodes that lack it. The store still has it, and the next store load numbers it again.
- **The same resolve on two nodes is numbered twice.** It is merged by key, so it is harmless.
- **Not yet tested:** the real binary with the S3 backend, SeaweedFS, two gateways, and the lab network. Docker was in use by another session.
