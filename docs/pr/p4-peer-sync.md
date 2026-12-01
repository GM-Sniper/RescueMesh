**Draft. Stacks on D-13 (`p4/f4-check`); it will be retargeted to `main` once that merges.**

Reviewers:
- @GM-Sniper (P1): `main.rs`, `state.rs`, proto.
- @FaridaRagheb05 (P3): `rejoin.rs`.
- @ZiadGaballah (P5): the S3 path and rejoin.

## Design
1. Each node keeps an in-memory copy of committed plans (`requests/`) and resolutions. Claims are not copied. The store stays the referee and the fallback: a lookup the copy can't answer reads through to the store.
2. Each record is numbered `(origin, incarnation, seq)`. The incarnation is claimed with create-if-absent on `incarnations/<node>/<n>`. `seq` starts at 1 in each incarnation. Each node keeps a version vector of the highest contiguous seq per stream.
3. After a commit, `PushRecords` is fire-and-forget, through one ordered outbox per peer. A receiver that sees a gap sends `SyncSince` for that stream. Anti-entropy with one peer runs every 10 s and repairs a lost last push.
4. On rejoin, the node sends `SyncSince` to all peers and syncs from the first whose copy is READY, then pushes back what that peer lacks. With no ready copy, the lowest id loads `requests/` and `resolutions/` from the store and numbers them as its own records, so they sync like any other (D-08c). The others wait for it: **at most 5 s** while it is still starting, and while it is loading only as long as its `load_progress` keeps moving. After that they load themselves, and the safety net absorbs the second load.
5. **Only active with `backend = "s3"`.** The memory backend is unchanged.

D-08c also adds a safety net and stream retirement:
- **Safety net:** a record arriving under a second number for a key the node already holds is not stored again, but the number is recorded. If the contents differ, the node counts a conflict and re-reads the store.
- **Retirement:** streams of dead incarnations leave the vector once every node holds them whole. Their records stay.

Code: `crates/node/src/peer_sync.rs`. Tests: `peer_sync_tests.rs`. Debug call: `cargo run -p node --example peer_copy_hash -- --config <cluster.toml>` prints MATCH or DIFFER. Full write-up: `docs/p4-peer-sync.md`.

## Hooks (all marked `// P4 peer-sync hook (D-08)`)
Hook (a) is a store wrapper rather than a call in `handle_submit`. It covers all three commit paths (Submit, the dispatcher, Resolve) plus the read-through, so **`service.rs` and `dispatch.rs` are unchanged**. The RPCs are a new `PeerSync` service, so the 4 existing `Node` implementations are unchanged.

`main.rs`:
```diff
 mod peers;
+// P4 peer-sync hook (D-08): peer copies of committed records (peer_sync.rs).
+mod peer_sync;
@@
         .with_request_log(request_log);
+    let mut peer_sync = None; // P4 peer-sync hook (D-08): only with the S3 backend
     if backend.backend == StateBackend::S3 {
@@
-        node_state = node_state.with_store(s3);
+        // P4 peer-sync hook (D-08): commits and resolves go through the copy, which pushes them.
+        let sync = peer_sync::PeerSync::start(args.id, &node_state.config).await?;
+        node_state = node_state.with_store(sync.wrap(s3));
+        peer_sync = Some(sync);
     }
@@
     let state = Arc::new(node_state);
+    if let Some(sync) = &peer_sync {
+        sync.attach(&state); // P4 peer-sync hook (D-08)
+    }
@@
         .add_service(NodeServer::new(NodeService::new(state)))
+        .add_optional_service(peer_sync.as_ref().map(|s| s.server())) // P4 peer-sync hook (D-08)
```
`rejoin.rs`, after the store reload and before "a peer was heard":
```diff
+    // P4 peer-sync hook (D-08): refill this node's copy of committed records from a live
+    // peer, or from the store if no peer answers within 2 s. Returns at once without a copy.
+    crate::peer_sync::rejoin_condition(state).await;
```
`state.rs`:
```diff
     pub faults: crate::fault_round::Shared,
+    // P4 peer-sync hook (D-08): this node's copy of committed records, read by the rejoin
+    // rule (peer_sync::rejoin_condition). Empty on the memory backend.
+    pub peer_sync: std::sync::OnceLock<Arc<crate::peer_sync::PeerSync>>,
@@
             faults: Default::default(),
+            peer_sync: Default::default(), // P4 peer-sync hook (D-08)
```
`proto/rescuemesh.proto`: 98 lines added; no existing field, message or service changed. It adds `service PeerSync { PushRecords; SyncSince }` and the messages `StreamPosition`, `CommittedPlan`, `ResolvedIncident`, `SyncedRecord` (a `oneof` body, with field 6 reserved for directory entries), `PushRecordsRequest/Reply` and `SyncSinceRequest/Reply`. D-08c adds `enum CopyState`, `message IncarnationFloor`, `SyncSinceRequest.floors = 5`, `SyncSinceReply.copy_state = 7`, `SyncSinceReply.floors = 8` and `SyncSinceReply.load_progress = 9`.

## Tests (in-process: 3 nodes, real gRPC, fake S3; 14 tests, 42/42 over 3 runs; workspace green on `p4/f4-check` 7fc0ec0, node crate 200 passed / 15 ignored, the ignored ones being the live-gateway tests)
| Test | Result |
|---|---|
| Rejoin after 2,000 commits | All 2,000 from a peer, key set equal to the peers', 3 equal hashes, 0 conflicts |
| Gap repair (dropped push of seq 11) | `gap_requests=1`, `gaps_filled=1`, 3 equal hashes |
| Lost last push | Repaired by anti-entropy |
| Incarnation scenario | Converges to 151 records with one hash |
| The same scenario with naive renumbering | Diverges, silently, as predicted |
| Commit stored but never pushed | Not in any copy, yet found on every node through the store |
| No peer answers | Store fallback after 2 s; next incarnation claimed |
| Node started alone (1-node config) | Ready through the fallback, via `rejoin.rs` |
| D-08c (a): full restart, sequential boots | Node 1 loads 200 from the store and numbers them; nodes 2 and 3 sync from it. All hold every record; MATCH with a **non-zero count (200)**, and the same hash as before the restart |
| D-08c (b): two loaders (1 and 2 cut off at boot, 3 kept its copy) | MATCH; 200 records stored per node, the 400 second numbers recorded but not stored; 0 conflicts; **no record moves** in the 2 s after going quiet |
| D-08c (b): all three boot at once | Only node 1 loads; nodes 2 and 3 wait and then sync from it (0 duplicates) |
| D-08c (c): closed stream retirement | Vector lines [2, 2, 2] → [1, 1, 1], floor `{1: 2}`; records stay; a node restarted afterwards still receives the retired stream |
| D-08c: lower-id node hung in its boot (stays STARTING) | The higher node loads from the store itself and is **ready after about 5.05 s** (5,042–5,087 ms) |

## Rejoin times
In-process, 2,000 records: peer sync **about 42 ms** (35–64); store load alone about 300 ms; full fallback about 2.35 s.

Live, rerun after D-08c (Dec 1, `d7313f2`): 3 release binaries on one laptop, SeaweedFS 4.56 (fresh `deploy/seaweedfs-docker` cluster, one gateway per node), `loadgen` 8 clients at 40 req/s with resolves. In each round one node was killed with TerminateProcess 5 s into the load, stayed down 20 s under load, then restarted. "Start to READY" is the node's own `rejoin: ready took_ms`.

| Case | Refill | Refill time | Start to READY | `peer_copy_hash` |
|---|---|---|---|---|
| kill node 1 | from node 3, 1,398 records | 7 ms | 24 ms | MATCH, 3,459 on each node |
| kill node 2 | from node 1, 4,852 records | 26 ms | 50 ms | MATCH, 6,901 |
| kill node 3 | from node 2, 5,000 records (first page) | 34 ms | 52 ms | MATCH, 10,324 |
| **all 3 killed, restarted one after another** (5 s apart) | node 1: from the **store**, 10,325 records; nodes 2 and 3: from node 1 | 1,513 ms; 57 ms; 35 ms | 5,065 ms (waits to hear a peer); 78 ms; 60 ms | **MATCH, 10,325 on each node**; after 400 more requests, MATCH, 11,125 |
| **all 3 killed, restarted at the same moment** | node 1 loads from the store, 11,125 records; nodes 2 and 3 wait, then sync from node 1 | 1,618 ms; 1,667 ms; 1,667 ms | 1,637 ms; 1,690 ms; 1,691 ms | **MATCH, 11,125**; after 400 more requests, MATCH, 11,925 |

So the D-08c fix works live: after a full restart every node holds every record and the hash covers them (the earlier live fallback run had MATCHed over 0 numbered records). No ERROR lines, no peer-sync warnings, no merge conflicts. The client-retried claim-path timeouts are still there (about 80 `shared state unavailable` warnings over the run), and in round 3 2 of 1,800 requests failed after their retries, on the claim path: `resource_taken` on all 3 plan attempts, then a 2.5 s store timeout. Neither is on the D-08 path.

## Mute-to-ready effect (P3, P6)
Readiness now also waits for the copy refill. With a live peer that adds about **+40 ms** (live: 6–67 ms). If no peer answers it adds **+2 s plus a store load** (live: about 1.1 s for 18.9k records). This lengthens P6's MUTE_END → READY only in that case. With D-08c, a node that finds no ready copy may also wait for a lower-id node: **at most 5 s** while it is still starting, and while it is loading only as long as its load makes progress. A lower-id node hung in its boot therefore costs the others about 5 s, well inside the 20 s failure budget.

## Fixed in this PR (D-08c): records loaded from the store now sync
In the first live fallback run, the node that reloaded from the store kept those records unnumbered. So its peers never received them, and the hash MATCHed over 0 numbered records. Now the loading node numbers everything it loads as its own, `(self, incarnation, 1..N)` in key order, and the lowest id loads while the others wait. Test (a) above is exactly that live scenario: all three end with every record and a non-zero MATCH. The live rerun on Dec 1 confirms it (sequential restart: MATCH at 10,325 records; simultaneous: MATCH at 11,125).
