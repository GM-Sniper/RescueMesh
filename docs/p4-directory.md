# P4 — The directory on SeaweedFS (Phase 2)

Branch `p4/directory`, based on P1's `Phase2/P1-Tasks` (it has the `DirectoryStore` trait and the rules).
Code: `crates/node/src/s3_directory.rs` (store), `s3_directory_tests.rs` (tests), changes in P1's `directory.rs` (rules) and `proto/rescuemesh.proto`.
Used when `[shared_state] backend = "s3"`; otherwise P1's in-memory stand-in is used, unchanged.

## Design in one paragraph

`S3DirectoryStore` implements P1's `DirectoryStore` trait over the node's existing `S3Store`: the same bucket, HTTP client, connection cap and conditional PUT. It holds **storage only**. Every rule (epochs, STALE, suspects, expiry, query filters and order, note lifetime and cap) stays in P1's `DirectoryRules`, which runs the same code over the in-memory store. So both stores give the same answers, and the tests check that by running the same checks on both. `Version` = the object's ETag.

## Record format (D-10)

| Key | Body (JSON) | Written how |
|---|---|---|
| `directory/<client_id>` | `DirectoryRecord` | create with `If-None-Match: *`; replace with `If-Match: <ETag read>` |
| `notes/<client_id>/<note_id>` | `NoteRecord` | create with `If-None-Match: *` (dedup on `note_id`); an ack is an `If-Match` swap |

`DirectoryRecord`:

```json
{
  "client_id": 10001, "role": "hospital", "zone": {"x": 1, "y": 1},
  "endpoint": "10.0.0.5:6001",
  "offers": [{"resource_id": 77, "owner": 10001, "resource_type": 1, "quantity": 1,
              "available": true, "location": {"x": 1, "y": 1}, "lease_ms": 10000}],
  "epoch": 1764513600000,
  "expires_at_ms": 1764515400000,
  "registered_at_ms": 1764513600012,
  "suspect": {"reporter": 10002, "reported_epoch": 1764513600000, "at_ms": 1764513601000},
  "write_id": "3f0c…"
}
```

- `expires_at_ms`: the writing node's clock + the registration lease (30 min).
- `registered_at_ms`: the rules' `now_ms` (the node's clock, the same value that sets `expires_at_ms`) when this epoch was first stored. A suspect mark keeps it; a new epoch resets it. It is not in the Contract (stored only). To get `now_ms` to the store, `DirectoryStore::put` takes a `now_ms` parameter; the memory store ignores it.
- `suspect`: absent = not suspected (D-04).
- `write_id`: a fresh UUID on **every** write. SeaweedFS ETags are content hashes, so without it a record changed A → B → A would get A's old ETag back, and a stale `If-Match` would succeed (ABA). With it, no two writes have the same bytes. `NoteRecord` carries one too.

`NoteRecord` = the Contract's `Note` fields + `acked` + `write_id`.

## Rules, with the reason for each

| Call | Rule | Why |
|---|---|---|
| Register, no record | create with `If-None-Match: *` | two first registrations cannot both create |
| Register, higher epoch | write with `If-Match`; suspect cleared; `expires_at = node now + 30 min` | a restart, zone move or offer change is "a newer registration": it wins and is no longer suspected |
| Register, same epoch | a retry: the stored answer (remaining expiry, notes), **nothing written** | Register fans out to all 3 nodes; a rewrite per retry made them contend on `If-Match` (losers wait ~1 s in SeaweedFS). A client extends its lease with a higher epoch (D-09) |
| Register, same epoch, record expired | treated as a fresh registration (P1's rule, kept) | the entry is already gone for every Query; the client is back |
| Register, lower epoch | reply `stale = true` with `stored_epoch`, nothing written (D-09) | a delayed old message must not undo a newer one; the client retries with `stored_epoch + 1` |
| Register / ReportSuspect, `If-Match` lost (412) | read again and decide again, at most 8 times, then `Unavailable` (P1's limit) | only the client's own retries and reports race on one record |
| Any `If-Match` write answered **404** | the same as a 412: a lost swap, read again | SeaweedFS 4.56 (like AWS S3) answers 404 NoSuchKey, not 412, when the key was deleted since it was read. Found live by the D-13 chaos test; fixed in `S3Store::put` on both P4 branches |
| ReportSuspect | set `suspect` only if `record.epoch == reported epoch`, with `If-Match`; epoch missing or 0 = flag the current record (D-04) | a late report about an old registration must not flag the client's new one |
| ReportSuspect, already suspect | nothing written; the first report is kept | stable "since when" |
| Query | list `directory/`, read the records in parallel (at most 32 in flight), filter, sort, limit | — |
| Query: expiry | skip if `now >= expires_at` (P1's boundary) | expired registrations are not "online" |
| Query: zone | matched against the **registration's** zone (P1's stand-in) | the zone the client says it is in |
| Query: capability | any offer of that resource type | P1's stand-in |
| Query: suspects | returned, marked, sorted after non-suspects; `online_only` no longer removes them (D-11) | a suspect may only be slow; the caller decides |
| Query: order and limit | (not suspect first, then client_id); limit **after** sorting | the same table gives the same answer on every node |
| Query: scan | full scan (D-06) inside `S3DirectoryStore::scan`, reached through the trait's new `list_candidates(zone)` | a per-zone index can replace that one function later; the rules do not change |
| Zone move, offer change | a Register with a higher epoch | no extra call needed |
| Notes | `notes/<client>/<note_id>`, create-if-absent; ack = `If-Match` swap to `acked = true` (a tombstone); expired notes deleted | P3 owns the note rules; this is only the storage |

`online_only` is kept in the proto for compatibility. It now means only "not expired", which every Query already applies, so it has no extra effect.

## Presence rules (read this if you write client code)

Each cloud node keeps its own copy of the directory in memory (Contract decision 6). These are
the rules every node applies to a client's Register, Heartbeat and Deregister (D-17, D-18,
D-19a), what the node answers, and what the client must do. The code points here from
`DirectoryRules::heartbeat`, `DirectoryRules::deregister` and the sync code.

| Case | What the node does | What the client must do | Why |
|---|---|---|---|
| Register, epoch higher than the stored one | Replaces the entry, clears the suspect flag, live for 30 s from the node's own receipt time | Nothing more; heartbeat every 10 s | A higher epoch is newer: the zone move, offer change or restart wins on every node |
| Register, same epoch as the stored one (a retry) | No change to the entry; the node's own expiry moves to receipt time + 30 s; reply "retry" | Nothing | Clients send to all 3 nodes and retry: one entry per client, and a retry must not rewrite it |
| Register, epoch lower than the stored one | Nothing changes; reply STALE with the stored epoch | Register again with an epoch above `stored_epoch` | A delayed old Register must never overwrite a newer one |
| Register, epoch at or below a deleted marker (after a Deregister, within 60 s) | Nothing changes; reply STALE with the marker's epoch | Register with a new, higher epoch | A late copy of the old Register must not bring a deregistered client back |
| Heartbeat, same epoch, seq above the last one | Live until the node's own receipt time + 30 s; reply OK | Keep sending every 10 s, with seq + 1 each time | 3 missed heartbeats (30 s) expire the entry; each node uses its own clock, so no clocks are compared |
| Heartbeat, same epoch, seq not above the last one | Ignored (reply IGNORED) | **seq must count up per heartbeat**; never resend an old seq | A late or duplicated heartbeat must not extend a lease after newer ones |
| Heartbeat, epoch older than the stored one | Ignored (reply IGNORED) | Nothing (it was a late copy) | It belongs to a registration that has been replaced |
| Heartbeat, epoch **newer** than the stored one (rule D-19a) | Reply UNKNOWN; nothing changes | **Register again** (P1's client re-sends its current Register) | This node missed the Register (it was down, or the call was lost); re-registering fixes it within one heartbeat (10 s) |
| Heartbeat for an unknown, expired or deregistered entry | Reply UNKNOWN | Register again | The node has no live entry: it expired here (3 missed heartbeats), was removed, or the node restarted |
| Expiry | Each node: its own receipt time of the last Register or heartbeat + 30 s; **never stored**, never sent as a time | Nothing | Clocks differ between PCs. After a restart a node gives every reloaded entry one lease from the reload; a synced entry gets its remaining lease as a duration |
| Deregister, epoch at or above the stored one | The entry is removed; a deleted marker (client_id, epoch) is kept for 60 s; the storage copy is deleted only if it is not newer | Stop heartbeating; to come back, Register with a higher epoch | A clean exit, and the marker stops a late Register or a peer's older copy from bringing the client back |
| Deregister, epoch below the stored one | Ignored | Nothing | A late Deregister must not remove a newer registration |
| ReportSuspect, epoch equal to the stored one (or 0 = current) | Flags the entry; Query returns it marked and sorted last | Report the epoch you saw in the Query | A report about an old registration must not flag a new one |

Times are the Contract defaults: lease `[directory].registration_lease_ms` = 30 000, heartbeat
`[directory].heartbeat_interval_ms` = 10 000 (client side), marker
`[shared_state].directory_tombstone_ms` = 60 000, anti-entropy `[shared_state].directory_sync_ms`
= 30 000.

## Guarantees and limits (memory-first directory, Dec 1)

| Part | Guarantee | Limit |
|---|---|---|
| Registration | The highest epoch wins on every node; copies agree once the same Register (or heartbeat UNKNOWN -> re-register, or one anti-entropy round) has reached each node | A node that missed a Register shows the older entry until the client's next heartbeat (<= 10 s) or the next anti-entropy round (<= 30 s) |
| Directory with the storage down | Queries, new Registrations, heartbeats, flags and Deregisters are answered from memory and never wait on the storage; the backup queue writes them when the storage returns | Changes made while the storage is down are lost if all three nodes restart before it returns |
| Storage copy after an expiry (the sweep) | A node that sees a client expire deletes the storage copy only if it is not newer | A node that missed 30 s of a live client's heartbeats can delete that client's storage copy while the other nodes still list it. If all three nodes then restart, the client is missing until its next heartbeat gets UNKNOWN and it registers again (<= 10 s). Left as is (Dec 1): it needs both rare events, and it heals itself |
| Notes with the storage down | Each node keeps its notes in memory and backs them up when it can | Notes are not synced between nodes: a note left on one node is not seen by a client that registers on another while the storage is down |
| Assignment records | Each node keeps the highest version per lease_id and backs it up | A node that restarts while the storage is down misses the records until each owner's next update |

## Changes to P1's rules and why (for P1's review)

All in `crates/node/src/directory.rs`. They apply to both stores, so the in-memory stand-in and SeaweedFS still behave identically.

1. **Same-epoch Register writes nothing** (it used to move the expiry). Register fans out to all 3 nodes; with SeaweedFS that rewrite made the three nodes contend on `If-Match` for every retry. A client now refreshes its lease with a higher epoch (D-09). Outcome `refreshed` is now `retry` in the directory log. **Kept:** an expired entry with the same epoch still starts fresh (`created`), as before.
2. **Lower epoch replies STALE.** `RegisterReply.stale = true` and `stored_epoch` (new fields). Nothing written, as before (outcome `ignored_older`). Every reply now carries `stored_epoch`.
3. **ReportSuspect checks the epoch (D-04).** New `ReportSuspectRequest.epoch`. If set and different from the stored epoch: new outcome `stale_report`, nothing written. 0 = flag the current entry (the old behaviour). The suspect records `reported_epoch`.
4. **`online_only` no longer hides suspects (D-11).** Suspects are always returned, marked and last. The filter line was removed.
5. **New trait method `list_candidates(zone)`** with a default (`list()`). Query calls it instead of `list()`, so a store can narrow the scan later (D-06). The memory store is unaffected.
6. **`DirectoryStore::put` takes `now_ms`** (the rules' clock for the call), so the S3 store stamps `registered_at_ms` with the same clock the rules and tests use. The memory store ignores it.
7. **Unchanged on purpose:** 8 swap attempts, the expiry boundary (`now >= expires_at` = expired), Query's zone = the registration's zone, the order, the limit, the note rules.

P1's tests were updated for 1–4: `higher_epoch_replaces_and_lower_is_ignored` also checks STALE; `same_epoch_is_a_retry_that_only_moves_the_expiry` became `same_epoch_is_a_retry_answered_from_the_stored_entry`; the suspect test is now `suspects_go_last_are_still_returned_when_online_only_and_cleared_by_a_newer_epoch`; and report requests carry `epoch`.

## Proto changes

New field numbers only; nothing renumbered or reused.

| Message | New field | Meaning |
|---|---|---|
| `RegisterReply` | `bool stale = 3` | the request's epoch was lower than the stored one; nothing written |
| `RegisterReply` | `uint64 stored_epoch = 4` | the epoch stored for this client after this call |
| `ReportSuspectRequest` | `uint64 epoch = 4` | the target's epoch the reporter saw (from Query); 0 = flag the current entry |
| `Suspect` | `uint64 reported_epoch = 3` | which of the target's epochs the report was about |

No client code calls the Directory yet, so no client changes are needed. A client should register with `stored_epoch + 1` after `stale = true`, and send the epoch it saw in ReportSuspect.

## Tests

Each check is written once over `Arc<dyn DirectoryStore>`. It runs on the **fake S3 gateway** (`fake_s3.rs`: in-process, `S3Store`'s real HTTP code, content-hash ETags and 404 for `If-Match` on a missing key, like SeaweedFS), on **P1's in-memory store** where it applies, and as a **live SeaweedFS** copy marked `#[ignore]`. With the Docker cluster up (`deploy/seaweedfs-docker`):

```bash
RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_directory -- --ignored --test-threads=1
```

- `--test-threads=1`: the first write to a new bucket waits while SeaweedFS creates its volumes; with all tests at once, that wait passed the 2.5 s request timeout (1 of 7 failed that way).
- Each live test empties and deletes its bucket at the end (`S3Store::drop_bucket`), and fails if it cannot. SeaweedFS gives every bucket its own volumes, and about 12 leftover buckets fill the Docker cluster (then every PUT is HTTP 500). A test that panics midway leaves its bucket: `sh scripts/wipe-test-buckets.sh` deletes leftover test buckets (only `t-*`, `rm-dir-test-*`, `d13-live-*`).

| Test (fake / memory / live) | Spec problem |
|---|---|
| `*_register_create_retry_newer_older`: create; same-epoch retry writes nothing (same ETag); newer replaces; older gets STALE + stored epoch; then stored+1 is accepted | duplicate registrations; delayed heartbeats (old Register arriving late) |
| `*_register_racing_report_suspect_loses_no_update` (200 rounds; 50 live): Register(epoch+1) and ReportSuspect at once, half with the reported epoch, half with 0 | delayed heartbeats; server failure (concurrent writers on different nodes) |
| `*_stale_report_is_ignored`: report for 500, record at 501: nothing written; report for 501 marks; newer epoch clears; epoch 0 flags the current | delayed heartbeats |
| `*_query_skips_expired_marks_suspects_last_limits_after_sort` | expired registrations |
| `*_zone_move_and_offer_change`: (1,1) → (3,4); Query (1,1) no longer returns it; a new offer shows up | user moving zones |
| `fake_/live_restart_reads_the_same_directory`: a node's store dropped, a new one on the same bucket gives the same Query answer | server failure; state reconstruction |
| `fake_/live_old_etag_never_matches_after_a_b_a`: write A, change to B, write A again: the old ETag no longer matches; plus the raw case showing identical bytes do give the same ETag | (consistency under retries; the write_id requirement) |
| `fake_notes_are_create_if_absent_and_acks_are_tombstones` | (notes storage for P3) |
| `fake_registered_at_follows_the_rules_clock`: set at the rules' `now_ms`, kept by a suspect mark written through another node, reset by a newer epoch | state reconstruction (when the registration began) |
| `fake_/live_put_on_a_deleted_record_is_a_lost_swap`: the record is deleted after it was read; `put` with that version returns "lost" (not `Unavailable`), and the rules then create it afresh. Fails without the 404 fix (`PUT directory/10001: HTTP 404`) | (consistency under concurrent writers; SeaweedFS's 404 answer) |

Results:
- `cargo test --workspace` is green. Node: **206 passed, 0 failed, 21 ignored** (8 live directory tests + 13 live S3 tests).
- **Live, SeaweedFS 4.56** (3 containers, `deploy/seaweedfs-docker`): **8 / 8 passed**, and no test bucket was left behind.
- The register-vs-report race had no lost update on any store, with both winners seen. Counts are "report first, then cleared by the register" (reported with epoch 0 / with the epoch seen), then "flag left on the new epoch", then "stale report":
  - fake S3, 200 rounds: 2 + 2 / 98 / 98;
  - memory, 200 rounds: 48 + 54 / 52 / 46;
  - live SeaweedFS, 50 rounds: 18 + 18 / 7 / 7.

## Query latency with 300 clients: full scan vs index (D7, Dec 1)

**Question:** is the full scan (D-06) fast enough, or does Query need a per-zone index?
**Rule set beforehand:** try an index only if Query p99 is above 100 ms.

**Setup:**
- 3 release `node` binaries from `72c1b6d` with `backend = "s3"`, bucket `p4dir`, each node on its own gateway of a fresh `deploy/seaweedfs-docker` cluster (SeaweedFS 4.56, one laptop).
- The load tool is `crates/node/examples/dir_bench.rs`. It is an example, so it is not in the main build path.
- It registered **300 synthetic clients** (ids 10000–10299), 12 in each of the 25 zones, each with 1–3 random offers (type and quantity) in its own zone, through all 3 nodes: 300 of 300 OK in 4.0 s.
- Then **1,000 Queries per kind** were sent to node 1, one at a time, after 20 warm-up queries:

| Query | p50 | p95 | p99 | max | Results per query |
|---|---|---|---|---|---|
| zone (random zone) | 34.4 ms | 43.7 ms | **52.6 ms** | 67.8 ms | 12.0 |
| zone + capability (random zone and type) | 36.3 ms | 44.9 ms | **50.8 ms** | 88.3 ms | 5.2 |

**p99 is about 53 ms, under 100 ms, so the index was not measured.** Every Query costs the same either way, because the scan lists `directory/` and reads all 300 records (32 GETs in flight) before the rules filter.

**Recommendation: keep the full scan behind `list_candidates`.**
- **Why:** it is simple, has no second write per Register and no index to keep in step, and it is fast enough at 300 clients.
- **When to revisit (an estimate, not measured):** the scan grows with the number of registrations. At about 600 or more clients p99 would pass 100 ms; then add the per-zone index behind `list_candidates`.
- **The index design** (a trial was built but not run): one extra create-if-absent entry `directory-zone/<x>-<y>/<client_id>` per Register, written before the record, so the index is always a superset. Query for one zone then lists only that prefix and reads about 12 records instead of 300.

```bash
cargo build --release -p node --bin node && cargo build --release -p node --example dir_bench
# start 3 nodes with backend = "s3", then:
target/release/examples/dir_bench register --nodes 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053 --count 300
target/release/examples/dir_bench query --nodes 127.0.0.1:50051 --queries 1000
```

## Restart: the same answers (D8, Dec 1)

Same cluster and the same 300 clients. `dir_bench snapshot` sends a fixed set of **126 Queries**: every zone, every zone × capability, and one for everything. It hashes all the replies, field by field.

| When | Node 1 | Node 2 | Node 3 |
|---|---|---|---|
| Before | `3910601ce731afc8` (300 registrations, 1,119 rows) | same | same |
| Node 1 killed hard (TerminateProcess) | no answer (transport error) | **`3910601ce731afc8`** | **`3910601ce731afc8`** |
| Node 1 restarted (down 10.2 s, READY 0.06 s after start) | **`3910601ce731afc8`** | same | same |

**Pass:**
- The other nodes answered identically while node 1 was down.
- After node 1's restart its answers were identical to before.
- No state lives in the node: everything is read from the shared table.

## End-to-end test (Dec 1, branch `p4/directory-e2e`)

**The first test that runs P1's real client code against real nodes on SeaweedFS.** File: `crates/client/tests/directory_e2e.rs`, marked `#[ignore]` because it needs the live gateways.

- **Setup:** it starts 3 release `node` binaries with `backend = "s3"`, one per gateway, and drives them with P1's `Presence` (`crates/client/src/presence.rs`). There are no fakes.
- **Bucket:** every run empties and reuses the bucket `e2e`. A new bucket per run is not an option, because SeaweedFS runs out of volumes after a handful of buckets.
- **Readiness:** before step 1 it waits until every node answers a Query on its own.

```bash
cargo build --release -p node --bin node
RESCUEMESH_S3_GATEWAYS=http://127.0.0.1:8331,http://127.0.0.1:8332,http://127.0.0.1:8333 \
  cargo test --release -p client --test directory_e2e -- --ignored --nocapture
```

The test's steps:
1. **H** (hospital, zone (2,3)) registers with an ambulance offer.
2. **F** (fire station) queries "ambulance in (2,3)" and gets exactly H, with H's endpoint. `endpoint_of(H)` gives the same endpoint (P1's one-client lookup).
3. **Node 2 is killed hard.** F queries 5 more times and gets the same answer each time from the other two nodes.
4. **H moves to (4,4)** (`move_to`, a higher epoch). F's query on (2,3) returns nothing, and on (4,4) returns H with the new epoch.
5. **G**, a second ambulance owner, registers in (4,4); the order is H, G (by client_id). F reports H silent at **H's current epoch** (`report_suspect_at`). H then shows the suspect flag with reporter F and that epoch, and is **sorted last** (G, H). H registers again: the flag clears and the order is H, G again.

**Results, live on SeaweedFS 4.56 (`deploy/seaweedfs-docker`):** 3 of 3 runs passed, about 2.2 s each.
- Queries were answered in 3–5 ms.
- The background ReportSuspect showed up in a Query after 112–124 ms.
- The flag cleared within 4 ms of H's new Register.

**Two harness problems were found and fixed on the way** (not product bugs):
- **The bucket must be emptied before it can be deleted.** SeaweedFS answers 409 to DELETE on a non-empty bucket.
- **A node that starts later is unreachable for a while.** The client's lazy gRPC channel to it backs off for longer than P1's 1 s call timeout, so a Query right after killing another node found no live answer in time. The test now waits for all 3 nodes first.
- **Worth knowing for P1:** a client started before the nodes may miss the first second or two of answers from a node that comes up later.

**What this branch contains** (it is not for merging; it shows the two branches work together):
- `p4/directory` with `origin/Phase2/P1-Tasks` merged in.
- One conflict in `DirectoryRules::query`: a `client_id` lookup uses P1's single GET, and anything else uses P4's `list_candidates(zone)`.
- Compile fixes where each side's code predates the other's proto or trait change:
  - P1's test store gets `now_ms`;
  - P4's tests and `dir_bench` set `QueryRequest.client_id = 0`.
- **P1's `Presence::report_suspect_at(target, epoch)`** (D-04, the TODO in P1's code). `report_suspect(target)` now sends epoch 0, which means "flag the current entry", the same behaviour as before.
- Workspace: **357 passed, 0 failed, 23 ignored**.

## Notes

- `S3Store` changes: `get`, `put`, `try_delete_if_match`, `Cond` and `Put` are now `pub(crate)`; new `list_keys`, `delete_any` and (tests only) `drop_bucket`; `put` treats 404 on `If-Match` as a lost swap.
- `fake_s3.rs` is now the same file on this branch and on `p4/f4-check` (content-hash ETags, 404 for `If-Match` on a missing key).
- **Merge note (p4/directory + p4/f4-check):**
  - `fake_s3.rs`, the `put` 404 fix and `S3Store::drop_bucket` are identical on both branches: keep one copy of each;
  - keep **one** copy of `S3Store::list_keys` (both branches add it; they do the same);
  - the D-13 tests already pass under content-hash ETags (rerun on `p4/f4-check`: 6 / 6, 0 violations), and live on SeaweedFS 4.56; rerun `cargo test -p node s3_race_tests` after the merge anyway.
