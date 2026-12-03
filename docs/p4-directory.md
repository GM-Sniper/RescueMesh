# P4 — The directory: memory-first copies with SeaweedFS as the backup (Phase 2)

Branch `p4/directory`: P1's `Phase2/P1-Tasks` and `Phase2/P1-Heartbeat` merged in (the
`DirectoryStore` trait, the rules, presence Heartbeat and Deregister).
Code: `crates/node/src/memory_first.rs` (each node's copy, D-17/D-18), `directory_sync.rs`
(anti-entropy, D-19), `assignments.rs` (lease records, D-20), `s3_directory.rs` (the storage
backup), changes in P1's `directory.rs` (rules) and `proto/rescuemesh.proto`. Tests:
`memory_first_tests.rs`, `directory_d17_tests.rs`, `directory_sync_tests.rs`,
`assignments_tests.rs`, `s3_directory_tests.rs`, and live `crates/client/tests/directory_d17_live.rs`.

## Design in one paragraph

Since Dec 1 (Contract decision 6, D-17): **every node keeps the whole directory in memory and
answers from it**; the storage is only the backup. One entry per client (registration, a version
for P1's version-checked swaps, and this node's own presence view: expiry and last heartbeat seq),
plus a 60 s deleted marker per deregistered client. P1's `DirectoryRules` run on top of this
memory-first store (`MemoryFirstStore`, the same code for both backends; with `backend = "s3"` it
has a SeaweedFS backup). Every change is written to the storage **in the background, moving
forward only** (a stored copy is replaced only by a higher (epoch, suspect flag)); a Register never
waits on the storage, and with the storage down the queue holds one pending write per client and
retries every second. Expiry is never stored: each node counts it from its own receipt time
(heartbeat every 10 s, lease 30 s). A restarted node loads the storage (one lease from the reload),
syncs with a peer, then answers; every 30 s each node runs an anti-entropy round with a random live
peer (256 bucket hashes, D-19). The lease records of D-20 are kept the same way. Before D-17,
`S3DirectoryStore` held the directory and every Query scanned SeaweedFS; that store is now only the
backup, and its record format below is the backup's format.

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

- `expires_at_ms`: the writing node's clock + the registration lease. Since D-18 it is **never read back**: each node counts expiry from its own receipt time, and a reload gives every entry one lease from the reload.
- `registered_at_ms`: the rules' `now_ms` (the node's clock, the same value that sets `expires_at_ms`) when this epoch was first stored. A suspect mark keeps it; a new epoch resets it. It is not in the Contract (stored only). To get `now_ms` to the store, `DirectoryStore::put` takes a `now_ms` parameter; the memory store ignores it.
- `suspect`: absent = not suspected (D-04).
- `write_id`: a fresh UUID on **every** write. SeaweedFS ETags are content hashes, so without it a record changed A → B → A would get A's old ETag back, and a stale `If-Match` would succeed (ABA). With it, no two writes have the same bytes. `NoteRecord` carries one too.

`NoteRecord` = the Contract's `Note` fields + `acked` + `write_id`.

## Rules, with the reason for each

Since D-17 these rules run on each node's in-memory copy (the swaps are on memory versions, the storage gets the result in the background). Rows changed on Dec 1 are marked **(D-17)** / **(D-18)**; the client-facing summary is the next section.

| Call | Rule | Why |
|---|---|---|
| Register, no record | create with `If-None-Match: *` | two first registrations cannot both create |
| Register, higher epoch | write with `If-Match`; suspect cleared; `expires_at = node now + 30 min` | a restart, zone move or offer change is "a newer registration": it wins and is no longer suspected |
| Register, same epoch | a retry: **nothing written**; this node's own expiry moves to its receipt time + lease (in memory); reply "retry" with `stored_epoch` **(D-17)** | Register fans out to all 3 nodes; a rewrite per retry made them contend. Heartbeats extend the lease (D-18) |
| Register, same epoch, record expired | treated as a fresh registration (P1's rule, kept) | the entry is already gone for every Query; the client is back |
| Register, lower epoch | reply `stale = true` with `stored_epoch`, nothing written (D-09) | a delayed old message must not undo a newer one; the client retries with `stored_epoch + 1` |
| Register / ReportSuspect, `If-Match` lost (412) | read again and decide again, at most 8 times, then `Unavailable` (P1's limit) | only the client's own retries and reports race on one record |
| Any `If-Match` write answered **404** | the same as a 412: a lost swap, read again | SeaweedFS 4.56 (like AWS S3) answers 404 NoSuchKey, not 412, when the key was deleted since it was read. Found live by the D-13 chaos test; fixed in `S3Store::put` on both P4 branches |
| ReportSuspect | set `suspect` only if `record.epoch == reported epoch`, with `If-Match`; epoch missing or 0 = flag the current record (D-04) | a late report about an old registration must not flag the client's new one |
| ReportSuspect, already suspect | nothing written; the first report is kept | stable "since when" |
| Query | from this node's memory only: filter, sort, limit **(D-17)** | no storage read on the Query path |
| Query: expiry | skip if `now >=` this node's own expiry (P1's boundary) **(D-18)** | expired registrations are not "online"; no clock from another machine |
| Query: zone | matched against the **registration's** zone (P1's stand-in) | the zone the client says it is in |
| Query: capability | any offer of that resource type | P1's stand-in |
| Query: suspects | returned, marked, sorted after non-suspects; `online_only` no longer removes them (D-11) | a suspect may only be slow; the caller decides |
| Query: order and limit | (not suspect first, then client_id); limit **after** sorting | the same table gives the same answer on every node |
| Query: candidates | all entries of this node's copy (`list_candidates` = the in-memory table) **(D-17)** | memory is fast enough at 1,000 clients (see "Before and after"); no index needed |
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
| Notes acked with the storage down (Dec 2) | An ack (and a sweep delete) waits in the node's backup queue and is written when the storage returns; the write only moves forward (note -> acked -> deleted). A note left and acked before its first write reached the storage is written already acked, so the storage keeps a "handled" record and a restarted node answers a late LeaveNote retry with the same note_id as a duplicate (tests: `a_note_acked_while_the_storage_is_down_stays_acked_after_a_restart`, `a_note_left_and_acked_while_the_storage_is_down_is_not_delivered_again_after_a_restart`) | Every note carries a `note_id` (a UUID set by the sender, `offline/notes.rs`), and the client handles each note_id once while it remembers it (`presence.rs` `deliver`; P3's inbox keeps handled note_ids for the 120 s note lifetime) |
| Assignment records | Each node keeps the highest version per lease_id, backs it up and never deletes one | A node answers the two Assignments reads only once it has loaded the storage copy (UNAVAILABLE until then). Records are not synced between nodes |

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

### Dec 1: changes to P1's code for the memory-first directory

All decided by P4 with the team lead on Dec 1 (D-17..D-20); each one is needed for the memory-first directory (Contract decision 6).

| # | P1's file / item | P1's behaviour (Phase2/P1-Tasks, P1-Heartbeat) | Now | Why |
|---|---|---|---|---|
| 1 | `directory.rs` `DirectoryRules::register`, same epoch while live | `Refreshed`: rewrites the stored entry with a new expiry | A retry: **no store write**; this node's in-memory expiry moves to its receipt time + lease; reply "retry" with `stale = false`, `stored_epoch` | Contract: "a retry with the same epoch writes nothing"; three nodes rewriting on every retry contended |
| 2 | `register`, under a deleted marker | (no markers) | Epoch ≤ the marker's epoch: STALE with `stored_epoch` = that epoch; higher: registers normally | D-18: a late copy of an old Register must not bring a deregistered client back |
| 3 | `DirectoryRules.presence` map (expiry, seq) | In the rules, per node | **Moved into the store** (`DirectoryStore::live / set_live`) | One table per client for the store's hashes, sweep and sync (D-17) |
| 4 | `expiry()` fallback | Without an in-memory view: the stored `expires_at_ms` (the writing node's clock) | **No fallback**: own receipt time, the reload lease or a synced remaining lease; otherwise expired | Contract: expiry is counted by each node from its own receipt time, never compared across machines |
| 5 | `deregister` | Soft delete: writes `expires_at_ms = now` to the store, no time limit | Removes the entry, keeps a **60 s marker** (client_id, epoch); the storage copy is deleted only if not newer; a node without the entry still keeps the marker | D-18: stops resurrection by a late Register or a peer's older copy |
| 6 | `heartbeat` | Same rules | Same rules, through the store's presence view; each branch names its rule | D-18 / D-19a (unchanged behaviour) |
| 7 | `report_suspect` | Expired check on the entry read | If this node's presence view already belongs to another epoch (a Register replaced the entry after the read), read again | Without the stored-expiry fallback (4) the race showed up as a wrong `UnknownTarget` |
| 8 | `DirectoryStore` trait | get / put / list / notes | + `live`, `set_live`, `tombstone`, `remove` | (3) and (5) |
| 9 | `MemoryDirectoryStore` | P1's in-memory table | Now a name for P4's memory-first store without a backup | One code path for both backends (team decision Dec 1) |
| 10 | `presence.rs` `report_suspect` | Request without `epoch` | Sends `epoch: 0` (= flag the current entry) | Compile fix after merging P4's proto field; P1 decides the real value |
| 11 | Tests | Retry kept the stored expiry; 30 min lease | Retry moves the in-memory expiry; 30 s lease (P1's new default) | (1), and P1's own default change |

## Proto changes

New field numbers only; nothing renumbered or reused.

| Message | New field | Meaning |
|---|---|---|
| `RegisterReply` | `bool stale = 3` | the request's epoch was lower than the stored one; nothing written |
| `RegisterReply` | `uint64 stored_epoch = 4` | the epoch stored for this client after this call |
| `ReportSuspectRequest` | `uint64 epoch = 4` | the target's epoch the reporter saw (from Query); 0 = flag the current entry |
| `Suspect` | `uint64 reported_epoch = 3` | which of the target's epochs the report was about |

**D-19 / D-20 (Dec 1): new services and messages only** (P1's `Heartbeat` and `Deregister`
from `Phase2/P1-Heartbeat` are used as P1 wrote them):

| Service | RPCs | New messages |
|---|---|---|
| `DirectorySync` (node to node) | `SyncDigest`, `SyncBuckets`, `SyncFetch`, `SyncPush`, `Digest` | `SyncDigestRequest/Reply`, `SyncBucketsRequest/Reply`, `EntrySummary`, `SyncFetchRequest/Reply`, `SyncItem`, `SyncPushRequest/Reply`, `DigestRequest/Reply` |
| `Assignments` (cloud reads) | `ActiveAssignments`, `AuditAssignments` | `ActiveAssignmentsRequest` (`uint32 owner = 1`), `AuditAssignmentsRequest` (`uint32 owner = 1`, 0 = all), `AssignmentRecords` |

**D-29 (Dec 1): P1's AssignmentUpdate is the one.** #62 added `Directory.UpdateAssignment`,
`AssignmentUpdate` (with `owner`), `AssignmentUpdateReply` and `LeaseState`. This branch had its
own copies of those three in its `Assignments` service; they are removed, with its
`RecordAssignment` RPC. Owners send `Directory.UpdateAssignment`; the node stores it (see
[Assignment records](#assignment-records-d-20-d-29)). The `Assignments` service keeps only the two
read calls, and `ActiveAssignments` now takes the owner's client_id instead of its resource ids.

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

## Tests of the memory-first directory (Dec 1)

`cargo test --workspace` is green. Fake gateway / in-process (`directory_d17_tests.rs` and the
others), each passed 5 runs in a row:

| Test | Result |
|---|---|
| Problem 1, delayed heartbeats | a late heartbeat extends; a lower or repeated seq and an older epoch are IGNORED; an expired entry gets UNKNOWN |
| Problem 2, expired registrations | skipped by Query at the expiry, removed by the sweep, back with a Register |
| Problem 3, duplicate registrations | one entry; a retry queues no storage write; a lower epoch is STALE with the stored epoch |
| Problems 4 + 5, server failure and state reconstruction | a node rebuilt from the storage + a peer has the same digest and the zone move it missed; reloaded entries last one lease from the reload; a gone client disappears after it |
| Problem 6, a user moving zones | the new zone at once; an old-epoch heartbeat ignored |
| The storage stopped | Queries, new Registrations, a flag and a Deregister answered from memory in < 200 ms in total; the queue flushes once the storage returns (delete included) |
| A node that missed a zone move | heals by heartbeat UNKNOWN → re-register, or by one anti-entropy exchange |
| Deregister missed by a node | a late copy of the Register is STALE; anti-entropy removes the entry on the node that missed it; gone everywhere |
| Dead client | gone from all three within one lease of its last heartbeat, with anti-entropy every 100 ms: no ping-pong |
| Sync over gRPC (`directory_sync_tests.rs`) | 350 clients, zone moves and a Deregister: equal after one round; start-up takes the first peer that answers and gives up after 2 s; a rebuilding node does not take part; the Digest call |
| AssignmentUpdate (`assignments_tests.rs`) | the highest version kept in all 120 arrival orders; a repeated version is a no-op; active = the owner's last state, found by owner; the backup never moves back and a restarted node reloads it, owner included; an update without its owner is refused |
| Assignment recovery (`assignments_tests.rs`) | storage down at start: both reads UNAVAILABLE, then OK with the stored records once it is back; an empty storage loads as OK and empty; 6 bad records skipped (not JSON, missing fields, unknown state, unset state, version 0, no owner), the others load, all stay in the storage; an update taken before the load is not overwritten by an older stored version; RELEASED, EXPIRED and REVOKED are in the audit before and after a restart; the audit of one owner has all its leases in every state and nobody else's; a valid update replaces a skipped stored object (not JSON, or an unknown state at a higher version) |
| UpdateAssignment (`directory_service.rs`, D-29) | stored through P1's handler; a late or repeated version is OK and changes nothing; no owner = `InvalidArgument`; no store = `Unimplemented`; muted = held, then dropped, nothing recorded |
| PENDING_UPDATE (`directory.rs`, `s3_directory_tests.rs`, D-29) | the newest kept in all 6 arrival orders of 3 copies; other origins, incidents, recipients and equal times all kept; the same update twice kept once; an acked newer one still wins; the update and incident_id survive the storage copy |

**Live** (`crates/client/tests/directory_d17_live.rs`: 3 release nodes, SeaweedFS 4.56, P1's
real client, `--test-threads=1`), 5 / 5 passed:

| Test | Result |
|---|---|
| Restart, 300 clients heartbeating, one node killed hard and started again | all 3 digests equal after **515, 519, 511 ms** (nodes 3, 1, 2) |
| The storage stopped (`docker kill` of the 3 SeaweedFS containers) | 20 new Registers answered in 0-1 ms each; Query from memory; backup written 21.9 s after the containers were started |
| Missed zone move (node 3 muted while the move was sent) | healed **7.0 s** after the unmute by the heartbeat path (no anti-entropy round ran on node 3); with heartbeats paused, **26.4 s** by anti-entropy |
| Deregister missed by node 3 | gone from all 3 after 26.6 s; still gone 35 s later |
| Dead client (heartbeats stopped) | gone from all 3 after 28.0 s; still gone 35 s later |

## Rebuild and anti-entropy (D-19)

The sync code (`directory_sync.rs`) points here and to "Presence rules".

- **Buckets:** 256, bucket = client_id mod 256. An item's hash covers (client_id, epoch, suspect
  flag, tombstone); a bucket's hash is the XOR of its items, updated on every change. Expired
  entries leave the hashes when the sweep removes them (every `directory_sweep_ms`, 1 s). Expiry
  is not in the hash: each node keeps its own, and clients heartbeat to all three nodes.
- **A round with one peer** (2 s per call): `SyncDigest` (our 256 hashes; the peer names the
  buckets that differ) → `SyncBuckets` (the peer's (client_id, epoch, flag, tombstone) in those
  buckets) → `SyncFetch` (the peer's items that are higher; we take them) → `SyncPush` (ours that
  are higher; the peer takes them). Both sides are equal after one round.
- **Higher:** the higher epoch; at the same epoch a tombstone beats a suspect flag, which beats a
  plain entry.
- **Leases travel as durations** (D-19a): an item carries its remaining lease; the receiver sets
  expiry = its own clock + remaining. Expired items are never sent, so a dead client is never
  revived by a peer (tested: no ping-pong).
- **Start:** load the storage (each entry: one lease from the reload), then ask every peer at once
  and sync with the first that answers within 2 s; with none, the storage copy alone is the
  copy. Directory calls answer Unavailable until then.
- **Every 30 s** (`directory_sync_ms`): one round with a random peer the failure detector calls
  alive. A muted node (our stand-in for a network cut) serves no sync call and starts no round.
- **Debug:** `DirectorySync.Digest` returns the node's digest (one value over the 256 buckets),
  entry and tombstone counts, and the 256 bucket hashes: equal digests on all three nodes = the
  same copy.

## Assignment records (D-20, D-29)

**For P2 (the owner side):** send every grant, renewal, release and expiry with P1's
`Directory.UpdateAssignment(AssignmentUpdate)` to all three cloud nodes, in the background, with
`owner` = your own client_id (an update without it is refused: `InvalidArgument`) and a `version`
that rises per lease_id, starting at 1 (the highest version wins; a lower or equal one changes
nothing). The reply is empty and OK, also for a late or repeated version. After a restart, recover your
leases with `Assignments.AuditAssignments(owner = your client_id)` (the contract below). As of Dec 1
the lease manager (#58) does neither yet: nothing sends UpdateAssignment and nothing reads it back.

What the node does: `Directory.UpdateAssignment` (P1's handler in `directory_service.rs`, behind
the same mute gate as every Directory call) stores the update in `assignments.rs`: per lease_id
the AssignmentUpdate with the highest version; a repeated or lower version changes nothing. In
memory first; backup at `assignments/<lease_id>`, moving forward only by version, queued while the
storage is down; not synced between nodes (owners send to all three).
`ActiveAssignments(owner)` returns the records with that owner and state ACTIVE (as the owner last
said it). It is a record, not a decision: the cloud never judges expiry from these times.

### Contract for owners

- **The two `Assignments` calls answer UNAVAILABLE ("assignment backup not loaded") until that
  node has loaded its whole backup.** OK, even with no records, means loaded. The load retries in
  the background (200 ms, doubling, at most 5 s). The directory does not wait for it.
- **`UpdateAssignment` OK means the node holds the record in memory**, with the storage write right
  after. It is taken before the load has finished too; the load never replaces a record with a
  lower or equal version.
- **Suggested: count an update as done at 2 of 3 OKs.**
- **Recovering:** call `AuditAssignments(owner = your client_id)` on all 3 nodes, use the OK
  replies only, at least 2 of the 3 (otherwise retry, and serve no request until this succeeds), and
  merge them by `lease_id` (highest version wins). Then keep the leases that are still ACTIVE. It carries every state, so a release
  that one node missed is not undone by that node's older copy.
- **`units` (field 11) is how many units the lease lends; send it on every update and restore it
  on recovery.** 0 or missing means 1: an update without it, and a stored record from before it,
  are kept and served as 1. It never decides which version wins.
- **`AuditAssignments` returns the latest version the node holds of every `lease_id`, whatever its
  state**, RELEASED, EXPIRED and REVOKED included: of one owner with `owner` set, of everyone with
  0. `ActiveAssignments(owner)` is the ACTIVE subset of one node's copy: do not recover from it.
- **No record is ever deleted**, in memory or in the storage: it is only replaced by a higher
  version, or, for an unreadable stored object, by the next valid update (next point). (Wiping the
  whole bucket between experiment runs removes everything.)
- **A stored record that cannot be served is skipped with a warning** (`lease_id` and reason), and
  the others load; the node then logs "loaded N, skipped M". Skipped: not JSON, missing or wrong
  fields, an unknown or unset state, version 0, and the format from before D-29 (no `owner`). The
  object stays in the storage until a valid update for that `lease_id` replaces it: one the node
  takes, so higher than anything it holds in memory, whatever version the skipped object claims. A
  warning with the `lease_id` is logged.

## PENDING_UPDATE replacement (D-29)

P1's `NOTE_KIND_PENDING_UPDATE` note carries an `update` (a `ForwardMessage`) and its
`incident_id`. The proto says a newer update for the same incident replaces the older one. The
rule here (`directory.rs`, `superseded`):

- **Compared:** two PENDING_UPDATEs for the same recipient (`to`) and the same `incident_id`, whose
  updates come from the same `origin`.
- **Newer:** the higher `update.created_at_ms`, the origin's own clock. The older one is deleted
  when the newer arrives, and an older copy that arrives later is not kept (`note_superseded`;
  the sender still gets OK). An acked (already delivered) newer note still wins.
- **Not compared, both kept:** different origins, or equal times. The same `update.message_id`
  twice (two note_ids) is the same update: the lower note_id is kept.
- **Never used:** the note's `created_at_ms`, which is this node's arrival time. Notes are not
  synced between nodes, so a rule on arrival time would let the three nodes keep different notes.
- Delivery (Register's notes) also skips a superseded note, so a node whose copy holds both
  (e.g. reloaded from a backup written before the delete) still delivers only the newer.

**Why this choice (flagged for P1 and P3):** it is the safest one. It never compares two clients'
clocks, so clock skew can never drop the update that is really the newest; the cost is that a
recipient can get more than one PENDING_UPDATE for an incident when several peers sent one, and it
must handle that. It trusts one origin's clock to move forward; if that clock jumps back, that
origin's later update looks older and is dropped. Not done here: dropping PENDING_UPDATEs when the
incident is resolved or expired (the proto comment mentions it; the directory does not see
incident states).

## Experiment logs (for P6)

Same conventions as the other node logs: one file per node under `logs/`, a `run_id` column,
`wall_ts_us` (microseconds since 1970) so rows join by time, the header written once, columns
found by name. No agreed format for the sync and digest rows existed; these columns are P4's.

Every node writes three files into `logs/` (relative to where it runs), appended to, never
rotated. A new run of the node adds rows under a new `run_id`.

| File | Written by | One row per |
|---|---|---|
| `directory-node<ID>.csv` | P1's `directory_log.rs` (format unchanged); P4 adds the AssignmentUpdate rows | Directory or Assignments call |
| `directory-sync-node<ID>.csv` | P4, `directory_metrics.rs` (new) | anti-entropy round (D-19): the start-up round, then one every 30 s |
| `directory-digest-node<ID>.csv` | P4, `directory_metrics.rs` (new), a 5 s task in `main.rs` | 5 s sample of the node's presence table |

Columns common to all three: `run_id` (the node run's id, the same in all the node's logs),
`node_id` (this node), `wall_ts_us` (wall clock when the row was written, microseconds since
1970; across PCs it is only as good as the lab's clock sync).

**`directory-node<ID>.csv`** (P1's):
`run_id,node_id,call,request_id,client_id,epoch,outcome,duration_us,wall_ts_us`

| Column | Meaning |
|---|---|
| `call` | `register`, `heartbeat`, `deregister`, `query`, `report_suspect`, `leave_note`, `ack_notes`; P4 adds `assignment_update`, `active_assignments`, `audit_assignments` |
| `request_id` | the request's id, empty when the call has none (query, the assignment reads) |
| `client_id` | the client the call is about: register / heartbeat / deregister / ack_notes = the client, report_suspect = the target, leave_note = the recipient, `assignment_update` = the owner (D-29; the holder before), `active_assignments` and `audit_assignments` = the owner (`audit_assignments`: 0 = all); 0 for query |
| `epoch` | register, heartbeat, deregister: the client's epoch; `assignment_update`: the lease's version; empty otherwise |
| `outcome` | register: `created`, `replaced`, `retry` (same epoch; was `refreshed`), `ignored_older`; heartbeat: `alive`, `heartbeat_ignored`, `unknown`; deregister: `deregistered`, `already_gone`; report_suspect: `marked`, `already_suspect`, `unknown_target`, `stale_report` (new: the reporter saw another epoch); leave_note: `note_added`, `note_duplicate`, `note_superseded` (D-29); ack_notes: `acked`; query and the assignment reads: `found:<n>`; `assignment_update`: `taken` or `kept_higher_or_same`; any call: `error:<code>` |
| `duration_us` | time spent handling the call on this node |

**`directory-sync-node<ID>.csv`**:
`run_id,node_id,kind,peer,buckets_compared,buckets_differing,pulled,pushed,duration_us,outcome,wall_ts_us`

| Column | Meaning |
|---|---|
| `kind` | `start` (the start-up round, before the node answers) or `periodic` (every `directory_sync_ms`, 30 s) |
| `peer` | the node synced with; 0 when there was none (see `outcome`) |
| `buckets_compared` | 256 when the peer's bucket hashes came back, else 0 |
| `buckets_differing` | buckets whose hashes differed |
| `pulled` | entries (and tombstones) taken from the peer |
| `pushed` | entries (and tombstones) the peer took from this node |
| `duration_us` | the round's time, digest exchange to the last entry moved |
| `outcome` | `ok`; `no_peer` (start-up: no peer answered within 2 s, so the storage copy alone is the node's copy); `error:<reason>` (commas and line breaks replaced by spaces) |

**`directory-digest-node<ID>.csv`**: `run_id,node_id,digest,entries,tombstones,ready,wall_ts_us`

| Column | Meaning |
|---|---|
| `digest` | one 64-bit value (16 hex digits) over the 256 bucket hashes. Equal on all three nodes = the same presence table |
| `entries` | live entries in the node's memory |
| `tombstones` | Deregister tombstones still held (60 s each) |
| `ready` | `true` once the start-up rebuild is done; `false` while the node still answers UNAVAILABLE |

**The script.** `scripts/directory_metrics.py` (Python 3, standard library only) reads the three
files from one or more folders and finds columns by header name, so added columns do not break it.
Copy each node's `logs/` off its PC, then:

```
python scripts/directory_metrics.py pc1/logs pc2/logs pc3/logs [--run-id RUN]
python scripts/directory_metrics.py --self-test
```

`--run-id` keeps one run when the files hold several. It prints four parts:

1. **Call handling time on the nodes**: per call, n, p50 / p95 / p99 / max in ms; for `query`
   (discovery latency on the node side) also per node; and the count of each `error:` outcome.
2. **Register propagation**: per (client_id, epoch) with a `created`, `replaced` or `retry` row,
   how many reached all 3 nodes and how many fewer, and the spread from the first node's row to
   the last node's (p50 / p95 / p99 / max). This is how far apart one write arrived on the nodes.
3. **Presence-table convergence**: the share of 5 s samples at which all nodes are ready with the
   same digest, and per Register, the time from its first row to the first later sample where all
   agree (resolution: the 5 s sample period, so it is an upper bound). Registers with no later
   agreeing sample are counted.
4. **Anti-entropy rounds** per node: rounds (ok and start), rounds that moved entries, totals
   pulled and pushed, duration p50 and max, and the outcome of every round that was not `ok`.

`--self-test` writes a small fixture (3 nodes; 3 Registers, one that never reached node 3; node
3's digest differing for the first two samples) into a temporary folder and checks the printed
values against ones worked out by hand: 2 of 3 registrations on all nodes, spread p50 2 ms, 4 of
12 samples agreeing, convergence p50 7,999.5 ms and max 9,999 ms. It exits non-zero if any differ.

Example, the logs of the clean 1,000-client run with re-registration every 10 s (434,643 rows,
`D:\Temp\storage-scratch\d7b\run-1796136244-1000-open`): Query p50 6.4 ms, p99 39.0 ms on the
nodes; 13,000 of 13,000 registrations reached all 3 nodes, first-to-last spread p50 3.2 ms, p99
502 ms.

## Before and after: Query under load (D-17, Dec 1)

Same harness both times (`crates/client/examples/dir_load.rs` on `p4/directory-e2e`): 3 release
nodes on one laptop, SeaweedFS 4.56 (`deploy/seaweedfs-docker`, a fresh cluster per size), N
clients on **P1's real `Presence`** (every Query to all three nodes, first answer wins), 2 min per
run. Open loop: 1 Query/s per client, P1's 1 s per-node timeout. Closed loop: the next Query 1 s
after the previous one was sent or at once if its answer came later, 35 s timeout. Churn: every
client re-registers every 30 s. After D-17 the clients also run P1's heartbeat loop (every 10 s).
SeaweedFS requests/s from the gateways' `SeaweedFS_s3_request_total`. "Open at the end" = still
in flight when the 2 min ended (not a timeout).

| Clients | Loop | Before (full scan of SeaweedFS): answered | Before: p50 / p95 / p99 | Before: SeaweedFS req/s | **After (memory): answered** | **After: p50 / p95 / p99** | After: SeaweedFS req/s |
|---|---|---|---|---|---|---|---|
| 300 | open | 0 of 36,000 | — | 935 (104,640 LIST errors) | 35,994 of 36,000 (6 open at the end) | **1.1 / 2.5 / 4.0 ms** | 65 |
| 300 | closed | 49 of 1,200 | 33.1 / 34.8 / 34.9 s | 7,123 | 35,684 of 35,684 | **3.2 / 5.8 / 7.4 ms** | 65 |
| 600 | open | 0 of 72,000 | — | 461 | 71,993 of 72,000 | **2.6 / 4.9 / 6.3 ms** | 122 |
| 600 | closed | 0 of 2,400 | — | 6,016 | 71,565 of 71,587 | **6.6 / 13.8 / 19.1 ms** | 122 |
| 1,000 | open | 0 of 120,000 | — | 2,473 | 119,990 of 120,000 | **5.8 / 22.1 / 79.1 ms** | 196 |
| 1,000 | closed | 0 of 4,146 | — | 3,198 | 115,253 of 116,007 (754 open at the end) | 47.0 / 850.6 / 1,970.9 ms | 161 |

Registrations (30 s churn): before, 3 of 1,200 (300 open) down to 0 of 4,000 succeeded; after,
**all** succeeded in every run except 1,000 closed (3,955 of 4,000, the rest open at the end;
p99 3.4 s). After D-17 Queries send nothing to the storage: what remains is the churn's backup
writes plus about 24 requests/s that are there even with no directory traffic (the ramp's
SeaweedFS column; the nodes' other background work, source not broken down).

**Stress point, 1,000 clients, open loop, re-registering every 10 s (100/s), reported separately:**

| | Queries answered | Query p50 / p95 / p99 | Registrations OK | SeaweedFS req/s |
|---|---|---|---|---|
| Before | 0 of 120,000 | — | 2 of 12,000 | 1,027 |
| After | 118,181 of 120,000 (1,805 timed out at 1 s, 14 open at the end) | 67.7 / 548.6 / 837.4 ms | 11,534 of 12,000 (466 timed out) | 337 |

At 1,000 clients with heavy churn the one laptop (3 nodes, the 1,000-client harness and
SeaweedFS) is near its limit: the 1,000 closed run and the 10 s churn run show timeouts.

**Note on the timeouts in the 10 s churn run.** They were seen once: 1.5% of Queries (1,805 of
120,000) and 3.9% of Registers (466 of 12,000). A clean rerun of the same settings with CPU
sampling of every process had none: 119,968 of 120,000 Queries answered (the other 32 open at the
end, 0 timeouts), 12,000 of 12,000 Registers answered, Query p50 / p95 / p99 6.5 / 37.9 / 158.6
ms, and no process pegged (1.0 = one logical core busy: each node mean 1.8, max 3.3; the harness
mean 0.8, max 1.65; each SeaweedFS container mean 0.6–0.7, max 1.1). So the cause of the first run's timeouts is unconfirmed; most likely contention on the
single laptop. Raw: `D:\Temp\storage-scratch\d7b\` (`out-after-1000-open-reg10.txt` for the first
run; `out-cpu-1000-open-reg10.txt`, `cpu-*.csv` and `cpu-analysis.txt` for the rerun).

**Ramp, 300 clients, no churn, no heartbeats, open loop, 1 min per step** (the same settings as
the baseline ramp):

| Queries/s (total) | Before: answered | Before: p50 / p95 / p99 | Before: SeaweedFS req/s | After: answered | After: p50 / p95 / p99 | After: SeaweedFS req/s |
|---|---|---|---|---|---|---|
| 5 | 291 of 300 | 140 / 478 / 615 ms | 4,234 | 300 of 300 | 0.7 / 1.1 / 1.3 ms | 24 |
| 10 | 525 of 600 | 324 / 898 / 972 ms | 8,273 | 600 of 600 | 0.7 / 1.1 / 1.4 ms | 25 |
| 20 | 16 of 1,200 | (16 samples) | 10,038 | 1,200 of 1,200 | 0.6 / 1.1 / 1.4 ms | 25 |
| 40 | 6 of 2,400 | (6 samples) | 11,010 | 2,400 of 2,400 | 0.6 / 1.1 / 1.5 ms | 24 |
| 100 | — | — | — | 5,999 of 6,000 | 0.5 / 1.1 / 1.5 ms | 25 |
| 200 | — | — | — | 11,999 of 12,000 | 0.6 / 1.6 / 2.2 ms | 24 |
| 400 | — | — | — | 23,998 of 24,000 | 0.6 / 1.8 / 2.5 ms | 25 |
| 1,000 | — | — | — | 59,990 of 60,000 | 0.8 / 3.5 / 4.5 ms | 24 |

The scan topped out at about 9 Queries/s; memory answered every step up to 1,000 Queries/s with
p99 under 5 ms and no timeout (the few missing were open at the end of the minute), so the stop
rule (p99 > 1 s or timeouts) was not reached. Raw results: `D:\Temp\storage-scratch\d7b\`
(`res-*.json`, node logs, `docker stats`).

## Query latency with 300 clients: full scan vs index (D7, Dec 1, before D-17)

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

## Notes

- `S3Store` changes: `get`, `put`, `try_delete_if_match`, `Cond` and `Put` are now `pub(crate)`; new `list_keys`, `delete_any` and (tests only) `drop_bucket`; `put` treats 404 on `If-Match` as a lost swap.
- `fake_s3.rs` is now the same file on this branch and on `p4/f4-check` (content-hash ETags, 404 for `If-Match` on a missing key).
- **Merge note (p4/directory + p4/f4-check):**
  - `fake_s3.rs`, the `put` 404 fix and `S3Store::drop_bucket` are identical on both branches: keep one copy of each;
  - keep **one** copy of `S3Store::list_keys` (both branches add it; they do the same);
  - the D-13 tests already pass under content-hash ETags (rerun on `p4/f4-check`: 6 / 6, 0 violations), and live on SeaweedFS 4.56; rerun `cargo test -p node s3_race_tests` after the merge anyway.
