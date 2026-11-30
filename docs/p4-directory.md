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

Each check is written once over `Arc<dyn DirectoryStore>`. It runs on the **fake S3 gateway** (`fake_s3.rs`: in-process, `S3Store`'s real HTTP code, content-hash ETags like SeaweedFS), on **P1's in-memory store** where it applies, and as a **live SeaweedFS** copy marked `#[ignore]` until Docker is free:
`RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_directory -- --ignored`.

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

Results: `cargo test --workspace` is green. Node: **205 passed, 0 failed, 20 ignored** (7 new live directory tests + 13 existing live S3 tests). The register-vs-report race had no lost update in 200 rounds on each store, with both winners seen:
- fake S3: report first and cleared by the register 4 + 6, flag left on the new epoch 96, stale report 94;
- memory: 45 / 55 / 47 / 53.

**Not run:** the live SeaweedFS tests (Docker in use).

## Notes

- `S3Store` changes: `get`, `put`, `try_delete_if_match`, `Cond` and `Put` are now `pub(crate)`, and there are new `list_keys` and `delete_any`. D-13 (branch `p4/f4-check`) also adds a `list_keys`; merge by keeping one.
- `fake_s3.rs` is the same file as on `p4/f4-check`, except that ETags are now content hashes.
- **Merge note (p4/directory + p4/f4-check):**
  - keep the **content-hash** fake gateway from this branch (it matches SeaweedFS's ETags);
  - keep **one** copy of `S3Store::list_keys` (both branches add it; they do the same);
  - **rerun the D-13 tests** (`cargo test -p node s3_race_tests`) under content-hash ETags. On p4/f4-check they ran with counter ETags; a claim body always holds a fresh `attempt_id` and expiry, so they should pass, but that has not been run.
