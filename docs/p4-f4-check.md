# P4 — Fix 4 check: committing plans with several resources

Date: 2026-11-30. Branch `p4/f4-check` (from `origin/main` at `2c2f707`).
Tests: `crates/node/src/f4_check.rs`. Run with `cargo test -p node f4_check -- --nocapture`.
Nothing was run against SeaweedFS/S3.

## Verdict

| Question | In-memory store + handler | S3 store (code reading only) |
|---|---|---|
| Claims taken in lowest resource-id order | Not applicable: no claims are taken one at a time. The whole plan is checked and written under one lock. | **Yes**: `order.sort_by_key(resource_id)` (`s3_store.rs:609`) |
| On a conflict, every claim already taken is released | Nothing is written before every check passes, so there is nothing to release | **Yes** on every failure path before the commit point. The release is best effort, though (see S3-2). |
| No partial plan is ever committed | **Holds**: 0 violations in 6,000 races | Holds, except in the timing gap S3-1 (**a gap, with a failing test**) |
| No deadlock with the same set in opposite order | **Holds**: every run finished | Cannot deadlock: claims never wait. The sorted order also stops both sides from aborting. |

One design question for the team: a loser can commit a **short** plan, with fewer resources than its severity asks for (see "Short plans" below). That matches P2 Fix 4 as documented, but not the expectation "a full alternative plan or queued".

## 1. The commit path today

**Handler** (`service.rs:285-359`, `handle_submit`): snapshot → planner → `store.commit`. On `ResourceTaken` it takes a fresh snapshot and plans again, up to `MAX_PLAN_ATTEMPTS = 3`. After 3 conflicts it returns `Aborted` and the client retries with the same `request_id`. The handler never edits a plan; whatever the planner returns is committed whole or not at all.

**In-memory store** (`store.rs:112-166`): one `RwLock` write guard for the whole call.
1. Checks `plans_by_request` (dedup) and `resolved_incidents`.
2. Checks every planned resource: it must exist, be unassigned, and appear only once in the plan. The first failure returns `ResourceTaken` **before anything is written** (`store.rs:129-138`).
3. An empty plan is queued (`Pending`).
4. Only then are all assignments, the incident and the plan inserted.

So the in-memory store has no claims, no ordering to get wrong, and nothing to release. Atomicity comes from the lock. One cosmetic difference from S3: `ResourceTaken` reports the first conflict **in plan order** (score order), not the lowest id. Only the debug log uses it.

## 2. Tests (in-memory backend)

Resources are placed so the real planner picks the intended sets (checked by `planner_picks_the_intended_sets`). Every incident has severity 5, so it wants 2 resources. Each run starts both requests behind a `Barrier` on a 4-thread runtime, with a 5 s deadline per run (a deadlock = a run that never finishes). After **every** run, `check_invariants` checks:

1. no resource has two holders;
2. **all-or-nothing**: a committed request holds exactly its stored plan's resources;
3. **no leak**: an uncommitted request holds nothing, and every held resource belongs to a stored plan.

Two layers:
- **Store**: `InMemoryStore::commit` with the exact forced sets, then the handler's replan loop (fresh snapshot + real planner, up to 3 tries).
- **Handler**: the real `NodeService::submit` (election, snapshot, planner, commit, through the mute-gated store).

Results, 1,000 runs each (release build; the debug build passes the same assertions):

| Scenario | Layer | Outcome of the loser | Violations |
|---|---|---|---|
| {R1,R2} vs {R2,R3}, plus spare R4 | store | 1000× lost on **R2**, replanned to a full 2-resource plan | 0 |
| {R1,R2} vs {R2,R3}, no spare | store | 1000× lost on **R2**, replanned to a **1-resource** plan | 0 |
| {R1,R2} vs {R2,R1}, no spare | store | 1000× queued (`Pending`), holds nothing | 0 |
| {R1,R2} vs {R2,R1}, plus spares R3,R4 | store | 1000× full 2-resource alternative (lost on R1: 999, on R2: 1) | 0 |
| overlap + R4 | handler | plan sizes A/B = 2/2 in all 1000 | 0 |
| overlap, no spare | handler | 1/2 in 981, 2/1 in 19 (both orders seen) | 0 |
| opposite, no spare | handler | 0/2 (queued) in 988, 2/0 in 12 (both orders seen) | 0 |
| opposite + R3,R4 | handler | 2/2 in all 1000 | 0 |

In every run, exactly one request got R2 (or the contested pair). No request ever got `Aborted`. Every reply matched the stored plan, and an empty reply meant queued with nothing stored. No run hit the deadline.

Limit: the race is lopsided (one side usually wins), because the lock serializes the two commits. Both win orders do occur in the handler runs, and the lock makes the order irrelevant to correctness anyway.

### Short plans (design question, not a bug)

The planner keeps "up to" `wanted` free resources (`planner.rs:62`, `scored.truncate(wanted)`), and DESIGN_LOG "P2 Fix 4" documents this: *"If fewer resources are available, it selects all available resources."* So in the overlap case with no spare, the loser commits {R3} or {R1}: **one** resource for an incident that wanted two. It is committed whole and atomically, so it is not a partial commit in the storage sense. But:
- it is not "a full alternative plan or queued";
- a stored plan is final for its `request_id`, and only **empty** plans go to the pending queue. So that incident never gets its second resource, even after resources free up.

If the intended rule is "all wanted resources, or queue", the change goes in the planner (return an empty plan when fewer than `wanted` are free) or in the handler. `store_overlapping_sets_without_spare_loser_gets_a_short_plan` pins today's behaviour and should be flipped if the rule changes. **This needs a team decision (P2 + P4).**

## 3. S3 store claim path (read, not run)

`S3Store::commit` (`s3_store.rs:555-697`):
1. `requests/<id>` exists → `AlreadyCommitted`. Resolved → `IncidentResolved`. Empty plan → queue.
2. Same unknown/duplicate-resource rule as memory (`:597`).
3. Claims each resource **sorted by id** (`:609`). Each claim is create-if-absent, or an `If-Match` takeover if the existing claim is ours or expired and uncommitted. Claims **never wait**: a held resource returns `ResourceTaken` at once.
4. On `ResourceTaken`, a transport error, the half-lease timeout or "incident resolved meanwhile", it **releases every claim held so far** (`:615, :621, :628, :638, :643`).
5. Commit point: a create-if-absent PUT of `requests/<id>`, holding the full plan. Won → confirm the claims. Lost → release the claims the stored plan does not use. PUT error → keep the claims on purpose; they expire.

Order and release logic: **same intent as memory, and correct**. Ordering matters here, unlike in memory, because claims are separate objects. With {R1,R2}/{R2,R1}, both sort to R1→R2 and meet on R1, so the loser holds nothing. With {R1,R2}/{R2,R3} only one side can hold R2, and a sorted order cannot form a cycle, so at most one side aborts. Since claims never wait, deadlock is impossible even without the sort; the sort prevents the "each holds half, both abort, both retry" livelock.

Differences from the in-memory store:

**S3-1 (gap; fixed by D-13, see section 5).** The half-lease check runs before two more gateway calls. The commit gives up only if `elapsed > lease/2` **after the last claim** (`:626`). After that check it still makes two calls before the commit point: `incident_is_resolved` (`:636`, a GET) and the `requests/<id>` PUT (`:656`). Each is allowed `request_timeout_ms`, and the wait for one of the `MAX_INFLIGHT_CALLS` slots is not covered by any timeout. With the defaults (lease 10,000 ms, timeout 2,500 ms), and with the smallest lease the config check accepts (`lease_ms = 4 × request_timeout_ms`, `config.rs:191`), the record can land **at exactly the lease**. There is no margin for slot waits or the clock offset between machines, and expiry compares wall clocks across machines.

The consequence: if the claims expire before the PUT lands, another request's `claim()` sees `Expired`, and `committed_with` finds no record yet, so it takes the claim over. The sweeper may also delete it. Then our record lands, and **two stored plans name the same resource**, while our plan no longer holds all its claims. Our `confirm` fails its `If-Match` silently. That is both a double booking and a partial commit. It needs a gateway stall of about 5 s across those two calls, so it is rare, but the comment in `config.rs:189` ("the commit gives up if half the lease passes before the record is written") does not hold.

The first version of this check pinned the gap with an offline test of the config arithmetic. Section 5 replaces it with a fault-injected test and describes the fix.

**S3-2.** Release is best effort. `release()` is a `DELETE If-Match`; a failure is only logged (`:504`), and the claim then holds the resource until its lease ends (10 s) plus the next sweep (every 5 s). This is a **temporary** leak, never a permanent one. Memory never leaks.

**S3-3.** Claims are visible before the commit. Between the first claim and the record, other nodes' snapshots (one listing of `claims/`) count those resources as taken. A third request may then replan, get a short plan, or queue because of claims that are about to be released. This costs liveness, not correctness.

**S3-4.** Ambiguous `ResourceTaken`. `claim()` gives up after 4 lost swap rounds (`:462`) and reports the resource as taken even if it ends up free. This costs liveness only.

**S3-5.** Which resource is reported: S3 reports the lowest contested id (sorted); memory reports the first in plan order. Log-only.

**S3-6.** A record PUT that times out keeps its claims on purpose (`:695`): if the PUT landed, they are right; if not, they expire. Same reasoning as S3-2.

## 5. Before and after D-13 (S3-1)

### The bug (before)
The lease decided correctness. A holder's claims protected its resources only until `expires_at_ms`. A taker treated an expired claim as free once `requests/<holder>` was absent. Nothing stopped the holder from writing `requests/<holder>` a moment later, so a holder stalled at its commit write (gateway stall, GC pause, mute) could commit a plan whose resource another request had just taken. The "half the lease left" guard ran before two more gateway calls, so it narrowed this window but never closed it.

**Reproduced** with the in-process fake gateway (`crates/node/src/fake_s3.rs`, which runs `S3Store`'s real HTTP code). In `holder_stalled_past_its_lease_never_shares_a_resource_1000_runs`, holder A claims R1, R2 and is parked at its `requests/` write past its lease. Then B commits {R2, R3}, and then A's write lands. **On the old code: 1000 of 1000 runs failed, 2000 violations.** In every run, R2 was in both committed plans, and A's plan named R2 while R2's claim named B.

### The fix (D-13)
- **Attempts.** Every `commit` call is one attempt with a random `attempt_id` (UUID v4). Claims record `(request_id, attempt_id)`.
- **Decision record** `decisions/<request_id>/<attempt_id>`, created with `If-None-Match: *`. `COMMITTED` holds the incident and plan. `ABORTED` holds who aborted it (`by_request`, `by_attempt`), the wanted `resource_id`, a reason, and the aborter's clock (for logs only).
- **Commit path.** Claim in lowest-id order (unchanged), then create the decision as `COMMITTED`: **this is the commit point**. Then write `requests/<request_id>` as before. On a 412 (the record says `ABORTED`), release this attempt's claims and return `ResourceTaken`, so the handler's existing replan loop retries as a new attempt.
- **Takeover of an expired claim.** First create the holder attempt's decision as `ABORTED`. If that succeeds, swap the claim with `If-Match` on its ETag (as before). If it gets 412 and the record says `COMMITTED`, the resource is held: leave it, and write `requests/<holder>` from the record if it is missing. Before any of this, a taker checks `requests/<holder>`: an answer is final, so a claim of any *other* attempt of that request, or one its plan does not use, is free.
- **Time.** The lease only decides *when* another request may try to abort the holder. The half-lease guard is **removed**: a slow attempt is safe, because if it was aborted meanwhile, its `COMMITTED` create fails. A claim of an earlier attempt of the *same* request may be settled at once, so a client retry after a crash still does not wait for the lease.
- **Lookup and retry** are unchanged: `requests/<request_id>` has the same key and still holds the plan (plus an `attempt_id` field that older readers ignore). `retry_and_lookup_return_the_stored_plan_as_before` checks this, and checks that a retry starts no attempt.
- **ETags.** SeaweedFS ETags are content hashes, so `If-Match` is only safe if no two writes of a key have identical bytes. A claim body carries a fresh `attempt_id` and an expiry time, and decision records are only ever created, never swapped. The fake gateway now uses content-hash ETags like SeaweedFS (see section 6), so it would catch an ABA on identical bytes.

### Crash after `COMMITTED`, before `requests/<request_id>`
The attempt is committed, because the decision record is durable and holds the incident and plan. The answer is written by whoever meets it first, always create-if-absent, so it is written at most once:
1. a takeover that hits one of its claims: the abort gets 412 `COMMITTED`, so it rolls forward and leaves the resource alone;
2. a client retry of the same request that plans an overlapping resource: it settles the old attempt's claim, finds `COMMITTED`, rolls forward and returns `AlreadyCommitted` with the **original** plan;
3. the sweeper (every 5 s), via `sweep_decisions`: any request with a `COMMITTED` decision and no `requests/` record is rolled forward.

If the retry plans *different* resources (the snapshot shows the old claims as taken) and answers first, the old `COMMITTED` attempt is simply superseded: its claims name an attempt that is not the answer, so they are free and the sweeper removes them.

### Garbage
- **Decision records of answered requests:** the sweeper deletes every attempt's record except the winner's at once. It deletes the winner's once none of its claims is unconfirmed. Until then, a taker that read an old, unconfirmed claim could otherwise abort a committed attempt; after confirmation, its stale `If-Match` fails.
- **`ABORTED` records of requests with no answer** are kept: deleting one would let a stalled attempt write `COMMITTED` later. There is one per takeover, and takeovers only follow a crash or a stall. The bucket is reset between runs. If this ever grows, the rule to add is "delete once `requests/<id>` exists" (already done) or an explicit "request abandoned" marker; never a time limit.
- **Claims of aborted attempts:** freed like any free claim, by a takeover or by the sweeper after their lease (which still only schedules the check).

### Tests (after)
All run against the fake gateway, with no Docker, 1,000 runs each, and the same invariant check after every run: no resource in two stored plans, and every resource of a stored plan has a claim for that incident.

| Test | What is injected | Result |
|---|---|---|
| `holder_stalled_past_its_lease_never_shares_a_resource_1000_runs` | A parked at its `requests/` write past its lease; B wants R2 | **0 violations** (old code: 2000). B got `ResourceTaken` on R2 1000/1000 and rolled A forward 1000/1000; A `Committed` |
| `commit_and_abort_race_on_one_record_both_orders_1000_runs` | A's `COMMITTED` and B's `ABORTED` both parked on the same key; released in each order | **0 violations**. A first: A committed, B refused R2. B first: A refused, gave R1 back, B committed |
| `crash_after_committed_before_the_answer_is_finished_not_lost_1000_runs` | A's `requests/` write fails after `COMMITTED`; recovery by takeover / same-request retry / sweeper | **0 violations**. The answer is A's original plan in all 1000; the retry gets `AlreadyCommitted(original)` |
| `racing_requests_with_instant_lease_expiry_never_double_book_1000_runs` | 1 ms lease, 6 requests (1-3 resources each) on 5 resources and 3 nodes | **0 violations** in 6000 commits (2378 `Committed`, 3622 gave up after 5 `ResourceTaken`). Every `Committed` found its own plan stored |
| `retry_and_lookup_return_the_stored_plan_as_before` | retry on another node with a different plan | stored plan returned; no new attempt or claim |
| `sweeper_collects_decisions_of_answered_requests_only` | an aborted attempt, then its request answered | only the `ABORTED` record of the unanswered request stays; after it is answered, `decisions/` is empty |

Full suite: `cargo test --workspace` is green (node: 186 passed, 15 ignored; the ignored ones are the live-gateway tests, run in section 6). The D-13 tests take about 1 minute in debug.

Test-infrastructure note: the first 1,000-run attempt ran Windows out of local ports (about 13,800 sockets in TIME_WAIT), because every store opened fresh connections. Stores in tests now share one HTTP client per fake gateway (`S3Store::connect_with`).

## 6. On SeaweedFS 4.56 (live)

Cluster: `deploy/seaweedfs-docker` (3 containers, SeaweedFS 4.56, the lab's flags).

### Bug found live: 404 instead of 412
SeaweedFS (like AWS S3) answers **404 NoSuchKey, not 412**, to `If-Match` on a key deleted since it was read. The fake answered 412 there, and `S3Store::put` only treated 412 as a lost swap. So a takeover whose expired claim was deleted just before its `If-Match` swap failed with `StateUnavailable` instead of looking again.
- **Before the fix**, live chaos run (1,000 runs): 801 of 6,000 requests got `StateUnavailable: PUT claims/N: HTTP 404`. There were **no** double bookings and no partial commits; requests failed, nothing was booked wrongly.
- **Fix:** `put` treats 404 on an `If-Match` PUT as `Lost` (the caller re-reads). The `If-Match` DELETE path already treated 404 as "gone". The fake now answers 404 too.
- **Test:** `takeover_swap_on_a_claim_deleted_meanwhile_looks_again_and_commits` deletes the claim right before the taker's swap. It fails without the fix with the same `PUT claims/1: HTTP 404`.

### Results

| Suite | Result |
|---|---|
| D-13 tests on the fake, with content-hash ETags and 404s | 6 / 6 + the new test; 0 violations (chaos: 2,369 `Committed`, 3,631 `ResourceTaken`) |
| `s3_store` live tests (`cargo test -p node s3_store -- --ignored --test-threads=1`) | **12 / 12 passed** |
| `live_retry_and_lookup_return_the_stored_plan_as_before` | passed |
| `live_racing_requests_with_instant_lease_expiry_never_double_book_1000_runs` | **passed**: 6,000 requests, **0 violations** (no double booking, no partial commit, every `Committed` found its own plan); 2,390 `Committed`, 3,565 `ResourceTaken`, 45 `StateUnavailable`, all of them gateway timeouts |

- `commit_race_exactly_one_committed_100_times` also failed on `main`: it committed **empty** plans, which are queued as `Pending` since 7fdb9b1. It now gives each node its own resource, and also checks that every loser gets the winner's plan.
- The four D-13 tests that stall one PUT at the gateway (`hold_puts`) only run on the fake: live SeaweedFS cannot stall a single write.
- **Gateway timeouts.** With a 1 ms lease, every claim is taken over constantly. Under that load SeaweedFS occasionally takes more than the 2.5 s request timeout to answer one request (8 of 1,800 requests in a 300-run diagnosis). The answer is `StateUnavailable`, which is the designed behaviour (the client retries), so the live chaos test counts and prints timeouts separately and fails only on a safety violation or any other error.

### How to run

```bash
docker compose -f deploy/seaweedfs-docker/docker-compose.yml up -d     # SeaweedFS 4.56
RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_store -- --ignored --test-threads=1
RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_race_tests::live -- --ignored --test-threads=1 --nocapture
cargo test -p node s3_race_tests          # the fake-gateway D-13 tests (no Docker)
```
The live chaos test takes about 20 minutes (`D13_LIVE_RUNS=300` for a shorter run). Each live test empties and deletes its bucket at the end and fails if it cannot: SeaweedFS gives every bucket its own volumes, and about 12 leftover buckets fill the Docker cluster (then every PUT answers HTTP 500). After a test that panicked midway, `sh scripts/wipe-test-buckets.sh` deletes leftover test buckets (only `t-*`, `rm-dir-test-*`, `d13-live-*`).

## 4. Side observation

`service::tests::slow_plan_is_saved_even_if_the_caller_stops_waiting` **fails under `cargo test --release`**: the 20,000-iteration plan finishes in under 20 ms there, so `gave_up.is_err()` is false. It passes in the default debug build (179 passed, 0 failed). This is unrelated to Fix 4, but worth knowing if anyone runs the suite in release.
