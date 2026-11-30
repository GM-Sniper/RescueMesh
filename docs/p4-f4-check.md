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

**S3-1 (gap, failing test).** The half-lease check runs before two more gateway calls. The commit gives up only if `elapsed > lease/2` **after the last claim** (`:626`). After that check it still makes two calls before the commit point: `incident_is_resolved` (`:636`, a GET) and the `requests/<id>` PUT (`:656`). Each is allowed `request_timeout_ms`, and the wait for one of the `MAX_INFLIGHT_CALLS` slots is not covered by any timeout. With the defaults (lease 10,000 ms, timeout 2,500 ms), and with the smallest lease the config check accepts (`lease_ms = 4 × request_timeout_ms`, `config.rs:191`), the record can land **at exactly the lease**. There is no margin for slot waits or the clock offset between machines, and expiry compares wall clocks across machines.

The consequence: if the claims expire before the PUT lands, another request's `claim()` sees `Expired`, and `committed_with` finds no record yet, so it takes the claim over. The sweeper may also delete it. Then our record lands, and **two stored plans name the same resource**, while our plan no longer holds all its claims. Our `confirm` fails its `If-Match` silently. That is both a double booking and a partial commit. It needs a gateway stall of about 5 s across those two calls, so it is rare, but the comment in `config.rs:189` ("the commit gives up if half the lease passes before the record is written") does not hold.

Failing test: `f4_check::s3_claims_cannot_expire_before_the_commit_point`. It checks the config arithmetic offline and is `#[ignore]`d so the suite stays green. Run it with `cargo test -p node f4_check -- --ignored`. Today it fails with: `lease 10000 ms, timeout 2500 ms: the record can land 10000 ms after the first claim`. Not fixed. Fix directions to discuss: move the deadline check to just before the PUT, and require `elapsed + request_timeout < lease − margin`; or count the slot wait inside the timeout; or tighten the config rule.

**S3-2.** Release is best effort. `release()` is a `DELETE If-Match`; a failure is only logged (`:504`), and the claim then holds the resource until its lease ends (10 s) plus the next sweep (every 5 s). This is a **temporary** leak, never a permanent one. Memory never leaks.

**S3-3.** Claims are visible before the commit. Between the first claim and the record, other nodes' snapshots (one listing of `claims/`) count those resources as taken. A third request may then replan, get a short plan, or queue because of claims that are about to be released. This costs liveness, not correctness.

**S3-4.** Ambiguous `ResourceTaken`. `claim()` gives up after 4 lost swap rounds (`:462`) and reports the resource as taken even if it ends up free. This costs liveness only.

**S3-5.** Which resource is reported: S3 reports the lowest contested id (sorted); memory reports the first in plan order. Log-only.

**S3-6.** A record PUT that times out keeps its claims on purpose (`:695`): if the PUT landed, they are right; if not, they expire. Same reasoning as S3-2.

## 4. Side observation

`service::tests::slow_plan_is_saved_even_if_the_caller_stops_waiting` **fails under `cargo test --release`**: the 20,000-iteration plan finishes in under 20 ms there, so `gave_up.is_err()` is false. It passes in the default debug build (179 passed, 0 failed). This is unrelated to Fix 4, but worth knowing if anyone runs the suite in release.
