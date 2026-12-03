# Report section: Changes after Phase 1 feedback (draft, P6)

**Status: draft, Dec 3.** Owner: P6 Habiba. Phase 1 is regraded only from what this section says we
changed, so every row names the change, where it is in the code, and the evidence.
Each fix owner checks their row. Blanks marked **[lab Dec 3]** are filled from tonight's runs.

## What the feedback said

Phase 1 got 14.25 out of 20. The points were lost on four things:
1. **Relying on the storage**: the nodes kept no state of their own, so a storage problem was a system problem.
2. **Relying on clocks**: times compared across machines.
3. **Tests that did not isolate the property** they claimed to test.
4. **Missing guarantees**: behaviours we described but did not prove (an empty plan, one resource per plan, a slow return after a power cut).

Our own lab runs (Nov 1–5) found five concrete problems, which became Fixes 1 to 5. The rest of the
feedback became the items marked "(grading)" in the Phase 2 build plan (second table).

## The five fixes

| # | Problem in Phase 1 | What we changed | Where | Evidence | Owner |
|---|---|---|---|---|---|
| 1 | When every resource was taken, the node **saved an empty plan as the final answer**. Every retry got the same empty plan, even after a resource was freed. | An empty plan is no longer final. The request is **queued** (in the shared storage, so any node can retry it), holds no resource, and is planned again by a dispatcher on every node (once a second, oldest first) and on every retry with the same `request_id`. The client treats "queued" as not final and keeps following up. | `crates/node/src/service.rs` (`handle_submit`), `dispatch.rs`, the pending queue in the store; PR #46; `docs/p1-design-log.md` | Test: all resources taken, one freed, the same `request_id` returns a real plan (PR #46). Measurement: loadgen now counts a request as **met** only when it gets a resource, at once or later from the queue (`final` column), and reports how long queued requests waited. **[lab Dec 3]**: met % and queue wait, mean ± sd over 3 runs. | P1 Ramy (with P4) |
| 2 | With one PC's SeaweedFS stopped, **about 30% of saved objects could not be read** (Nov 1 test). | Investigated rather than patched: on the pinned layout, **0 acknowledged objects were lost or stayed unreadable** after one PC was hard-killed, cut off, or killed mid-write (2,000 writes); reads stall 5–10 s and are all back within about 30 s. The 30% did not reproduce. The investigation found a real risk instead: SeaweedFS 4.48 can let **two writers both win** a conditional write while a PC dies or rejoins. We now **pin SeaweedFS 4.56**, which fixes it. | `docs/p4-storage-investigation.md`, `scripts/lab-seaweedfs.sh` (refuses any other version); PR #55 | 4.48: 10 power cuts with 3-way races gave **273** double winners. 4.56, same test: **0**. Lab re-check: P4's N1 race test and N3 power-off test (`docs/lab-runbook.md`). **[lab Dec 3]**: N1 / N3 results. | P4 Yasmina (with P5) |
| 3 | The fault injector picked its victim with a **coordinator rule** (the lowest live node decided every fault), not with the election the spec asks for. | The victim is **elected** with the same election as requests: election ID `fault-<round>`, each node bids a seeded score, the lowest wins. A fault happens only when all three bid and are ready; never two nodes silent at once. The metric scripts leave `fault-` elections out of the request-election numbers. | `crates/node/src/fault_round.rs`, hooks in `election.rs`; PR #44. Scripts: `elections` (P6) | 12 tests, including 3 real nodes never two silent at once and an even spread of victims; fault rounds visible in `elections-node*.csv`. | P5 Ziad (P3 review, P6 scripts) |
| 4 | **A plan could hold only one resource** (`scored.truncate(1)` in the planner). | The number of resources follows the severity: 1–3 → 1, 4–7 → 2, 8–10 → 3. Ties are still broken by lowest resource ID, so plans stay deterministic. The commit claims all of them in lowest-ID order and releases them all on a conflict. | `crates/common/src/planner.rs`; PR #43. Commit check: `docs/p4-f4-check.md`, PR #53 | Planner tests: several resources, fewer free than wanted, none free. P4's check: two requests with overlapping sets never share a resource. **[lab Dec 3]**: latency and throughput re-measured (more resources per plan = more storage calls per request), mean ± sd over 3 runs, next to the Phase 1 numbers. | P2 Laila (P4 check, P6 re-measure) |
| 5 | After a **PC was unplugged**, SeaweedFS was down and slow to return, and requests failed. | Measured the cause: when the PC holding the storage's leader dies, writes hang for **17.5–18.3 s** (crash) or **24–27 s** (network or power cut): the leader election plus a fixed 15 s warm-up of the new leader. The client now **retries until a 35 s deadline** (3 s per attempt, random backoff 0.25 s doubling to 4 s) instead of 3 tries, so a request survives the stall. A restarted node must pass the rejoin rule (state readable, a peer heard) before it can win an election. | `docs/p4-storage-investigation.md` §8; D-14 in `crates/client/src/lib.rs`; PR #62 | Docker measurements in §8. **[lab Dec 3]**: P4's N3 power-off (live and rejoin windows, `acked_lost` must be 0). | P4 Yasmina (P1 client deadline) |

## The other feedback points: what Phase 2 changed

| Feedback point | What we changed | Where | Evidence | Owner |
|---|---|---|---|---|
| Relying on the storage | Each node keeps **its own copy of the directory in memory** and writes the storage only as a backup; queries are answered from the node's copy. | P4's memory-first directory; PR #54 | P4's storage-stopped test: with SeaweedFS killed on all 3 PCs, Queries and new Registrations still work, and the backup catches up afterwards. **[lab Dec 3]** | P4 Yasmina |
| Relying on the storage | Each node keeps **its own copy of the notes** for offline clients as well as the storage copy. | PR #65 | Test: notes delivered with the storage stopped (PR #65). | P3 Farida |
| Relying on clocks | Each node counts a registration's expiry **from its own receipt time**; no clock is compared across machines. Recovery time is `READY` minus `MUTE_END` **on the same node**. Lease expiry runs on the owner's own clock. | P4's directory; `crates/node/src/rejoin.rs`; P1's `TempOwner` | Only one metric compares clocks across PCs (dissemination convergence); the report says so and gives the lab's clock offsets next to it. | P4, P3, P1, P6 |
| Tests that did not isolate the property | Each test now states the one property it checks, e.g. P4's N1 race test checks "exactly one winner" alone, with and without one PC's storage killed; the storage-stopped test kills only the storage, not the nodes. | `docs/lab-runbook.md`, `scripts/lab/` | Each script writes raw rows plus `summary.md`. | P4 Yasmina |
| Missing guarantees | Retry **at once** when the winning node answers `aborted` (contention), instead of waiting out the 2 s deadline, as the Phase 1 report promised. | `crates/client/src/lib.rs` (quick retries) | Client tests. | P1 Ramy |
| Missing guarantees | The **`message_id` of every peer call and every retry is logged**, so a call cut short by a failure can be shown to finish under the same ID. | P5's peer-call log; PR #66 | `peer-calls-*.csv`: the `repeat` column. | P5 Ziad |
| Measurements | Every measured scenario runs **at least 3 times**; we report **mean ± standard deviation**, with each metric's raw definition in one table. We compare only runs under the same conditions. | `phase1` and `phase2` scripts (P6); `docs/p6-phase2-log-format.md` | Every number in the report. | P6 Habiba |
| Measurements | Every number carries the **loadgen version** that produced it, since Fix 1 changed what counts as met and D-14 changed the retries. | `stats`, `phase1`, `phase2` print it; issue #81 | First line of every summary. | P6 Habiba |
| Phase 1 working with Phase 2 | One run where a **cloud node is stopped** while 300 clients register, query and request. | `docs/p6-lab-tonight.md`, block 3 | **[lab Dec 3]** | P6 Habiba |

## Phase 1 numbers: before and after

Same experiment (the ramp: 1, 2, 4, 8, 16 clients, 30 s each), same seed. The two versions **count differently**:
the Phase 1 numbers counted an answer with an empty plan as ok; the new ones count a request as met only when it gets a resource.
So the two columns are not the same measurement, and the "what changed" column says why each moved.

| Metric | Phase 1 report (loadgen before `5da0e0e`, Phase 1 counting) | Now (loadgen `[commit]`, met counting), mean ± sd over 3 runs | What changed it |
|---|---|---|---|
| Requests answered / met % | [from the Phase 1 report] | **[lab Dec 3]** | Fix 1 (met counting, queue) |
| Latency mean / p50 / p95 / p99 | [from the Phase 1 report] | **[lab Dec 3]** | Fix 4 (more resources, more storage calls), D-14 |
| Throughput | [from the Phase 1 report] | **[lab Dec 3]** | Fix 1 (met only), Fix 4 |
| Queue wait (mean, p95) | did not exist | **[lab Dec 3]** | Fix 1 |
| Elections per s, duration p50 / p95 | [from the Phase 1 report] | **[lab Dec 3]** | Fix 3 (fault rounds left out) |
| Reliability: no failure / one node down | [from the Phase 1 report] | **[lab Dec 3]** | D-14 retries |
| Detection / failover / recovery time | [from the Phase 1 report] | **[lab Dec 3]** | Rejoin rule (READY) |

How to fill it: `phase1` over the 3 standard runs and the 3 reliability runs (`docs/p6-lab-tonight.md`, blocks 1 and 4).

## Still open (say it honestly)

- **Fix 2 / Fix 5 in the lab**: the evidence above is from a Docker copy of the lab layout; tonight's N1 and N3 runs are the real-PC check.
- **Short plans**: when fewer resources are free than the severity asks for, a plan commits with fewer (`docs/p4-f4-check.md`, "Short plans"). This matches Fix 4 as decided, but it means "met" can be a partial match.
