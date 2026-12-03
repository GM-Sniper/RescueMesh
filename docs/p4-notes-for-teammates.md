# P4 notes for teammates (action needed)

From P4 (Yasmina). These are the notes that are **not tied to one of P4's PRs**. Notes about a P4
PR are at the top of that PR's description, under "For teammates (action needed)":
#55 (SeaweedFS 4.56), #53 (D-13), #56 (peer sync), #54 (directory).

Each note: the first line says what changed or what is needed, the second says why. A note for
several people is repeated under each of them.

## P1 (Ramy)

- **The S3 backend never sees resources that clients offer in Phase 2.** It loads resource
  definitions only at start-up, and `reload()` re-reads only the ids it already knows.
  - Why: new resources would be missing from every snapshot, so the planner can never assign them. (Also P2.)
- **ReportSuspect, LeaveNote and AckNotes return empty replies.** Please add a field that says
  whether the call wrote something or was a duplicate.
  - Why: without it a client can't tell a fresh write from a duplicate, and we can't show idempotency in the report. (Also P3.)
- **`Phase2/P1-Tasks` and `P5/Peer-Transport` both edit `crates/common/src/config.rs`.** Agree with P5 who merges first.
  - Why: a likely merge conflict at the code freeze. (Also P5.)
- **Fix 1 review (PR #46): head-of-line blocking.** The dispatcher stops at the first queued entry
  it can't assign; try the rest, still oldest first.
  - Why: one entry waiting for a busy resource type holds back every later entry that could be served now.
- **Fix 1 review (PR #46): a retry jumps the queue.** A retry that finds resources free commits at
  once, ahead of older queued entries.
  - Why: it breaks the oldest-first order the queue promises.
- **Fix 1 review (PR #46): possible bug in the s3 queue.** Expiry deletes the pending entry before
  the `queued/` marker, so a failed second delete leaves the request "queued" forever. Delete the marker first.
  - Why: in the current order a failed second delete leaves a marker that nothing ever removes; marker first, the worst case is a stray pending entry with no marker.
- **Fix 1 review (PR #46): DESIGN_LOG still describes the old behaviour** (a stored empty plan).
  - Why: the design log is cited in the report; it must match the code.

## P2 (Laila)

- **Wire AssignmentUpdates in the lease manager (#58); the cloud side is done (#54).** On every
  lease change (grant, renew, release, expire), send `Directory.UpdateAssignment` to all 3 nodes
  with `owner` = the owner's own client_id and a `version` that rises per lease_id (from 1); an
  update without `owner` is refused (`InvalidArgument`). After the owner restarts, call
  `Assignments.AuditAssignments(owner)` on all 3 nodes, use the OK replies only (at least 2),
  merge by lease_id (highest version) and keep the ACTIVE ones; nothing calls it yet.
  - Why: each node keeps the highest version per lease_id and finds an owner's records by
    `owner`, so without it the owner cannot get its leases back after a restart. Details:
    `docs/p4-directory.md`, "Assignment records", "Contract for owners".

- **The S3 backend never sees resources that clients offer in Phase 2.** It loads resource
  definitions only at start-up, and `reload()` re-reads only the ids it already knows.
  - Why: new resources would be missing from every snapshot, so the planner can never assign them. (Also P1.)

## P3 (Farida)

- **ReportSuspect, LeaveNote and AckNotes return empty replies.**
  - Why: a client can't tell a fresh write from a duplicate, so we can't show idempotency. (P1 owns the fix.)
- **The bid timeout is hard-coded to 300 ms. Please make it a config value.**
  - Why: the prof's election p99 was 300.74 ms, so at least 1% of elections waited out the full timeout.
- **The election's step-aside flag is never read, so in a split both nodes commit.**
  - Why: only create-if-absent stops two plans for one request. With SeaweedFS 4.56 that is now tested (0 double winners), but the election itself does not prevent it.

## P5 (Ziad)

- **`Phase2/P1-Tasks` and `P5/Peer-Transport` both edit `crates/common/src/config.rs`.** Agree with P1 who merges first.
  - Why: a likely merge conflict at the code freeze.

## P6 (Habiba), and all

- **`Phase1Fixes/P6` changes the loadgen CSV and how requests are counted.**
  - Why: Phase 1 numbers will change after it merges, so the report must say which version produced each number.
