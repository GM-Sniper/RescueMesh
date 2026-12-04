# Ramy (P1): everything to do for Phase 2

Phase 2 is due **Sat Dec 5, 8:00 PM**. Sources: Phase 2 Build Plan, Phase 2 Contract, Phase 1 Fixes. Status as of Sat Nov 21.

My role: client middleware, the Contract and the proto, and leading the end-to-end testing (everyone takes part).

## Dates

| Milestone | Due | What must be true for me |
|---|---|---|
| Design freeze | **Sun Nov 22, 8 PM** | Proto merged, Contract reviewed by all six, defaults confirmed, Phase 1 fixes done |
| Components done | **Thu Nov 26, 8 PM** | My whole middleware checklist (section 3) finished and tested against stand-ins |
| End to end | **Mon Nov 30, 8 PM** | The master scenario runs on one machine. My E2E items done |
| Lab run | Thu Dec 3, 8 PM | All five scenarios and the measurements on the six PCs, rehearsal done |
| Freeze | Fri Dec 4, 8 PM | Code frozen, report complete, demo rehearsed |
| Submit | Sat Dec 5, 8 PM | Deadline |

---

## 1. Late: Phase 1 fixes (were due Fri Nov 20)

- [ ] **Fix 1, pending queue: get PR #46 reviewed and merged.** All five teammates were requested as reviewers on Nov 21. No approval yet.
- [ ] **Fix 5, node-side timeouts (my part).** Nothing about it is in `docs/p1-design-log.md` yet.
  - [ ] Decide an overall time limit for one Submit and how it fits the client's 2 s x 3 attempts. Write the numbers in the design log.
  - [ ] Check that a retry with the same request_id still returns the stored plan.
  - [ ] With one SeaweedFS stopped, record how long requests take to fail or succeed on another node.
- [ ] Help Yasmina with Fix 5's power-off test if she asks (the Fixes plan lists me as a helper).
- [ ] Be ready to re-check #43 (Laila, several resources per plan) if it touches `service.rs`.

## 2. Due Sun Nov 22, 8 PM: design freeze

- [x] Proto v4 written as in the Contract: branch `Phase2/P1-proto`, commit `38712ad`, pushed. Builds, and all tests pass.
- [x] Client IDs start at 10000 (proto comment fixed, commit `1488d9f`).
- [ ] **Get PR #47 (`Phase2/P1-proto`) reviewed and merged.** Everyone codes against it.
- [ ] **Update the Contract** (I own it). Add three things:
  - [ ] The cloud calls are a separate gRPC service, `Directory`, on the same port as `Node`. Client calls use the `Peer` service.
  - [ ] `SubscribeRequest` has `from`, the subscriber's ID, so the owner knows whom to push to.
  - [ ] The Register reply returns `expires_in_ms`, a duration, not a clock time.
  - Also note: in Query, a missing zone or an `UNSPECIFIED` capability means "any", and `limit = 0` means no limit.
- [ ] Get all six to review the Build Plan and Contract and confirm the default values.
- [ ] Raise my suggestions at the freeze. **These are not decided**, they are mine to propose:
  - [ ] **Heartbeats.** The spec asks for a lease or heartbeat and for handling delayed heartbeats. The 30 min expiry with a 10 min refresh makes "expired registrations" and "presence convergence" hard to show or measure. The alternative is a short lease (e.g. 15 s, heartbeat every 5 s) held in node memory, with registrations backed up in the DFS.
  - [ ] **Integration with Phase 1.** The draft takes the planner and election out of the Phase 2 path, and the spec wants one integrated system. Proposal: the cloud plan returns a ranked list of candidate owners from the directory's offers, and the client then claims P2P.
  - [ ] **Zone subscriptions.** The spec asks to subscribe to a *zone*. The Contract only subscribes to a *resource*. Proposal: add `subscribed_zones` to the registration.
- [ ] Make sure someone sends the Build Plan's four questions to the professor: are the Phase 1 scenarios shown again; is a long expiry enough; may an owner refuse a renewal; is one final report enough. They have no owner yet.

## 3. Due Thu Nov 26, 8 PM: my middleware checklist

Code lives mostly in `crates/client/src/lib.rs`. One PR per item, reviewed by the person it plugs into.

All of these go on branch `Phase2/P1-Tasks`, draft PR #48 (based on the proto branch).

- [x] **Client identity in the client config:** client ID (from 10000 up), role, zone, listener address. Commit `aaf979f`: `ClientIdentity` in `common::config`, `config/client.example.toml`.
- [ ] **In-memory stand-in for the directory**, so nobody waits for Yasmina's storage. It's an in-memory `Directory` service the node can serve. Her S3 version replaces it later behind the same calls.
- [ ] **Auto-register** on every start and reconnect, to all three nodes, with a request_id and an epoch (the client's unix ms). The user does nothing.
- [ ] **Notes first:** pass the notes from the Register reply to Farida's handler before anything else runs.
- [ ] **Query** calls go to one node and fall back to another if it doesn't answer.
- [ ] **Candidate order:** peers not reported silent come first. Contact the owner with the contact timeout (default 1 s). On silence: `ReportSuspect`, then `LeaveNote`, then the next candidate. Never block.
- [ ] **Slow refresh:** re-register after 10 min without cloud contact (or whatever the freeze decides).
- [ ] A test for each item, against the stand-ins.

**Plugs into:**
- Yasmina's directory
- Ziad's transport (the peer listener and the contact timeout, which tells silence apart from a refusal)
- Laila's owner logic (leases)
- Farida's mailbox (notes)

**Done when:** on one machine a client starts, registers, finds an owner, gets a lease, and keeps working when the owner is down.

## 4. Due Mon Nov 30, 8 PM: end to end (I lead)

- [ ] **Master scenario script and checklist:** register, discover, request, lease, direct talk, offline note, conflict, all on one machine.
- [ ] Collect each owner's test for their piece into the end-to-end run.
- [ ] Lead each all-hands run. Record what passed and what broke, and who fixes it.

## 5. Reviews I owe

The Build Plan rule: a PR is reviewed by the person it plugs into. Expect these on my desk:

- [ ] Yasmina: the directory and storage layout (replaces my stand-in)
- [ ] Ziad: the peer listener and transport
- [ ] Farida: the notes handler (runs inside my register flow)
- [ ] Laila: anything that changes the lease messages

## 6. Dec 1 to Dec 5: lab, report, demo

- [ ] Lab run on the six PCs: all five scenarios and the measurement runs (Habiba leads measurements, I lead the end-to-end runs).
- [ ] **My report sections** (proposed, to confirm with Habiba, who coordinates the report):
  - [ ] Architecture update: the Directory and Peer services, how a client joins
  - [ ] Protocols and message formats (proto v4): timeouts, retries, duplicate handling (request_id and message_id)
  - [ ] Peer discovery flow and the client middleware: register, query, candidate order, fallback
  - [ ] Design decisions changed during Phase 2, for my parts
  - [ ] My contribution section
- [ ] Design log entries for every decision above, in `docs/p1-design-log.md`.
- [ ] Demo rehearsal: each scenario must pass twice in a row.
- [ ] Code freeze Fri Dec 4, 8 PM. Submit by Sat Dec 5 (aim for 6 PM, 2 hours early).

---

## Suggested order

| Day | Work |
|---|---|
| Sat Nov 21 | Open the proto PR. Write the Contract additions. Start Fix 5 |
| Sun Nov 22 | Freeze meeting: decisions, defaults, merge the proto. Push for #46 to be merged. Finish Fix 5 |
| Mon Nov 23 | Client identity config and the in-memory directory stand-in (unblocks everyone) |
| Tue Nov 24 | Auto-register, notes handed to Farida's handler first, Query with fallback |
| Wed Nov 25 | Candidate order, ReportSuspect / LeaveNote, slow refresh |
| Thu Nov 26 | Tests, PRs, reviews. Components done at 8 PM |
| Fri Nov 27 to Mon Nov 30 | Master scenario script, all-hands end-to-end runs, fixing integration bugs |
| Tue Dec 1 to Thu Dec 3 | Lab runs, report sections |
| Fri Dec 4 to Sat Dec 5 | Freeze, rehearsal, submit |
