# Phase 2 report plan (P6, report coordination)

**Status: draft, Nov 30.** Report due with the code, **Sat Dec 5, 8 PM**; complete by the freeze, **Fri Dec 4, 8 PM**.

This file has three parts: the outline, who writes what, and every requirement mapped to its owner and its report section. Rule zero applies to the report too: describe what we built and measured, no extra requirements.

## 1. Outline

**To finish:** replace this with the outline the spec gives, heading for heading, once someone pastes it here. Until then, the sections follow the build plan.

| # | Section | Writer(s) |
|---|---|---|
| 1 | Introduction: what Phase 2 adds, and what changed from Phase 1 (decisions move from the cloud to the owners) | P6 |
| 2 | Architecture: the cloud as directory, mailbox and storage; client middleware; direct peer calls (one diagram) | P1 |
| 3.1 | Cloud directory and storage layout, and the spec's six directory problems | P4 |
| 3.2 | Client middleware: registration, discovery, fallback, never blocking | P1 |
| 3.3 | Direct peer messaging, subscriptions, client fault injection | P5 |
| 3.4 | Owner decisions and leases, conflict detection and reconciliation | P2 |
| 3.5 | Notes mailbox, offline behaviour, and the documented best-effort offline policy (one page) | P3 |
| 3.6 | Dissemination: message IDs, hop limit, fan-out, duplicate suppression | P6 |
| 4 | Evaluation: simulator setup (300 clients), the seven metrics, the five scenarios, results and graphs | P6, with each owner for their metric |
| 5 | Limitations and what is best effort | Everyone (one paragraph each, collected by P6) |
| 6 | Contributions (one section per member) | Everyone |

Each person writes their own design section **with its justification and its limitations**, since the spec asks us to justify every choice (build plan, "How we work").

## Rule for every number in the report (issue #81)

Next to every measured number, give the **loadgen commit** that produced it. #57 changed what counts as a met request (`final` column, main from `5da0e0e`) and #62 changes the retries, so the same run gives different numbers on different loadgen versions.

- **Phase 1 numbers** (the Phase 1 report) were produced **before `5da0e0e`**: an answer with an empty plan counted as ok. Label them "Phase 1 counting, loadgen before 5da0e0e".
- **New runs** carry their commit in the run folder: `<run>.meta.txt` (loadgen) and `sim-meta-<pc>.txt` (simulator), field `git_commit`. `stats`, `phase1` and `phase2` print it on the first line of every summary ("loadgen version: …; counting: …; retries: …", with the #62 deadline from the meta's `deadline_ms`), and `phase1` / `phase2` warn when runs from different versions are averaged together.
- **Every measured number is a mean ± standard deviation over at least 3 runs** (grading): `phase1` for the Phase 1 metrics, `phase2` for the Phase 2 ones.
- **Never compare** an old number with a new one as if they measured the same thing. In "Changes after Phase 1 feedback", give both with their versions and say what the counting difference is.

## 2. Contribution sections

Each member fills in their own, in this shape: **what I built** (files), **the main decisions and why**, **how I tested it**, **its limitations**.

| Member | Builds (from the build plan) |
|---|---|
| P1 Ramy | Client middleware, the Contract and proto, end-to-end lead |
| P2 Laila | Owner-side decisions and leases |
| P3 Farida | Notes mailbox and offline behaviour |
| P4 Yasmina | Cloud directory and its storage layout |
| P5 Ziad | Direct peer messaging, subscriptions, client fault injection |
| P6 Habiba | Dissemination, client simulator, measurements, demo scenarios, report coordination |

## 3. Every requirement, its owner and its report section

Status values: not started, in progress, done (merged), shown in the lab.

### The spec's Phase 2 requirements

| Requirement | Owner(s) | Report section | Status |
|---|---|---|---|
| Replicated discovery / presence service | P4 (directory), P1 (registration from the middleware) | 3.1, 3.2 | in progress |
| Direct P2P communication after discovery | P5 (transport), P1 (contacting owners) | 3.3, 3.2 | in progress |
| Incident / resource dissemination with duplicate suppression and bounded forwarding | P6 | 3.6 | in progress (rules and P5-transport wiring done, tested over real listeners; zone subscriptions wait for P5's SubscribeZones) |
| Client disconnection / reconnection, and a documented best-effort offline policy | P3 (notes, local log, policy page), P1 (auto-register), P5 (disconnect and rejoin) | 3.5 | not started |
| Lease / reservation handling, conflict detection and reconciliation | P2 (leases, STALE), P3 (reconnect check) | 3.4, 3.5 | not started |
| Integration with the Phase 1 cloud, end to end | P1 (lead), P4 (storage), everyone | 2, 4 | not started |

### Other items the build plan and Contract commit us to

| Item | Owner(s) | Report section | Status |
|---|---|---|---|
| Client identity in config (ID, role, zone, listener) | P1 | 3.2 | in progress (branch `Phase2/P1-Tasks`) |
| Proto v4 (Directory and Peer services) | P1 | 2 | done (merged) |
| The spec's six directory problems, each with a written answer and a test | P4 | 3.1 | not started |
| Scan vs per-zone index at 300 clients (Contract decision 4) | P4 | 3.1 | not started |
| Owner decision window, urgency order, ties | P2 | 3.4 | not started |
| Note rules (kinds, 120 s, 20 per client) | P3 | 3.5 | not started |
| How 300 clients run on 3 PCs (Contract decision 5) | P5, P6 | 4 | asked (Nov 30) |
| Simulator: 300 clients, offers, random urgency, offline and online | P6 | 4 | not started |
| Log format, one CSV per component (`docs/p6-phase2-log-format.md`) | P6, agreed with every owner | 4 | draft sent |
| The seven metrics: discovery latency, convergence time, peer latency, duplicate rate, forwarding overhead, reconciliation delay, number of conflicts | P6 (scripts), each owner (their log) | 4 | not started |

### The five demo scenarios

| Scenario | Shows | Owner(s) | Report section | Status |
|---|---|---|---|---|
| Peer discovery | register, query, any node answers | P4, P1 | 4 | not started |
| Direct P2P | two clients talk; the cloud is off the data path (peer-call log) | P5 | 4 | not started |
| Offline peer | notes left, delivered on return; local log checked | P3 | 4 | not started |
| Conflicting claim | two clients, same resource; STALE, then IN_RECONCILIATION | P2 | 4 | not started |
| Scale and stress | 300 clients, the metrics under load | P6, P5 | 4 | not started |

All five are added to the demo panel by P6.

## Open questions for the professor (from the build plan)

1. Are the Phase 1 scenarios shown again, with the planner and election, or only the Phase 2 ones?
2. Is a long registration expiry with a slow refresh enough for the spec's "lease or heartbeat"?
3. May an owner refuse a renewal when a more urgent request arrives?
4. Is one final report enough for both phases? (This decides whether section 1 also covers Phase 1.)
