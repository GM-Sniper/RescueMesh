# Phase 2: open points for the team meeting (Mon Nov 30)

Phase 2 is due **Sat Dec 5, 8 PM**. This list is every place where our plan (Build Plan + Contract) doesn't yet meet the spec, plus decisions still open from the design freeze. The rule: we follow the spec everywhere, except the professor's scope note (between the cloud nodes, only the election and fault injection).

Each point has a proposed answer and a suggested owner. All of them are for the meeting to confirm or change.

## 1. Schedule

| # | Point | Proposal |
|---|---|---|
| 1.1 | "Components done" was Thu Nov 26, and "End to end" is today. Neither is met. Merged so far: proto v4 (#47), Phase 1 Fixes 1, 3, 4 (#46, #44, #43). Open: Ziad's peer foundation (#49, approved), Ramy's middleware (#48, identity only). Nothing pushed yet for owner leases, notes, the directory storage or dissemination | Each person states today what is done and what is left. New dates: **end to end Wed Dec 2**, lab run Thu Dec 3 (unchanged), freeze Fri Dec 4 (unchanged) |
| 1.2 | The directory is on the critical path and has no code yet | Ramy builds the in-memory directory now. If Yasmina's SeaweedFS version isn't ready by Wed Dec 2, the in-memory one is the demo's directory, and the report says so |

## 2. Questions for the professor (send today)

| # | Question |
|---|---|
| 2.1 | His notes say "registered means online, no client heartbeats", but the spec asks for a "lease/heartbeat" and for handling delayed heartbeats. Is a long registration expiry with a slow refresh enough, or may clients refresh every 15-30 s? |
| 2.2 | Are the Phase 1 scenarios shown again in the Phase 2 demo, with the planner and the election? |
| 2.3 | If a more urgent request arrives after the owner granted a lease, may the owner refuse the renewal? |
| 2.4 | Is one final report enough for both phases? |
| 2.5 | **Important.** Should directory reads (Query) also go through the cloud election, so the least-loaded node answers, like Submit in Phase 1? A read changes nothing, so we don't need agreement on who answers. An election would add the bid wait (up to 0.3 s) and load all 3 nodes on every query. **For now** the client sends each Query to all 3 nodes and uses the first answer: fastest and always delivered if any node is up, at 3× cloud load per query. Is that acceptable, or do you expect the election (or another load-aware choice) for reads? |

## 3. Decisions raised before (still open)

| # | Point | Spec | Proposal | Owner |
|---|---|---|---|---|
| 3.1 | **Integration with Phase 1.** The Build Plan removes the planner and the election from the Phase 2 path | "Integrate Phase 2 with the Phase 1 cloud so that the final system operates end to end"; clients still submit incidents to the cloud | Submit stays: the elected node plans and returns a **ranked list of candidate owners** (from the directory's offers); the client then claims P2P from the first one. This also removes the clash of two authorities over one resource (S3 `resources/` and the client owners) | Laila (planner), Ramy (Submit) |
| 3.2 | **Zone subscriptions.** The Contract only subscribes to one resource | "A peer should be able to subscribe to incident updates for one or more logical campus zones" | Add `subscribed_zones` to the registration; the directory can list a zone's subscribers | Ramy (proto, directory), Habiba (dissemination) |
| 3.3 | **Registration refresh** (depends on 2.1) | "Refresh their presence through a lease/heartbeat"; "delayed heartbeats, expired registrations" | If allowed: refresh every 15-30 s. Otherwise keep 30 min / 10 min and explain in the report why expiry is rare | Ramy, Yasmina |
| 3.4 | **A directory node that was muted or restarted is stale** (in-memory version: it missed registrations; queries still answer, with old data) | "State reconstruction", "directory consistent on all cloud peers" | With a short refresh (3.3) it heals within one refresh. Otherwise document it as a limit of the in-memory version; the SeaweedFS version doesn't have it | Ramy, Yasmina |
| 3.5 | **A disconnected client must also stop reaching the cloud** (from the review of #49) | Offline peer scenario | The middleware checks Ziad's `FaultSwitch` before cloud calls, and re-registers and handles its notes on reconnect | Ramy, Ziad |
| 3.6 | **Contract updates** | "Define message formats … explicitly" | Add: client IDs from 10000; Directory is a second gRPC service on the node port; `Subscribe.from`; Register reply `expires_in_ms`; Query "missing = any"; Ziad's fault commands and peer-log columns; a `[peer]` config table | Ramy |

## 4. New gaps against the spec

### Data model

| # | Gap | Spec | Proposal | Owner |
|---|---|---|---|---|
| 4.1 | Assignment `created_at_ms` / `expires_at_ms` exist in the proto but are always 0 | An assignment says "when it was created and when it expires" | Fill them in the planner or commit | Laila |
| 4.2 | Only resources can be claimed | "Resources **and response tasks** should be claimable through a time-limited lease" | A task (e.g. a volunteer responding to an incident) is claimed with the same lease mechanism; the incident's reporter is its owner | Laila |
| 4.3 | Resource offers are not exchanged P2P (only through the directory) | Peers exchange "incident summaries, acknowledgments, **resource offers**, and assignment updates" | Add `RESOURCE_OFFER` to the Forward kinds | Habiba, Ramy (proto) |

### Directory

| # | Gap | Spec | Proposal | Owner |
|---|---|---|---|---|
| 4.4 | No way to compare the three nodes' tables | "Verify directory consistency on all cloud peers" (demo); presence-table convergence (metric) | A small tool that queries each node and compares the answers; it also times convergence | Ramy, Habiba |
| 4.5 | For calls sent to all three nodes (Register, LeaveNote, AckNotes, ReportSuspect), no rule says when the call counts as done or how it is retried | "Define … timeout behavior, retry policy" | Done when at least one node answered; retry the silent ones in the background with the same request_id | Ramy |
| 4.6 | Directory calls are not logged | Discovery query latency (metric) | One CSV row per directory call with its latency, same style as the peer log | Ramy, Habiba (columns) |
| 4.16 | **Busy offers in a Query.** An offer's `available` flag is a snapshot from the owner's last registration, so it can be out of date both ways. No rule says whether a capability query hides offers that were busy | "Peers can discover nearby clients … resource offers"; the owner decides on its own resource (Contract) | Show them, ranked last: the directory is a hint, and the owner's answer is the truth. Hiding them risks "no ambulance found" when one has just freed up (a false negative); showing them costs at most one quick refused request. The client's candidate ranking puts available owners first (ties in with 3.1) | Ramy (Query, candidate order), Laila (3.1) |
| 4.17 | **A note can be delivered twice.** An acked note leaves a marker (tombstone) until it expires, so a late retry of the same note is ignored. But each node keeps its own markers: a node that was muted when the ack arrived can still hand that note out once more | "Duplicate suppression"; best-effort delivery to offline peers | The receiving handler treats notes as safe to repeat: same `note_id`, or a lease that is already returned or granted, means do nothing. The SeaweedFS directory (one shared table) removes the case | Farida (note handler), Yasmina (S3 store) |

### P2P and dissemination

| # | Gap | Spec | Proposal | Owner |
|---|---|---|---|---|
| 4.7 | Fan-out 3 is set, but not **which** peers a message is forwarded to | Dissemination of "relevant" summaries, bounded forwarding | Pick from the zone's subscribers (3.2), seeded random, skipping the sender | Habiba |
| 4.8 | Pending updates for an offline peer are held by the cloud (notes), not by a peer | "**Another peer** may retain a best-effort pending update for later delivery. You must define retention limits and what happens when it becomes obsolete" | Either justify the cloud mailbox in the report, or let the sender keep a small pending queue and retry when the peer reappears in the directory (same 120 s / 20-entry limits) | Farida, Habiba |
| 4.9 | Incident summaries a client misses while offline are never delivered (notes only carry NEED_RESOURCE and RETURN_RESOURCE) | Offline peer demo: "create updates elsewhere, reconnect it, and show your best-effort synchronization" | Covered by 4.8, or a third note kind `INCIDENT_SUMMARY` | Farida |

### Offline rules, conflicts and metrics

| # | Gap | Spec | Proposal | Owner |
|---|---|---|---|---|
| 4.10 | No list of what a client may still do while an owner is offline | "Other clients may continue only those operations permitted by your consistency model" | A short table, e.g.: keep using a lease until its local timer ends (yes); take a new lease from that owner (no); disseminate (yes); mark an incident resolved (speculative, labelled) | Farida, Laila |
| 4.11 | Conflict types are not listed | "Number/type of conflicts observed" (metric) | Fix the list: stale renewal, stale release, double claim after reconnect, speculative action rejected, expired note | Laila, Farida, Habiba |
| 4.12 | "Offline reconciliation delay" has no definition | Required metric | From reconnect (first Register after offline) to the last logged action settled (kept, dropped or IN_RECONCILIATION) | Farida, Habiba |
| 4.13 | No single consistency model for Phase 2 | Report: "Consistency model for incidents, discovery/presence, resources, leases, and offline changes" | One report section tying each piece's rules together | Laila (lead), everyone gives their part |

### Engineering and report

| # | Gap | Spec | Proposal | Owner |
|---|---|---|---|---|
| 4.14 | No Phase 2 state-ownership table | "Define … state ownership explicitly" | In the Contract: registration and notes = cloud; lease = owner client; local log = the client itself; subscriptions = owner client | Ramy |
| 4.15 | Library vs our own work, for Phase 2 | "Make clear which functions are provided by libraries" | tonic serves the Peer calls; we built dedup, leases, dissemination, reconciliation, the directory rules | Habiba (report) |

## 5. Still owed from Phase 1

| # | Point | Owner |
|---|---|---|
| 5.1 | Fix 5: an overall time limit per Submit, retry check, timing with one SeaweedFS down | Ramy |
| 5.2 | Fix 2 and Fix 5 storage problems (30% unreadable with one PC down; slow when a PC is unplugged) | Yasmina |
| 5.3 | Re-measure after Fix 4 (several resources per plan) | Habiba |
