# Phase 2 log format (P6, draft for agreement)

**Status: draft, Nov 30.** Every owner, please check your file's columns and reply with "OK" or a change. P6 computes every Phase 2 metric from these files, so a metric can only be produced if the columns it needs are logged.

## Rules for every file

- **One CSV per component per PC**, written to `results/<run_id>/logs/`. A process hosting many logical clients writes **one** file; the `client_id` column tells clients apart.
- **First row is the header.** Columns are read **by name**, so a column added at the end never breaks the scripts.
- **First column `run_id`, last column `wall_ts_us`** (wall clock, µs since 1970), like the Phase 1 logs. `wall_ts_us` is only for joining files by time. Durations are measured with a monotonic clock (`Instant`) on one machine and logged in their own column (`latency_us`, `duration_ms`).
- **No field contains a comma.** IDs are numbers or UUIDs; free text uses `;` or `_`.
- **Clocks:** a metric that compares times from two PCs (for example dissemination convergence) is only as good as the PCs' clock sync (see `docs/lab-setup.md`). Metrics measured on one machine (peer latency, discovery latency) are not affected.

## The files

### 1. `peer-calls-<pc>.csv` (P5, already on `P5/Peer-Foundation`)

`run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us`

Kept exactly as Ziad wrote it. Used for **peer latency** (`direction = out`, by `call`) and as evidence that the cloud is off the data path (`peer_addr` is always a client).

### 2. `cloud-calls-<pc>.csv` (P1, client middleware)

`run_id,client_id,call,request_id,node_id,result,count,latency_us,wall_ts_us`

| Column | Meaning |
|---|---|
| `call` | `Register`, `Query`, `ReportSuspect`, `LeaveNote`, `AckNotes` |
| `node_id` | the node whose reply was used (empty if none answered) |
| `result` | `OK`, or the error code, or `NO_ANSWER` |
| `count` | `Query`: registrations returned. `Register`: notes delivered in the reply. Otherwise 0 |
| `latency_us` | send to the reply that was used, all attempts included |

Used for **discovery latency**: `Query` latency (and `Register` latency at start-up).

### 3. `directory-node<N>.csv` (P4, on each cloud node)

`run_id,node_id,call,request_id,client_id,epoch,result,wall_ts_us`

| Column | Meaning |
|---|---|
| `call` | `Register`, `Query`, `ReportSuspect`, `LeaveNote`, `AckNotes` |
| `result` | `Register`: `created`, `replaced` or `ignored_older`. `ReportSuspect`: `flagged` or `ignored`. Others: `OK` or the error code |

Used for the directory's six problems (duplicate and late registrations: `ignored_older`), and to line up convergence probes with what each node did.

### 4. `convergence-<pc>.csv` (P6, simulator probe)

`run_id,client_id,epoch,change,registered_us,seen_node1_us,seen_node2_us,seen_node3_us,wall_ts_us`

After a client registers or changes (zone move, offer change), the simulator asks each of the three nodes until each returns the new `epoch`. All times are taken on the probing PC, so there is no clock offset. `change` is `start`, `zone_move` or `offer_change`. An empty `seen_nodeN_us` means that node never showed it before the probe gave up.

Used for **convergence time** of the directory: `max(seen_nodeN_us) - registered_us`.

### 5. `dissemination-<pc>.csv` (P6, `crates/client/src/dissemination.rs`)

`run_id,client_id,event,message_id,origin,kind,hops_left,from_client,result,forwarded_to,wall_ts_us`

| Column | Meaning |
|---|---|
| `event` | `originate` (this client started it) or `receive` |
| `kind` | `incident_summary` or `acknowledgement` |
| `hops_left` | as received (or as sent, for `originate`) |
| `result` | `new`, `duplicate` or `invalid` |
| `forwarded_to` | peers this client passed it on to |

Used for:
- **duplicate rate** = `duplicate` rows / `receive` rows;
- **forwarding overhead** = copies sent (`forwarded_to` summed) per message, and per client reached;
- **dissemination convergence** = last `new` receive minus `originate`, per message (two PCs: see "Clocks").

### 6. `leases-<pc>.csv` (P2, owner side)

`run_id,owner,resource_id,lease_id,holder,version,event,urgency,message_id,wall_ts_us`

| Column | Meaning |
|---|---|
| `event` | `GRANTED`, `REFUSED_BUSY`, `RENEWED`, `RENEW_REFUSED`, `RELEASED`, `EXPIRED`, `REVOKED`, `STALE`, `IN_RECONCILIATION`, `RECONCILED` |
| `urgency` | the request's urgency, for decisions; empty otherwise |

Used for the **number of conflicts** (distinct `lease_id`s with a `STALE` or `IN_RECONCILIATION` row) and for the owner's decisions in the demo (who won, and why).

### 7. `offline-<pc>.csv` (P3, local log and notes)

`run_id,client_id,event,item_id,peer_client,kind,detail,wall_ts_us`

| Column | Meaning |
|---|---|
| `event` | notes: `note_left`, `note_delivered`, `note_acked`, `note_expired`, `note_overflow`. Local log: `logged_offline`, `reconnected`, `kept`, `dropped`, `in_reconciliation` |
| `item_id` | the `note_id`, or the logged action's ID |
| `kind` | `NEED_RESOURCE` / `RETURN_RESOURCE` for notes; the action type for the local log |
| `detail` | short reason, e.g. `obsolete` or `replaced` |

Used for **reconciliation delay**: from `reconnected` to the client's last `kept` / `dropped` / `in_reconciliation` decision for that reconnect (one PC, so no clock offset), and for the offline-peer scenario.

### 8. `client-faults-<pc>.csv` (P5, client fault injection)

`run_id,client_id,event,duration_ms,wall_ts_us`

`event`: `DISCONNECT`, `RECONNECT`, `KILL`, `REJOIN`, `DELAY_START`, `DELAY_END`. Used to mark the scenarios on the timeline and to split the metrics into "no fault" and "during a fault".

## Metric to file

| Metric (spec) | Computed from | Owner of the columns |
|---|---|---|
| Discovery latency | `cloud-calls` (`Query`, `Register`) | P1 |
| Convergence time | `convergence` (directory); `dissemination` (messages) | P6 |
| Peer latency | `peer-calls` (`out` rows) | P5 |
| Duplicate rate | `peer-calls` (`Forward` rows, `repeat`), plus `dissemination` `duplicate` rows | P5, P6 |
| Forwarding overhead | `dissemination` | P6 |
| Reconciliation delay | `offline` (`reconnected` to the decisions) | P3 |
| Number of conflicts | `leases` (`STALE`, `IN_RECONCILIATION`) | P2 |

## To agree

1. **Payload of a `Forward` message** (proto: "format agreed with P6"). Proposal: UTF-8 JSON.
   - `INCIDENT_SUMMARY`: `{"incident_id":7,"category":"FIRE","severity":8,"zone":{"x":2,"y":3}}`
   - `ACKNOWLEDGEMENT`: `{"ack_of":"<message_id>"}`
2. **Reconciliation delay**: P3 and P2, is "from `reconnected` to the decision" the right start and end?
3. ~~Duplicates of `Forward`~~ **Settled (Dec 2):** P5's transport answers a repeated `message_id` from its reply cache before the handler runs, so the **duplicate rate is read from `peer-calls`** (`call = Forward`, `repeat = 1`). `dissemination` rows marked `duplicate` only appear when a copy arrives after the transport's reply memory has expired.
