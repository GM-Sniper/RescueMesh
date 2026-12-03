# Phase 2 log format and metric definitions (P6)

**Status: for agreement, Dec 2.** Owners of a file marked **to add**: please reply "OK" or a change today. Everything is due at the Lab run, **Thu Dec 3, 8 PM**.

This doc does two things the build plan asks for:
1. names the file and columns each metric in the spec list is computed from (one CSV per component, agreed with every owner);
2. gives each metric's **raw definition** in one table, which the report needs (grading).

Most logs already exist in `main`. Only four things are missing, listed under "To add". Everything else is unchanged; it is listed so the metrics have one reference.

## Rules for every file

- **One CSV per component per machine**, under `logs/` (nodes) or the run's `logs/` folder (clients). A process hosting many logical clients writes one file; `client_id` tells them apart.
- **The header is written once; columns are read by name.** A column added at the end never breaks a script.
- **`run_id` is the first column and `wall_ts_us` the last** (wall clock, µs since 1970). `wall_ts_us` is only for joining files by time. Durations are measured with a monotonic clock on one machine, in their own column (`latency_us`, `duration_us`).
- **No field contains a comma.** IDs are numbers or UUIDs; free text uses `;` or `_`.
- **Clocks.** A metric that compares `wall_ts_us` from two machines (Register propagation, dissemination convergence) is only as good as the lab's clock sync (`docs/lab-setup.md`); the report says so. Metrics measured on one machine (all latencies) are not affected.
- **Run names for repeats (grading).** Every measured scenario runs at least 3 times, as `<scenario>-r1`, `-r2`, `-r3`, under the same conditions. The `run_id` is the same in every log of that run.

## The files

### Already in `main` (unchanged; listed for reference)

| File | Owner | Columns |
|---|---|---|
| `<run>.csv` (loadgen) | P6 | `run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,stage,attempts,no_plan_replies,outcome,final,queue_wait_ms` |
| `<run>.meta.txt` (loadgen) | P6 | the run's flags, seed, git commit and totals: used to check two runs had the same conditions |
| `elections-node<N>.csv` | P3 | `run_id,node_id,request_id,round,bids,winner,duration_us,waited_full_t,late_bids,split_decision,bid_calls_sent,wall_ts_us` (fault rounds are `fault-<round>`) |
| `faults-node<N>.csv` | P5 | `run_id,node_id,event,fault_id,peer_id,duration_ms,wall_ts_us` (`MUTE_START`, `MUTE_END`, `peer_down`, `peer_up`, `READY`, ...) |
| `requests-node<N>.csv` | P1 | `run_id,node_id,request_id,event,detail,duration_us,wall_ts_us` (`START`, `SNAPSHOT`, `COMMIT`, `END`) |
| `node_metrics-node<N>.csv` | P6 | `node_id,wall_ts_us,queue_len,cpu_pct,service_ms,load_score,mem_mb,net_rx_kbps,net_tx_kbps`, once per second (memory and network added Dec 2) |
| `peer-calls` (one per client process) | P5 (peer calls), P1 (cloud calls) | `run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us`. `direction`: `out` / `in` for peer calls, **`cloud`** for the middleware's calls to the nodes (`Register`, `Query`, `Heartbeat`, ...; `peer_client` = the node) |
| `directory-node<N>.csv` | P1, P4 | `run_id,node_id,call,request_id,client_id,epoch,outcome,duration_us,wall_ts_us` (outcome words in `docs/p4-directory.md`, "Experiment logs (for P6)") |
| `directory-sync-node<N>.csv` | P4 | `run_id,node_id,kind,peer,buckets_compared,buckets_differing,pulled,pushed,duration_us,outcome,wall_ts_us` |
| `directory-digest-node<N>.csv` | P4 | `run_id,node_id,digest,entries,tombstones,ready,wall_ts_us`, every 5 s |
| `dissemination` (one per client process) | P6 | `run_id,client_id,event,message_id,origin,kind,hops_left,from_client,result,forwarded_to,wall_ts_us` (`event`: `originate` / `receive`; `result`: `new` / `duplicate` / `invalid`) |

### To add

#### 1. `leases` (one per client process): **P2 (Laila)**

`run_id,owner,resource_id,lease_id,holder,version,event,conflict_type,urgency,message_id,wall_ts_us`

| Column | Meaning |
|---|---|
| `owner` | the owning client (the one writing the row) |
| `holder` | the client the lease is for (or that asked, for a refusal) |
| `version` | the lease's version after this event |
| `event` | `GRANTED`, `REFUSED_BUSY`, `RENEWED`, `RENEW_REFUSED`, `RELEASED`, `EXPIRED`, `REVOKED`, `STALE`, `IN_RECONCILIATION` |
| `conflict_type` | only on `STALE` / `IN_RECONCILIATION`: `stale_renew`, `stale_release`, or `double_claim` (a holder acted on a lease the owner had already given again); empty otherwise |
| `urgency` | the request's urgency on `GRANTED` / `REFUSED_BUSY`; empty otherwise |
| `message_id` | the peer call that caused it (joins with `peer-calls`); empty for `EXPIRED` |

#### 2. `offline` (one per client process): **P3 (Farida), done (#86)**

`run_id,client_id,event,item_id,peer_client,kind,verdict,detail,wall_ts_us` (`crates/client/src/offline/csv.rs`; the client program writes `offline-<client>.csv`, the simulator `offline-<pc>.csv`)

| Column | Meaning |
|---|---|
| `event` | `logged_offline` (an action on a lease while disconnected), `note_delivered`, `reconnected` (the reconnect check starts, after Register and the notes), `copy_dropped` (the check dropped a lease copy), `decided` (the check's verdict on a logged action) |
| `item_id` | the action's number, the `note_id`, or the `lease_id` (`copy_dropped`) |
| `peer_client` | the other client (the note's sender, or the lease's owner) |
| `kind` | the note's kind, or `USED` / `RELEASED` for an action |
| `verdict` | on `decided`: `kept`, `dropped`, `IN_RECONCILIATION` or `pending` (the owner was silent); empty otherwise |
| `detail` | `; `-separated. On `decided` the first part is the reason label: `taken_back`, `lease_ended`, `stale_version` (IN_RECONCILIATION), `obsolete`, `replaced`, `nothing_to_release` (dropped), `owner_silent` (pending) |

Differences from the first draft, agreed with P3: `note_left` and `note_acked` happen in P1's `presence.rs` and `note_expired` on the node, so they are not in this file (P1's cloud rows in `peer-calls` show LeaveNote and AckNotes). Because `reconnected` is written after Register and the notes, the reconciliation delay does not include the Register itself.

#### 3. `client-faults` (one per simulator process): **P6**, from the commands the simulator or the demo panel sends to P5's fault switch

`run_id,client_id,event,duration_ms,wall_ts_us`

`event`: `DISCONNECT`, `RECONNECT`, `KILL`, `REJOIN`, `DELAY_START`, `DELAY_END`. **P5 (Ziad):** OK that the simulator logs the commands it issues, rather than the fault switch itself? (Your `P5/seeded-faults` branch also writes `fault` rows into `peer-calls`; once it is merged the simulator can use it and this file becomes a cross-check.)

Written by the simulator (`crates/loadgen/src/bin/simulator.rs`), together with `sim-<pc>.csv`, one row per need:

`run_id,client_id,incident_id,resource_type,urgency,outcome,owner,tried,silent,busy,latency_us,wall_ts_us`

`outcome`: `granted`, `none_available`, `offline` (the client was disconnected) or `no_directory`; with `--flow incident` (the default since #102) also `cloud` (the plan named cloud resources only), `queued_too_long` and `no_plan`. `owner`: the client owner that granted (0 = none). `tried` / `silent` / `busy`: owners asked, and how many were silent or busy. `latency_us`: `--flow direct`, from the directory Query to the final answer (P1's `acquire`); `--flow incident`, the whole workflow (Submit to the last responder). `sim-meta-<pc>.txt` has `flow:` (a file without it is `direct`).

#### 3b. `incidents-<pc>.csv`: P1's client workflow (#101), written by P1's `peer` program and by the simulator (`--flow incident`, #102)

`run_id,client_id,incident_id,request_id,category,severity,via,plan_us,queued_ms,slot,recommended_owner,recommended_resource,outcome,granted_owner,granted_resource,fallback,plan_to_done_us,wall_ts_us`

One row per responder of the plan (`slot` 1, 2, ...); one row with `slot` 0 and `outcome` `no_plan` when the incident got no responders. `via`: `cloud` (the cloud's plan), `peers_only` (the cloud could not be reached: a search of the directory instead), `queued_too_long` (still queued after 15 s), `offline` (nothing sent). `plan_us`: the first Submit's answer time; `queued_ms`: from the first Submit to the plan (0 = not queued). `recommended_owner` 0 = a cloud resource (`outcome` `cloud`); otherwise `outcome` is how asking that owner ended (`granted`, `none_available`, `offline`, `no_directory`). `fallback`: granted by another owner than the recommended one. `plan_to_done_us`: from the plan to this responder's answer.

#### 4. `node_metrics-node<N>.csv`: **P6, done (Dec 2)**

`... ,mem_mb,net_rx_kbps,net_tx_kbps`: the node process's memory (resident set, MB) and the machine's network receive and send rate since the previous row (kbit/s, all interfaces, so on a lab PC it includes SeaweedFS traffic; loopback is counted on Linux, not on Windows). A file from before these columns is renamed to `node_metrics-node<N>.old-<unix s>.csv` when the node starts, never appended to.

## Metric definitions (one table, for the report)

Each metric is reported as the **mean and standard deviation over at least 3 runs** (grading); latencies also as p50 / p95 / p99 within a run.

| Metric (spec list) | Raw definition | From | Script |
|---|---|---|---|
| Request latency | send to the reply with a resource, per request (queue wait included), at the client: mean, median, p95, p99 | loadgen `<run>.csv` (`final`, `latency_us`, `queue_wait_ms`) | `stats` |
| Throughput as clients grow | met requests per second, per ramp stage (clients 1, 2, 4, 8, ...) | loadgen `<run>.csv` (`stage`) | `stats` |
| Election frequency, duration, message overhead | elections per second; time from election start to decision, per node; bid calls sent per election (fault rounds left out) | `elections-node<N>` | `elections` |
| Load distribution | share of elections won (requests planned) per node, overall and per 10 s window | `elections-node<N>` | `elections` |
| Behaviour before, during and after a failure | met, retried and lost requests, and latency, split by whether the request overlapped a fault | loadgen `<run>.csv` + `faults-node<N>` | `reliability`, `failover` |
| Recovery time | from `MUTE_END` (or restart) to the node's `READY` row, same node | `faults-node<N>` | `failover` |
| Failover time | latency of the requests the failure caught that a retry saved | loadgen `<run>.csv` + `faults-node<N>` | `failover` |
| Discovery query latency | client: `Query` send to reply (`direction = cloud`); node: `query` handling time | `peer-calls`, `directory-node<N>` | `phase2` (client side); `scripts/directory_metrics.py` (node side) |
| Presence-table convergence | from a Register that changed the table to the first sample at which all three nodes' digests are equal; also first-to-last node row for the same `(client_id, epoch)` | `directory-node<N>`, `directory-digest-node<N>` | `scripts/directory_metrics.py` (P4) |
| Peer delivery latency | send to reply of a peer call, by call type, `direction = out`, `result` not `SILENT` | `peer-calls` | `phase2` |
| Duplicate rate | repeated deliveries / all deliveries of `Forward`: `repeat = 1` rows over all `in` `Forward` rows, plus `dissemination` `duplicate` rows | `peer-calls`, `dissemination` | `phase2` |
| Forwarding overhead | `Forward` copies sent per message, and per client reached (= copies / distinct clients with a `new` row) | `dissemination` | `phase2` |
| Dissemination convergence | per message: last `new` receive minus `originate` (two machines: clock caveat) | `dissemination` | `phase2` |
| Offline reconciliation delay | per reconnect: from `reconnected` to the client's last `decided` row for that reconnect (one machine) | `offline` | `phase2` |
| Number and type of conflicts | distinct `lease_id`s with `STALE` or `IN_RECONCILIATION`, by `conflict_type`; plus `decided` rows with verdict `IN_RECONCILIATION`, by P3's reason label (`taken_back`, `lease_ended`, `stale_version`) | `leases`, `offline` | `phase2` |
| Submit latency (#102) | the first Submit's answer time, per incident (`plan_us`), and the time queued (`queued_ms`, queued incidents only) | `incidents` | `phase2` |
| Plans naming client-owned resources (#102) | incidents with `via = cloud` and at least one responder with `recommended_owner > 0`, over all `via = cloud` incidents | `incidents` | `phase2` |
| Granted by the recommended owner (#102) | client-owned responders granted with `fallback = false`, over all client-owned responders | `incidents` | `phase2` |
| Fallback rate (#102) | client-owned responders granted with `fallback = true`, over all client-owned responders | `incidents` | `phase2` |
| Plan-to-grant latency (#102) | `plan_to_done_us` of the client-owned responders that were granted | `incidents` | `phase2` |
| CPU, memory, network, queue use | per node per second: `cpu_pct`, `mem_mb`, `net_rx_kbps` / `net_tx_kbps`, `queue_len`; mean and peak per run | `node_metrics-node<N>` | `phase2` |

**`phase2`** (`crates/loadgen/src/bin/phase2.rs`) computes every row marked `phase2` from one or more run folders, per run and, for 2 runs or more, the mean ± standard deviation:

```
cargo run --release -p loadgen --bin phase2 -- results/sim-r1 results/sim-r2 results/sim-r3
```

Put every log of a run in its folder (the simulator's `logs/` from each PC, and each node's `logs/`, in any subfolders). Rows are kept by `run_id` (the folder name, or `--run-id`); `node_metrics` rows by the run's time window.

**`phase1`** (`crates/loadgen/src/bin/phase1.rs`) does the same for the Phase 1 rows (`stats`, `elections`, `reliability`, `failover`), using those scripts' own code, so every number keeps its definition:

```
cargo run --release -p loadgen --bin phase1 -- results/std-r1 results/std-r2 results/std-r3
```

A run folder holds the loadgen CSV(s) and `.meta.txt`, and the nodes' `elections-node*.csv` and `faults-*.csv`. It prints per run: requests, met %, latency (mean, p50, p95, p99), throughput (and per ramp stage), elections (count, per second, duration p50/p95, bid calls per election, splits, win share per node), reliability per scenario, retried, lost, and per failure detection, failover, reroute and recovery; then their mean ± standard deviation. Both scripts print the loadgen version first and warn when runs of different versions are averaged (#81).

## Experiment rules (grading)

1. **At least 3 runs per measured scenario**, named `<scenario>-r1..r3`. The report gives the mean and the standard deviation across the runs.
2. **Same conditions only.** Two runs are compared only if their `.meta.txt` flags, seeds, client counts and build match. A run that differs (for example, clients stopped early) is labelled as different in the report, not averaged in.
3. **One run with a failure during Phase 2 traffic:** a cloud node, or the storage, is stopped while clients register and query. Its rows are split into before / during / after by the fault log.
4. **Volume:** tens of thousands of operations per scenario, from the logs, not screenshots.

## Agreed or still open

| Item | Status |
|---|---|
| Duplicates of `Forward` | **Agreed:** P5's transport answers a repeated `message_id` from its cache before the handler runs, so the duplicate rate reads `peer-calls.repeat`. |
| Discovery latency on the client | **Agreed:** P1 logs cloud calls in `peer-calls` with `direction = cloud`; no separate file. |
| Presence-table convergence | **Agreed:** P4's digests and script; my old "convergence probe" file is dropped. |
| `Forward` payload | **Open (proto: "agreed with P6").** Proposal: UTF-8 JSON. `INCIDENT_SUMMARY` = `{"incident_id":7,"category":"FIRE","severity":8,"zone":{"x":2,"y":3}}`; `ACKNOWLEDGEMENT` = `{"ack_of":"<message_id>"}` |
| `offline` columns | **Done:** P3's log is merged (#86) and the simulator writes it. |
| `leases` columns | **Open:** P2. Until P2's lease manager is merged, owners are P1's `TempOwner`, which writes no lease log: conflicts are counted from `offline` only. |
| `client-faults` columns | **Done:** written by the simulator. |
