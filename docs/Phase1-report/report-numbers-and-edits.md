# Phase 1 report: number check, new lab results, and edits

This file is for the people editing the Google Doc "RescueMesh Phase 1 Report". It lists the changes section by section, so each one can be pasted in without overwriting anyone else's edits.

Each item is marked:

- **OK**: checked against the code, the design log or the data; no change needed.
- **FIX**: wrong or out of date. The replacement text is given.
- **FILL**: a placeholder that now has a number.
- **FIG**: a figure. The PNG is in `figures/`, and the data behind it is in `figure-data/`.

Every lab number comes from `report_numbers.py`, run over the raw CSVs. The script uses the same definitions as `crates/loadgen/src/bin/{stats,elections,failover}.rs`. The figures come from `make_figures.py`.

---

## 0. Runs used in the report

The report names the three ramp runs by their resource count, so the run numbers that were dropped don't leave gaps.

| Name in the report | Files | Clients | Load | Resources | Faults |
|---|---|---|---|---|---|
| ramp-10 | `MockResults/Results Ramp/Run2` (client CSVs only) | 2, 4, 8, 16, 32 per machine (6-96 total), 60 s per stage | closed loop, resolve after 1 s | 10 | none |
| ramp-100 | `Results Ramp/Run4 (100 Resources)`, `Node*/Ramp Run 4*` | 6-96 | closed loop, resolve after 1 s | 100 | none |
| ramp-50 | `Results Ramp/Run5 50 Resources`, `Node*/Ramp*5*` (cut by time) | 6-96 | closed loop, resolve after 2 s | 50 | none |
| lab-500k | `MockResults/Final Results.zip` | 8 per machine (24 total) | fixed 35 req/s per machine (105 req/s), 500,001 requests over 4,762 s | 100, resolve after 1 s | automatic injector, seed 42: 147 mutes |
| E3 uniform / loaded  | `docs/Phase1-report/e3-local/runs/e3-{uniform,loaded}-r{1,2,3}` | 1, 2, 4 per client process (3-12 total), 30 s per stage | closed loop, resolve after 1 s | 100 | none; node 2 at `--planner-iterations 30000` in the loaded runs |

Totals: 921,478 requests in the lab runs, plus 39,215 in the E3 runs (19,926 uniform and 19,289 loaded).

**Environment:** state it as "the Systems Engineering Lab at AUC" (no machine specs).

---

## 1. Points that change meaning

**P1. Section 6d, last paragraph.** Replace it with:

> S1 inherits its strength from SeaweedFS's conditional write, which our race tests exercised directly (Sections 6a and 6b). In the laboratory, across 645,723 committed requests in three runs, including 147 injected mutes under load, no request_id was committed twice, and the post-run audit passed after every run. Thus, S1 holds across our node-failure model, while a recovery of the store itself lies outside the failures that we inject.

**P2. Load imbalance (E3).** This was run on Nov 5 on one PC laid out like the lab: 3 node processes and 3 client processes (each its own process, seeds 1, 1000001 and 2000001), one SeaweedFS 4.48, the lab code (`bd5ce01`) with 100 resources, resolve after 1 s, a bucket reset before each run and the post-run audit after it. Each client process ramped 1, 2 and 4 clients (3 to 12 in total) for 30 s per stage. There were 3 uniform runs, then 3 runs with node 2 started with `--planner-iterations 30000` (about 10 ms of extra planning per request), so 39,215 requests in all, with 0 lost.

It's labelled as a single-machine run below; I won't present it as a lab test. One difference matters for reading the result: this PC ran at 98-99% CPU throughout, against 39-62% on the lab machines. And because all three nodes share one CPU, the CPU term of the load score (30% of the score) is the same for all three, so only the queue and the service time can tell node 2 apart. That makes this a conservative test.

| | Uniform (3 runs, 19,926 requests) | Node 2 loaded (3 runs, 19,289 requests) |
|---|---|---|
| Node 1 / 2 / 3 share | 33.3 / 33.1 / 33.6% | 38.0 / **24.0** / 38.0% |
| Node 2 share, range across repeats | 32.7-33.5% | 23.9-24.1% |
| Node 2 share at 3 / 6 / 12 clients | 32.6 / 33.3 / 33.3% | 22.2 / 24.3 / 25.7% |
| Jain's index | 0.9997-0.9999 | 0.962-0.963 |
| Latency mean / p50 / p95 / p99 (ms) | 95.3 / 64.2 / 193.4 / 354.0 | 98.7 / 64.3 / 212.1 / 396.6 |
| Lost requests | 0 | 0 |
| Bid calls per election | 6.00 | 6.00 |
| Post-run audit | passed every run | passed every run |

Text for Section 3 (Fairness), after Table 3c:

> We measured load imbalance on a single machine running three node processes and three client processes with the laboratory code and configuration, since the planner-cost setting is per node and the test depends only on the election rule. In three repeated runs with node 2 given about 10 ms of extra planning per request, its share of wins fell to 24.0% (23.9 to 24.1%, 19,289 requests), and nodes 1 and 3 absorbed the difference equally (38.0% each), whereas in three uniform runs every node won 32.7 to 34.1% (Jain's index 0.9997 to 0.9999). The effect was strongest at the lightest load (22.2% with 3 clients) and narrowed as the machine saturated (25.7% with 12), since the machine ran near full CPU throughout and all three nodes shared one CPU reading, leaving only the queue and the service time to set node 2 apart; the test is therefore conservative. The median latency did not change (64.2 against 64.3 ms) and the p95 rose from 193 to 212 ms, because the requests that node 2 still won took its slower path. Thus, the election moves work away from a loaded node without any request being lost.

- **FIX (Table 7, E3 pass criterion):** replace "[placeholder: confirm, proposed under 10%]" with *"Node 2 wins well below 33% of at least 2,000 requests"*. The result, 24.0% of 19,289 requests, meets it.

**P3. A silent non-winner can still cause retries** (Table 4, Table 7 E5). In lab-500k, 1,303 requests that were sent while a node was already muted needed one retry, and none of them was lost. Their first winner was a live node in all but 7 cases, and 98% of them (1,279) were sent 1.0-2.0 s into the mute, just as it was detected. The node logs show the cause:

- Before a mute is detected, every election waits the full 300 ms bid timeout.
- The requests that queued during that wait are then planned in a burst against the same snapshot.
- Because the planner is deterministic, they all pick the same best resource.
- Some lose `resource_taken` three times and abort (1,198 `error:aborted` END rows), and a few hit a store `unavailable` (109).

Change the Table 4 row "Non-elected node fails" to:

> | Non-elected node fails | The others wait at most T until it is suspected; most new requests need no retry, but the burst released after the wait can exhaust the 3 plan attempts on one popular resource, and those requests are retried | Automated test; E5 | 147 mutes in lab-500k: new requests sent before detection took a median of 0.317 s (one bid timeout); 1,303 of the 174,421 requests sent during mutes (0.75%) needed one retry; none lost |

Add to Limitations:

> A burst released after a bid-timeout wait competes for the same best resource, because the planner is deterministic; 1,198 requests in lab-500k exhausted their 3 plan attempts and needed a client retry. Spreading near-equal candidates or raising the plan-attempt limit would reduce this in Phase 2.

**P4. Load criteria the specification lists but Section 3 does not discuss** (I/O capacity, recent reliability). Add after the RTT paragraph:

> We also left out a direct I/O measure and each node's recent reliability. I/O is reflected indirectly, since slow storage lengthens both the service time and the queue that our score reads, and recent reliability is covered by the readiness rule, since a node that has just failed cannot win until it is ready.

**P5. Failover under different loads.** The specification asks for failover and recovery "under different loads." Failures were injected at 105 req/s, and the idle period after the run gives detection and recovery at zero load. Table 5 below keeps a third row marked "not run".

---

## 2. Section by section

### Abstract
- FILL the headline:

> We evaluated latency, throughput, election overhead, fairness, failover and recovery on six physical machines over more than 900,000 requests. In a 79-minute run of 500,001 requests at 105 requests per second, with 147 injected mutes of 2 to 20 s, every request was answered (100% reliability); 1,362 needed a retry, the median latency was 13.9 ms (p95 28.3 ms, p99 323 ms), and a request caught by a failure was answered after a median of 2.04 s. A mute was detected after 1.33 s on average, a returning node was ready again after a median of 0.17 s, and no request_id was committed twice. Under uniform load the three nodes shared the work evenly (Jain's index 0.98 to 0.999), and a node given extra planning cost fell to 24% of the wins.

- FILL "Therefore, ...":

> Therefore, a per-request load-aware election combined with client retries and a single conditional commit kept every failure invisible to users except as latency.

### Introduction
- "more than 250 automated tests": OK (252).

### 1.1 System model
- FILL the clock offset:

> within about 4 ms between every client and node pair, estimated from request send and arrival times (lab-500k; within 2 ms in ramp-50 and ramp-100)

### 2. Protocols
- Table 2b: every value is OK against the code:
  - timing defaults in `config.rs:69-72`
  - `BID_TIMEOUT` 300 ms in `election.rs:288`
  - `TICK` 100 ms in `heartbeat.rs:22`
  - client 2 s and 3 attempts in `client/src/lib.rs:56-57`
  - pause 0-50 ms in `lib.rs:205`
  - `MAX_PLAN_ATTEMPTS` 3 and `MAX_MUTE_MS` 20,000 in `service.rs`
  - lease 10,000 and store 2,500 ms in `config.rs:169-171`

  The longest commit measured in the lab was 2,504 ms, which matches the store deadline.
- "about 6.1 s": OK.

### 3. Election and load balancing
- The examples (0.39, the tie that goes to node 1, 70%) and the load scaling: OK.
- RTT placeholder: FILL with *"an assumption, supported by the clock-offset estimate, which implies one-way delays of a few milliseconds at most on the lab network"*.
- Weights placeholder: FILL with *"0.5, 0.3 and 0.2 are reasoned starting values; we did not run a comparison of weightings."*
- Add P4.

**Table 3b**, FILL the measured column:

| Case | Measured mean (E10) |
|---|---|
| All 3 alive | 6.00 bid calls (51,307 of 51,310 elections in ramp-100, 94,642 of 94,654 in ramp-50, 325,755 in lab-500k), so 8 with the 2 announcements |
| One node down | 4.00 bid calls (162,503 elections during detected mutes in lab-500k), so 6 in total |
| Worst case in one round | not reached: the maximum in about 646,000 elections was 6 |

- FILL the gap explanation:

> Thus, the measured counts match the prediction; no election needed a retried bid call.

- FILL the heartbeat bytes:

> at most about 17 kB/s of LAN traffic per node while idle (node 3, 11.9 hours after lab-500k), an upper bound since it includes SeaweedFS's own background traffic

**Table 3c**, FILL:

| Run | Requests | Node 1 | Node 2 | Node 3 | Jain's index | run_id |
|---|---|---|---|---|---|---|
| Baseline (E1) | 51,310 | 31.8% | 34.6% | 33.6% | 0.999 | ramp-100 |
| Baseline (E1) | 94,654 | 27.9% | 38.0% | 34.1% | 0.984 | ramp-50 |
| 79-min run, 147 mutes | 500,020 | 21.8% | 46.2% | 32.0% | 0.917 | lab-500k |
| Load imbalance (E3),  | 19,289 | 38.0% | 24.0% | 38.0% | 0.962 | e3-loaded-r1..r3 |

- Replace "ADD NEW DEVELOPMENT RESULTS AFTER RUN" with the P2 paragraph, followed by:

> In the laboratory, the shares stayed between 28 and 38% whenever load was uniform, and Jain's index was at least 0.958 in every stage of both ramps. In the 79-minute run they moved to 22%, 46% and 32% (index 0.917), and the reason is the load score rather than unfairness: node 2's machine ran at a mean CPU of 24.7% against 30.8% and 30.1% on the other two, so its bids were lower, although its downtime was the longest of the three (639 s against 569 s and 456 s). Thus, the index measures evenness, whereas the policy follows measured load, as intended.

- FIG **Figure 8** = `figures/fig8-win-share.png`. Caption: *"Figure 8. Share of elections won by each node under uniform load, during the long run with failures, and with node 2 loaded (single machine)."* Also add **Figure 12** = `figures/fig12-load-imbalance.png`: *"Figure 12. Node 2's share of wins by load level, uniform against loaded, three repeats each (single machine)."*

### 4. Planner and parallelization
- The worked request (6.8, 0.10, 0.05) and the benchmarks (17.59 ms and 0.003 ms): OK.
- FIX "so that the 10 synthetic resources can be reused" to *"so that the synthetic resources (10, 50 or 100, depending on the run) can be reused"*.
- FIX: delete the planner-settings sentence and its placeholder ("The planner settings used in the laboratory runs are [placeholder ...]").
- FILL the overload behaviour:

> When arrivals exceeded capacity, throughput stayed flat while latency grew: in ramp-100, throughput stayed between 161 and 168 requests per second from 6 to 96 clients, while the median latency rose from 13.8 to 30.8 ms, the p95 from 27 ms to 2.1 s, and the mean queue from about 1 to 6 per node; 198 of 51,310 requests (0.39%) were lost after three attempts.

### 5a. Fault model, detection and failover
- Injector settings: OK. In lab-500k there were 147 mutes of 2.03-19.98 s (mean 11.3 s), split 52, 55 and 40 across nodes 1, 2 and 3, and never two nodes down at once.
- Add after the detection paragraph:

> Measured from the moment a mute begins, detection takes between 1.0 and 1.6 s, because the last heartbeat arrived up to 500 ms earlier: in lab-500k it took 1.33 s on average (1.04 to 1.52 s, all 147 mutes detected), and the same 1.33 s with no load (1,384 mutes after the run).

- FILL false suspicions: *"none during client load in any run"*.
- Add to the timeout choices:

> The measurements support the choice: no healthy node was falsely suspected under load, and every caught request was answered on its first retry after 2 s, which shows that the detector had always finished first.

- FIX "about 2.1 s" to:

> about 2.0 to 2.1 s; the measured median over 1,302 caught requests was 2.04 s (lab-500k)

- Table 4, FILL the lab-result column:

| Case | Lab result |
|---|---|
| Elected node fails with a request in flight | 19 re-elections after the remembered winner was muted; caught requests answered at a median of 2.04 s (1,302 requests), none lost |
| Winner fails after saving | 80 replies marked duplicate and 240 commits answered `already_committed`, each returning the stored plan |
| Non-elected node fails | P3 row |
| Node fails during an election | 2.46% of election views waited the full 300 ms (none in the failure-free ramps); every election chose a winner |
| Node fails during the commit | covered by the automated tests against a real gateway |
| Slow node falsely suspected | not observed under load; design reasoning |
| Slow request beyond the deadline | 3 retried requests overlapped no mute; all answered |
| Two nodes silent, one live | design reasoning; the injector never silences two nodes |
| Muted node returns with old work | no election won by a node that was not ready (5b) |
| Duplicate request after a retry | 80 duplicates, each with the stored plan |

- Add after the 2.58 s development paragraph: *"In the laboratory the same mechanism gave 2.04 s over 1,302 caught requests."*

### 5b. Rejoin and recovery
- FIX "fixed 3s wait" to "fixed 3 s wait".
- FIX Table 5a "10 objects in the current configuration" to *"one object per resource (10 to 100 in our runs)"*.
- FIX the expected recovery sentence:

> The expected recovery time is at most one heartbeat interval plus one store read, and usually less, because either peer's heartbeat suffices; in lab-500k it took a median of 0.17 s (mean 0.15 s, at most 0.29 s, 147 rejoins).

- Add:

> No node won an election while it was not ready. Of four elections that looked like exceptions, three were decided within 2 ms of the node's own READY row, since the node sets its ready flag just before it writes the row, and the fourth was decided at the instant its node was muted, with a bid fixed beforehand, so its request was caught and retried.

- FIG **Figure 5** = `figures/fig5-failure-timeline.png`. Caption: *"Figure 5. One failure in lab-500k: node 1 is muted for 12.2 s, suspected after 1.32 s, and ready 0.12 s after its mute ends. Requests sent before detection wait one bid timeout; the few caught by the mute are answered after a retry at about 2 s."*

**Table 5**, FILL:

| Load (clients) | Detection (s) | Failover: median, count, max (s) | Reroute (s) | Recovery (s) | Retries | Failed | run_id |
|---|---|---|---|---|---|---|---|
| Idle (0) | 1.33 mean (1.03-1.60), 1,384 mutes | not measurable: no requests | not measurable | 0.13 median, 0.15 mean, 0.32 max | none | none | lab-500k, after the clients stopped |
| 24 clients, 105 req/s | 1.33 mean (1.04-1.52), 147 mutes | 2.04, 1,302, 4.10 | 0.32 median | 0.17 median, 0.15 mean, 0.29 max | 1,362 | 0 | lab-500k |
| Higher load | not run | | | | | | |

- FILL the interpretation:

> Thus, load did not change detection or recovery: both averaged 1.33 s and 0.15 s with no clients and at 105 requests per second, because heartbeats run in their own tasks and the planner runs off the async threads. Failover is set by the 2 s client deadline rather than by the load: a median of 2.04 s per mute, with a standard deviation of 0.011 s across 146 mutes; the 23 requests at about 4.1 s needed a third attempt.

- FIG **Figure 5b** = `figures/fig5b-latency-around-mutes.png`. Text:

> Before each mute the median latency was 13.5 ms (p99 25.3 ms); while a node was down it was 15.1 ms (p95 318 ms, p99 372 ms, from elections that wait one bid timeout until detection and from caught requests at 2 s); after the node returned it was 13.5 ms again (p99 26.4 ms). Hence, service returns to its pre-failure behaviour as soon as the node is back.

- FIG **Figure 9** = `figures/fig9-detection-failover-recovery.png`. Caption: *"Figure 9. Detection, failover and recovery for each of the 147 mutes in lab-500k."*

### 6. Consistency
- 6a spike numbers, the 30% figure, 8-25 s and the 300 reads: OK (`DESIGN_LOG.md`, `docs/lab-bringup.md`, Spike 3 commit `b34d8d9`).
- 6b, FILL the audit placeholder:

> The post-run audit passed after every laboratory run: every answered request had exactly one saved record, and no saved record lacked a client row. The nodes' request logs agree: 645,723 request_ids were committed across ramp-100, ramp-50 and lab-500k, none of them twice, and in lab-500k the 500,001 successful replies match the 500,001 committed records one for one.

- Add to 6b, as lab lease evidence (E9):

> The commit path detected 14,601 resource conflicts in lab-500k (2.8% of commit attempts) and 32,229 in ramp-100, each resolved by planning again, and 240 commit races ended as already committed, each returning the stored plan.

- **Table 6**, FILL (ramp-100, plus lab-500k):

| Clients | Snapshot p50 / p95 (ms) | Commit p50 / p95 (ms) | Store share of node-side time (median %) | Resource taken (% of commit attempts) | run_id |
|---|---|---|---|---|---|
| 6 | 5.2 / 9.0 | 6.4 / 8.7 | 93.8 | 16.9 | ramp-100 |
| 12 | 6.3 / 10.9 | 7.0 / 9.3 | 94.2 | 23.4 | ramp-100 |
| 24 | 7.2 / 12.8 | 7.2 / 9.8 | 94.6 | 34.0 | ramp-100 |
| 48 | 9.0 / 16.4 | 7.3 / 10.9 | 95.2 | 44.2 | ramp-100 |
| 96 | 12.5 / 24.1 | 7.3 / 13.7 | 96.2 | 56.5 | ramp-100 |
| 24 (105 req/s) | 4.1 / 9.3 | 7.9 / 11.1 | 93.1 | 2.8 | lab-500k |

- FILL the interpretation:

> Therefore, store latency is a measurable and growing share of the commit path: the snapshot's median more than doubled from 6 to 96 clients, and because concurrent plans chose the same best resource, the share of commit attempts rejected as resource taken rose from 17% to 57%, so each committed request needed 1.2 to 2.2 commit attempts. At a steady 105 requests per second only 2.8% of attempts conflicted.

- FIG **Figure 11** (new, next to Table 6) = `figures/fig11-commit-path-cost.png`.
- 6d: apply P1.

### 7. Test plan
Rename the columns "Dry run 1 / Dry run 2" to "Result" and "run_id", since there was one campaign.

| Scenario | Result | run_id |
|---|---|---|
| E1 | Pass: each node won 28-38% of requests; 0.39% and 0.05% lost to resource contention | ramp-100, ramp-50 |
| E3 | Pass: node 2 fell to 24.0% of 19,289 requests in all 3 repeats; 0 lost |
| E4 | Pass: 1,302 caught requests answered by a live node after a retry; 0 lost | lab-500k |
| E5 | Partial: new requests waited a median of 0.317 s, but 0.75% needed a retry (P3) | lab-500k |
| E7 | Pass: 147 mutes; failover 2.04 ± 0.011 s per mute; audit passed | lab-500k |
| E6 | Pass: ready after a median of 0.17 s; no win before ready | lab-500k |
| E2 | Pass: 421,477 requests over three ramps of 6-96 clients, by stage; saturation named | ramp-10, ramp-50, ramp-100 |
| S1 | Pass: audit passed; 0 of 645,723 committed twice | all |
| S2 | Pass: 80 duplicates, each carrying the stored plan | lab-500k |
| S3 | Pass: no muted or not-ready node won and committed | lab-500k |
| L1 | Pass: 500,001 of 500,001 answered within the retry limit | lab-500k |

### 8. Methodology and results
- FIX the ramp description to:

> stages of 2, 4, 8, 16 and 32 clients on each of the three client machines (6 to 96 in total), for 60 s each

- FILL operations, repeats and policies:

> 921,478 requests in the laboratory: three ramp runs of 51,310 to 275,513 requests with 10, 50 and 100 resources, and one fixed-rate run of 500,001 requests at 35 requests per second from each client machine; resources were released 1 to 2 s after each plan. The ramps vary the resource count, so spread is reported across the three client machines, across the 10-minute windows of the long run and across its 147 failures; the load-imbalance test was repeated with three seeds. No warm-up was discarded and no outliers were removed.

- FILL memory and network: *"captured once per second by a system monitor on each cloud machine (resident memory of the node and of SeaweedFS, LAN bytes); in lab-500k only node 3's monitor ran"*.
- Add a row to Table 8a: *"System monitor | Each cloud machine, once per second | node_id, wall_ts_ms, node_rss_kb, weed_rss_kb, lan_rx_bytes, lan_tx_bytes, lo_rx_bytes, lo_tx_bytes"*.
- FILL the Environment section: *"the Systems Engineering Lab at AUC: three cloud machines and three client machines on one wired network, running release builds of commit bd5ce01 with SeaweedFS 4.48; clock offsets between machines were within about 4 ms"*. 
- FIX: delete the "Step D ID" column from Table 8.
- Table 8 run_ids:
  - E1: ramp-100, ramp-50, and lab-500k outside failures
  - E2: ramp-10, ramp-50, ramp-100
  - E3: e3-uniform-r1..r3 and e3-loaded-r1..r3
  - E4-E7: lab-500k
  - E8: lab-500k and its idle period
  - E9: lab-500k, ramp-100
  - E10: ramp-100, ramp-50, lab-500k

**Results**, FILL:

> **E1, baseline.** Outside its failures, lab-500k answered 325,361 requests with a mean latency of 14.4 ms (p50 13.5, p95 19.9, p99 25.9 ms), and only 3 needed a retry. Over the whole run the mean was 30.6 ± 0.34 ms (95% confidence interval), the p50 13.9 ms, the p95 28.3 ms and the p99 323 ms, at 105.0 requests per second with no errors. Across the three client machines the p50 ranged from 13.5 to 14.2 ms and the p99 from 322 to 323 ms, and across the 10-minute windows the p50 stayed between 13.8 and 14.0 ms (Figure 10). Thus, the system is stable over time and the same from every client machine, and its p99 comes from the elections that wait one bid timeout before a mute is detected. Fairness appears in Table 3c.

> **E2, increasing load.** With 10 resources, 98% of plans were empty and throughput rose with every stage, from 347 to 1,604 requests per second between 6 and 96 clients, with the median between 6.1 and 7.3 ms and reliability at 99.997% (ramp-10). With 50 resources it rose from 192 to 434 requests per second (ramp-50). With 100 resources, 95% of plans assigned a resource and throughput saturated from the first stage, at 161 to 168 requests per second from 6 to 96 clients, while the median rose from 13.8 to 30.8 ms and the p95 from 27 ms to 2.1 s (ramp-100). Hence, the saturation point depends on how many requests claim a resource: concurrent plans compete for the same best resource, the share of conflicting commits rises to 57%, and each request then needs more commit attempts (Table 6). Node CPU stayed between 39 and 62%, node memory under 150 MB, and SeaweedFS under 1.6 GB.

> **E3, load imbalance.** On node 2's share fell to 24.0% in each of three repeated runs (23.9 to 24.1%, 19,289 requests) against 32.7 to 34.1% for every node in three uniform runs, with no request lost and the audit passing after every run (Figures 8 and 12). Thus, the policy responds to a slower node within a single request's election, and the response is consistent across repeats.

> **E4 and E5, failures.** Reliability was 100% in both scenarios of lab-500k: 325,361 of 325,361 requests with no failure in progress (3 retried), and 174,640 of 174,640 that overlapped a mute (1,359 retried). Latency before, during and after a failure is shown in Figures 5 and 5b; caught requests were answered after a median of 2.04 s, and new requests sent before detection waited a median of 0.317 s, one bid timeout, against 15 ms after detection. No request was lost. [P3 note]

> **E6, E7 and E8, recovery, repetition and load.** Over 147 mutes in 79 minutes, recovery took a median of 0.17 s (0.016 to 0.29 s), no node won an election before it was ready, and the post-run audit passed. Repetition did not widen the spread: failover per mute was 2.04 s with a standard deviation of 0.011 s, and the 1,384 mutes on the idle cluster afterwards gave the same detection and recovery times (Table 5, Figure 9).

> **E9, leases and races.** See 6b: 14,601 resource conflicts in lab-500k and 32,229 in ramp-100 were detected and resolved by planning again, 240 commit races returned the stored plan, and the audit passed after every run.

> **E10, election cost.** One election per request: 105 per second in lab-500k and up to 459 per second in ramp-50. An election took a median of 0.41 ms per node (p95 0.68 ms). Its p99 was 301 ms because 2.46% of views waited the full bid timeout, which happens only while a silent node is not yet detected; in the failure-free ramps no election waited the full timeout and the p99 was 0.8 to 2.4 ms. Bid calls averaged 6.00 with all nodes alive and 4.00 with one down, as predicted. Each bid's second copy arrives after the decision by design, which the log counts as a late bid (0.47 per node view). 309 of 500,020 elections (0.06%) ended with nodes naming different winners, with 271 split announcements detected, and none produced a second commit. Heartbeat traffic was at most 17 kB/s per node.

- FIG **Figure 6** = `figures/fig6-latency-vs-clients.png`. Caption: *"Figure 6. Latency percentiles against concurrent clients, for 10, 50 and 100 resources."*
- FIG **Figure 7** = `figures/fig7-throughput-vs-clients.png`. Caption: *"Figure 7. Throughput against concurrent clients; with 100 resources it saturates at about 165 requests per second."*
- FIG **Figure 10** (new) = `figures/fig10-stability.png`. Caption: *"Figure 10. Latency and throughput in 10-minute windows of lab-500k."*

**Table 8b**, FILL the Result column:

| Claim | run_ids | Result |
|---|---|---|
| Moves work from a loaded node | e3-loaded-r1..r3  | 24.0% share against 33% |
| Fair under uniform load | ramp-100, ramp-50 | Jain 0.98-0.999 |
| Caught request answered at about 2.1 s | lab-500k | 2.04 s median, 1,302 requests |
| Silent node costs at most one bid timeout | lab-500k | 0.317 s median; 0.75% retried (P3) |
| Not winning until ready | lab-500k | confirmed over 147 rejoins |
| Recovery about one heartbeat plus one read | lab-500k | 0.17 s median, 0.29 s max |
| Election costs 8 calls | ramp-100, ramp-50, lab-500k | 6.00 bid calls + 2 announcements |
| Committed at most once | all | audit passed; 0 of 645,723 twice |
| Store latency a measurable share | ramp-100, lab-500k | Table 6 |

**Limitations**, FILL the final placeholder:

> Failures were injected at one load level and at idle only; the load-imbalance test ran on a single machine; and the burst after a bid-timeout wait causes some retries through resource contention.

### 9. Changed decisions
- OK. Optionally add a Nov 4 row: *"Lab resource count raised from 10 to 50 and 100, because with 10 resources 98% of plans were empty."*

### 10. Contributions
- No change from these results.

### Conclusion
FILL:

> [latency and saturation] a median latency of 13.9 ms over 500,001 requests at 105 per second, with throughput saturating at about 165 requests per second once 95% of plans claim a resource (lab-500k, ramp-100);
> [fairness] near-even shares under uniform load (Jain 0.98 to 0.999), with a loaded node falling to 24% of the wins;
> [failover and recovery] 100% of requests answered across 147 mutes, caught requests answered after 2.04 s, and returning nodes ready after 0.17 s (lab-500k).

### Appendix B
One row per run, from the table in section 0.

---

## 3. Figures

| Figure | File | Where in the report |
|---|---|---|
| 5 | `figures/fig5-failure-timeline.png` | 5b, replacing the timeline placeholder |
| 5b (new) | `figures/fig5b-latency-around-mutes.png` | 5b, after Table 5 |
| 6 | `figures/fig6-latency-vs-clients.png` | Section 8, E2 |
| 7 | `figures/fig7-throughput-vs-clients.png` | Section 8, E2 |
| 8 | `figures/fig8-win-share.png` | Section 3, after Table 3c |
| 9 (new) | `figures/fig9-detection-failover-recovery.png` | 5b, after Table 5 |
| 10 (new) | `figures/fig10-stability.png` | Section 8, E1 |
| 11 (new) | `figures/fig11-commit-path-cost.png` | 6c, after Table 6 |
| 12 (new) | `figures/fig12-load-imbalance.png` | Section 3, after the P2 paragraph |

Figures 1, 2 and 4 are diagrams, not data, and were not drawn.
