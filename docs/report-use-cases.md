# Report section: the nine demonstration scenarios as use cases (draft, P6)

**Status: draft, Dec 3.** The spec lists nine scenarios: four from Phase 1 and five from Phase 2.
The build plan asks for each one as a detailed use case: **starting state, steps, expected result,
and the log that proves it**. Each scenario's owner checks their use case. **[lab Dec 3]** marks
a result filled in from tonight's runs.

**Common starting state** (all nine): 3 cloud nodes on PC1–PC3, each with SeaweedFS 4.56 and
`backend = "s3"`, the shared storage reset, all 3 nodes logged `rejoin: ready`. Clients run on
PCs A, B and C. Every program uses the same `--run-id`, so all logs of one run join.

| # | Scenario | Phase | Owner(s) |
|---|---|---|---|
| 1 | Normal cloud operation | 1 | P3 (election), P1 |
| 2 | Load imbalance | 1 | P3 |
| 3 | Server failure | 1 | P5, P1 |
| 4 | Server recovery | 1 | P3, P5 |
| 5 | Peer discovery | 2 | P4, P1 |
| 6 | Direct P2P exchange | 2 | P5, P6 |
| 7 | Offline peer | 2 | P3, P1 |
| 8 | Conflicting claim | 2 | P2, P3 |
| 9 | Scale / stress | 2 | P6, P5 |

---

## 1. Normal cloud operation

**Spec:** generate many incident requests and show that different cloud peers are elected as load changes.

- **Actor:** client PCs sending incidents (loadgen).
- **Starting state:** common; all resources free.
- **Steps:**
  1. Start load from client A: the ramp experiment (1, 2, 4, 8, 16 clients, 30 s each).
  2. Each request goes to all 3 nodes; the nodes run the election (bids by load score) and the winner plans and commits.
  3. Watch the "executor node" change in the demo panel as the load grows.
- **Expected result:** every request gets one plan, from one node. More than one node wins elections over the run; no request is planned twice.
- **Log that proves it:** `elections-node<N>.csv` (one row per election with every node's bid score and the winner); the loadgen CSV (`executor_node` per request). `elections` and `phase1` print the win share per node.
- **Measured:** win share per node, elections per s, election duration p50/p95 **[lab Dec 3]**.

## 2. Load imbalance

**Spec:** artificially increase load on one server and show the election / load balancing responds.

- **Actor:** operator (demo panel), loadgen.
- **Starting state:** scenario 1 running at a steady load.
- **Steps:**
  1. Put CPU stress on node 2 (demo panel, "CPU stress"); or locally start node 2 slower (`planner_iterations`, `experiments/loaded-node-local.toml`).
  2. Keep the same load running for 30 s.
  3. Remove the stress.
- **Expected result:** node 2's load score rises, so it loses most elections while stressed; its win share drops and comes back after the stress ends. No request is lost.
- **Log that proves it:** `node_metrics-node<N>.csv` (CPU, queue and load score per second); `elections-node<N>.csv` (node 2's bids lose during the stress window).
- **Measured:** win share per node before / during / after.

## 3. Server failure

**Spec:** make the elected server unresponsive during active load; show continued service by the remaining peers.

- **Actor:** operator (P5's injector), loadgen.
- **Starting state:** scenario 1 running.
- **Steps:**
  1. Mute node 2 for 8 s: `inject --node 2 --duration 8s` (it hangs and answers nothing; the reliability experiment does this on a timer).
  2. The other two nodes stop hearing its heartbeats and mark it suspected down.
  3. Requests whose election node 2 had won time out at the client and are retried with the **same `request_id`**; the other two nodes elect a new winner.
- **Expected result:** the peers detect it in about 1.5 s; no request fails for good; a request caught mid-plan comes back after one retry, without being planned twice.
- **Log that proves it:** `faults-node<N>.csv` (node 2: `MUTE_START`, `MUTE_END`, and the requests it had won when muted; nodes 1 and 3: `PEER_DOWN`, `PEER_UP`); the loadgen CSV (`attempts`, `outcome`); `reliability` and `failover` print detection, failover and reroute time.
- **Measured:** reliability % with one node down, detection / failover time **[lab Dec 3]**.

## 4. Server recovery

**Spec:** bring the failed server back and show state reconstruction / convergence before it takes part again.

- **Actor:** the muted node itself.
- **Starting state:** scenario 3, node 2 muted.
- **Steps:**
  1. The mute ends.
  2. Node 2 runs the rejoin rule: drops its election decisions from before the mute, reads the shared state once, and waits to hear a heartbeat from a peer.
  3. Only then do its bids say `ready = true`.
- **Expected result:** node 2 wins no election until it is ready; it is ready within about one heartbeat (500 ms) plus one storage read.
- **Log that proves it:** `faults-node2.csv`: `READY` row after `MUTE_END` (same node, same clock); `elections-node*.csv`: node 2 is never the `winner` between `MUTE_END` and `READY`.
- **Measured:** recovery time = `READY` − `MUTE_END` **[lab Dec 3]**.

## 5. Peer discovery

**Spec:** register many simulated users, query by zone / capability, and verify directory consistency on all cloud peers.

- **Actor:** simulated clients (simulator, or P4's dirtool).
- **Starting state:** common; the directory is empty.
- **Steps:**
  1. Start 300 clients (100 on each client PC). Each one registers with all 3 nodes and heartbeats every 10 s (30 s lease).
  2. Each client queries its zone for the other clients there (and owners by resource type when it needs one).
  3. Compare the three nodes' directory copies.
- **Expected result:** every node answers every query from its own memory copy; the three copies agree (equal digests) shortly after each change; a client that stops heartbeating disappears after its lease.
- **Log that proves it:** `peer-calls-<pc>.csv` (rows with `direction = cloud`: Register, Query and their latency); `directory-node<N>.csv` (each node's handling); `directory-digest-node<N>.csv` (digests every 5 s).
- **Measured:** discovery query latency (`phase2`); presence-table convergence (`scripts/directory_metrics.py`) **[lab Dec 3]**.

## 6. Direct P2P exchange

**Spec:** two or more clients exchange incident / resource updates without the cloud carrying the payload.

- **Actor:** two or more simulated clients in the same zone.
- **Starting state:** scenario 5 done (the clients know each other from the directory).
- **Steps:**
  1. Client X needs a resource: it gets owners from a directory query, then calls the owner **directly** (`RequestResource`); the owner answers with a lease.
  2. Client X sends an incident summary to its zone: **dissemination** forwards it client to client, at most 3 hops, at most 3 targets per hop, each message ID handled once.
  3. Zone subscribers get updates pushed to them directly.
- **Expected result:** the payload goes only between clients; the cloud sees only the directory calls. Every client in the zone gets the message once; repeats are recognised and dropped.
- **Log that proves it:** `peer-calls-<pc>.csv` (`direction = in / out`, peer to peer, with message IDs; the nodes' logs have no such calls); `dissemination-<pc>.csv` (originate, receive, duplicate, forward).
- **Measured:** peer delivery latency by call, duplicate rate, forwarding overhead (copies per message), dissemination convergence **[lab Dec 3]**.

## 7. Offline peer

**Spec:** disconnect a client, create updates elsewhere, reconnect it, and show best-effort synchronisation.

- **Actor:** one client going offline; other clients and the cloud.
- **Starting state:** scenario 6 running; the client holds a lease.
- **Steps:**
  1. Disconnect the client (the simulator does this at random, 2 to 20 s; or pull its cable).
  2. While it is away: other clients leave it **notes** at the cloud (e.g. NEED_RESOURCE, PENDING_UPDATE), and its lease may expire at the owner. The offline client logs its own actions locally, marked speculative.
  3. Reconnect: it registers again with a new epoch, gets its notes in the register reply and handles them first, then runs the reconnect check on every logged action.
- **Expected result:** every unexpired note is delivered once; each logged action ends as **kept**, **dropped** or **IN_RECONCILIATION** (e.g. the lease ended while it was away). Nothing it did offline overrides the current state silently.
- **Log that proves it:** `offline-<pc>.csv` (`logged_offline`, `note_delivered`, `reconnected`, `decided` with the verdict and reason); `client-faults-<pc>.csv` (when it went offline and came back).
- **Measured:** offline reconciliation delay; IN_RECONCILIATION count by reason **[lab Dec 3]**. Policy: `docs/p3-offline-policy.md`.

## 8. Conflicting claim

**Spec:** two clients try to reserve the same resource under delay or disconnection; show the conflict policy.

- **Actor:** two clients, one owner.
- **Starting state:** one free resource at one owner.
- **Steps:**
  1. Client X and client Y ask the owner for the same resource at about the same time (or X gets it, goes offline, and its lease expires while Y gets it).
  2. The owner grants first come, first served: X gets version 1, Y gets `REFUSED_BUSY` with how long it stays busy.
  3. X comes back and renews or releases with its **old version**.
- **Expected result:** the owner never has two active leases on one resource. The old version is answered **STALE**; the client marks its copy **IN_RECONCILIATION** and the conflict is visible in the log and the panel.
- **Log that proves it:** `leases-<client>.csv` (P2: grants, refusals, STALE, by `conflict_type`); `offline-<pc>.csv` (`decided` = IN_RECONCILIATION, reason `stale_version` / `lease_ended`).
- **Measured:** number and type of conflicts. **Open:** P2's lease manager and its `leases` log are not merged yet; until then the owner is P1's stand-in and conflicts are counted from the `offline` log only.

## 9. Scale / stress

**Spec:** run large automated experiments and report latency, throughput, election overhead, failure-recovery behaviour and convergence.

- **Actor:** the simulator (300 clients over 3 PCs) and loadgen.
- **Starting state:** common.
- **Steps:**
  1. Phase 1 load: the ramp experiment, 3 runs; the reliability experiment, 3 runs (`docs/p6-lab-tonight.md`, blocks 1 and 4).
  2. Phase 2 load: 300 clients for 2 minutes with random needs, random urgency, and a fault per client about once a minute; 3 runs (block 2).
  3. The same with cloud node 2 stopped for 30 s in the middle; 3 runs (block 3).
- **Expected result:** the metrics hold under load; with node 2 stopped, clients keep registering and querying through the other two nodes (`no directory` stays near 0).
- **Log that proves it:** all of the above; `node_metrics-node<N>.csv` for CPU, memory, network and queue per node.
- **Measured:** every metric above as **mean ± standard deviation over 3 runs** (`phase1`, `phase2`), each labelled with the loadgen version **[lab Dec 3]**.
