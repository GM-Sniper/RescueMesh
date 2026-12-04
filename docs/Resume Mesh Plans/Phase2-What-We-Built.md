# RescueMesh Phase 2: what we built and why

*For Ramy (P1), to explain our Phase 2 work to the team or the professor. State as of Tue Dec 1, 2026 (replaces the Nov 30 version).*

---

## 1. The big picture in one minute

**Phase 1** was a pure cloud system. A client sent an incident to all 3 cloud nodes. The nodes ran an election (lowest load score wins), and the winner planned which resources to send and wrote the result to shared storage (SeaweedFS).

**Phase 2** turns it into a **cloud + peer-to-peer (P2P)** system:

- **Clients own their resources.** A hospital owns its ambulances. If another client needs one, it asks the hospital **directly**, peer to peer. The hospital lends it for a limited time (a **lease**).
- **The cloud becomes a phone book and a mailbox.** It no longer decides everything. It keeps:
  - a **directory**: who is online, where they are (zone), how to reach them, and what they offer
  - a **mailbox of notes** for clients that are offline ("I need your ambulance", "give it back")
- **Clients talk to each other** to request, renew and return resources, and to spread incident news.

### What changed on Dec 1, and why

Phase 1 scored **14.25/20**. The professor's main criticism: the system **leaned on shared storage and on comparing clocks between machines**. The new Contract (Dec 1) answers that:

- **Every cloud node keeps its own copy** of the directory and notes **in memory** and answers from it.
- **SeaweedFS is only the backup.** Writes go to it in the background. If it's down, nodes keep working and catch it up later.
- **Nodes now sync with each other** (anti-entropy). The old "nodes only do election and fault injection" rule no longer applies.
- **A restarted node rebuilds** from the backup plus one live peer.
- **Presence is a heartbeat**: every 10 s, with a 30 s lease that each node counts on **its own clock**.

---

## 2. Timeline of what we did

| What | PR | Who | State |
|---|---|---|---|
| Phase 1 fix: incidents with no free resource wait in a queue | #46 | Ramy | merged |
| Phase 1 fix: one incident can get several resources | #43 | Laila | merged |
| **The Phase 2 Contract in code: the proto (v4)** | #47 | Ramy | merged |
| **Directory, auto-register, notes, query, candidate order, call log** | #48 | Ramy | merged |
| Peer building blocks: duplicate-safe replies, client fault switch, peer log | #49 | Ziad | merged |
| Peer listener, calls, subscriptions, client fault commands | #50 | Ziad | merged |
| Notes mailbox and offline behaviour (client side) | #52 | Farida | approved |
| Storage safety: commit vs takeover without timing (D-13) | #53 | Yasmina | approved |
| SeaweedFS 4.56 pin and lab upgrade | #55 | Yasmina | approved |
| Peer copies with version-vector sync (D-08) | #56 | Yasmina | approved (draft) |
| **Directory: memory copy per node, storage backup, node sync (D-17 to D-19)** | #54 | Yasmina | approved |
| **Presence heartbeat and Deregister** | #59 | Ramy | included in #54; closed when #54 merges |
| Standalone lease manager | #58 | Laila | to review |
| Phase 1 metric fixes | #57 | Habiba | to review |

Merge order for the directory work: **#53, then #56, then #54** (with #59 closed, since #54 already contains it).

---

## 3. The proto: the "contract" everyone codes against

### What it is

The proto file is the **interface definition** for the whole system: every message and every call between machines. Everyone generates their code from the same file, so the client, the nodes and the peers **cannot disagree on a message format**.

### Service 1: `Directory` (client ↔ cloud)

| Call | What it does |
|---|---|
| **Register** | "I'm online: here is my zone, my address, what I offer." Also used to move zones or change offers. The reply carries any **notes** waiting for this client, and says **STALE** if a newer registration is already stored |
| **Heartbeat** | "Still here" every 10 s. The answer is OK, IGNORED (an old or repeated copy) or UNKNOWN (register again) |
| **Deregister** | "I'm leaving on purpose": remove me now |
| **Query** | "Who is online?", optionally filtered by zone and/or by what they offer |
| **ReportSuspect** | "Client X didn't answer me." Marks X, so others try someone else first |
| **LeaveNote** | Leave a message for a client that is offline |
| **AckNotes** | "I've handled these notes": don't deliver them again |

### Service 2: `Peer` (client ↔ client, the cloud is not involved)

| Call | What it does |
|---|---|
| **RequestResource** | Ask an owner for a resource, with an urgency (1–10) |
| **Renew** | "Can I keep it longer?" |
| **Release** | "I'm giving it back early" |
| **Subscribe** / **PushUpdate** | Get told when a resource's lease changes |
| **Forward** | Pass incident news on to other peers, with a hop limit (gossip) |

### Service 3: `DirectorySync` (node ↔ node, new Dec 1)

The cloud nodes compare and repair their directory copies (section 6). Clients never call it. It also has a **Digest** call, so in the lab we can show that the 3 copies are identical.

### Design ideas baked into the proto

- **Unique IDs made by the sender** for requests, messages, notes and leases. The receiver recognises a **duplicate** and doesn't do it twice. This is the basis of **idempotency** everywhere.
- **Client IDs start at 10000**, so they can never be confused with node IDs 1–3.
- **Durations, not timestamps, cross machines.** PCs' clocks disagree (**clock skew**), so the proto sends "this lasts 30 s", never "this ends at 14:32". This now holds for node-to-node sync too.
- **Lease versions.** Every lease has a version that goes up on every change. An old version gets **STALE**: "your copy is out of date."
- **The owner is the source of truth** for its own resources. The directory only shows what an owner *published*; the owner's live answer wins.

---

## 4. Client identity

Every client has an **identity**: an ID (10000 and up), a role (e.g. "hospital"), a zone on the 5×5 campus grid, and the address where peers can reach it.

It's **validated at startup** (fail fast). A bad ID, a zone off the grid, or an address nobody can dial stops the client right away. The cloud runs **the same checks**.

---

## 5. The directory on each node

### Memory first, storage as backup

Each node holds the whole directory **in its own memory** and answers every call from there. That makes calls fast, and it means a node doesn't depend on storage to answer.

**SeaweedFS is the backup:**
- Every change is also written there **in the background**.
- If storage is down, the writes queue up per client and are retried every second.
- Writes only move **forward**: a backup copy is never replaced by an older one.

This is the professor's point: storage is for **durability** (surviving a restart), not for running the system.

### Two layers

1. **Rules layer** (Ramy): all the Contract's logic. Who wins, what expires, what a query returns. Written **once**.
2. **Store layer** (Yasmina): the in-memory table, the backup to storage, the sweep and the sync.

This is **separation of concerns**: the rules are policy, the store is mechanism.

### Epoch: "newest version wins"

The **epoch** is the client's clock (in ms) when it registers. It acts as a **version number for that client's entry**. Epochs from the same client are always strictly increasing.

| Incoming register vs what's stored | What happens |
|---|---|
| Nothing stored yet | Create it |
| **Higher** epoch | Replace it (new start, zone move, offer change) and clear any suspect label |
| **Same** epoch | A retry: nothing is written. This node just restarts its 30 s timer |
| **Lower** epoch | An old, delayed message: nothing changes, and the reply says **STALE** with the stored epoch |
| Under a recent **Deregister** (same or older epoch) | STALE: a late retry can't bring a client back that left |

This is **last-writer-wins ordered by epoch**. A **delayed or reordered message can never overwrite newer data**. Clock skew doesn't matter, because we only compare epochs **from the same client**.

### Presence: heartbeat and lease (soft state)

A registration is **soft state**: it fades unless renewed.

- The client sends a **heartbeat every 10 s** to all 3 nodes, with a **seq** number that counts up.
- Each node keeps the client live until **30 s after the last heartbeat it received**, counted on **its own clock**. So 3 missed heartbeats means gone.
- **Heartbeats are never written to storage.** 300 clients × 3 nodes every 10 s would be 90 writes a second just to say "still here".

| Heartbeat | Answer | Why |
|---|---|---|
| Same epoch, higher seq, entry live | **OK** | live another 30 s |
| Older epoch, or seq not above the last one | **IGNORED** | a late or repeated copy can't count twice |
| Unknown client, expired entry, or newer epoch than stored | **UNKNOWN** | the client registers again (same epoch) and this node is fixed within 10 s |

**Deregister** is a clean exit:
- The entry is removed at once.
- A **tombstone** (a "deleted" marker with the epoch) is kept for 60 s, so a late copy of an old Register can't bring the client back.
- An older-epoch Deregister is ignored. It's safe to repeat.

A **sweep** every second removes expired entries and old tombstones.

### Concurrency inside one node: compare-and-swap

Two requests for the same client can arrive at once. A naive "read, decide, write" could lose one (a **lost update**). Each write says "only save if the version is still the one I read" (**compare-and-swap**). If someone wrote in between, the rules re-read and try again.

### Suspects

When client A can't reach client B, A reports B as a **suspect**:
- The report says **which epoch** of B it saw. If B has registered again since, the report is ignored, so it can't flag the new registration.
- The **first report is kept**.
- Suspects are **listed last** in queries, but still listed (the owner may answer anyway).
- A newer epoch from B clears the label.

This is a lightweight **failure detector** shared through the cloud.

### Notes: a mailbox for offline clients

If B is offline, A leaves a **note** ("I need your resource", "give back this lease"). B gets its notes in the reply to its next Register.

- **One copy per note:** the note ID makes a retry a duplicate.
- **Short lifetime: 120 s.** Old notes are dropped, never replayed: acting on stale information is worse than not acting.
- **At most 20 per client**; past that, the oldest is dropped (**bounded retention**).
- **Ack = a marker, not a delete**, so a slow retry after the ack is recognised.
- Notes are memory-first too, backed up to storage and reloaded at start.

### Query: the same answer from every node

Query filters by zone and by what a client offers. Results are always in the **same order** (non-suspects first, then by client ID). So with the same data, **every node gives an identical answer**. That makes the consistency demo easy and client behaviour **deterministic**.

### Input validation

Every request is checked **before** it can change anything: IDs, zones, addresses, epoch > 0, offers, note kinds. Errors come in two kinds:
- **Invalid** (permanent): don't retry.
- **Unavailable** (transient): retry, or try another node. A node also says this while it's still rebuilding.

---

## 6. Keeping the 3 copies the same

Three mechanisms, each covering what the one before can miss.

### 1. The client sends every change to all 3 nodes (multicast)

Register, Deregister, notes, acks and suspect reports go to **all 3 nodes at once**.

- **Done at the first OK.** This is **availability over strict agreement**: a dead node never slows a client down.
- **Silent nodes get the same message again in the background, until they answer.** The gaps grow 2 s, 4 s, 8 s… up to 30 s (**exponential backoff**). Resending is safe because every call is **idempotent**.
- This stops when a newer register replaces the message, or the client goes offline.

### 2. Heartbeats repair a node within 10 s

A node that missed a Register answers the next heartbeat with **UNKNOWN**. The client registers again, and that node is fixed.

### 3. Anti-entropy between nodes every 30 s (new)

Every 30 s, each node compares its copy with **one random live peer**:
1. Clients are split into **256 groups**. Each node sends one short summary (a hash) per group.
2. Only the groups whose summaries differ are compared entry by entry.
3. Each node takes the other's **higher** items (higher epoch wins, and a tombstone beats a live entry at the same epoch).

Lease times travel as **"time left"**, never as clock times, so no two machines compare clocks. Expired items are never sent. The cost is tiny when the copies already agree, because only 256 summaries cross the network.

### Rebuild after a restart

A node that starts:
1. loads the backup from storage, giving every loaded client **one fresh lease** (their heartbeats take over from there)
2. syncs once with the **first peer that answers within 2 s**
3. only then starts answering. Until then it says Unavailable, so a half-empty copy is never served.

This is the Contract's "rebuild from storage and a peer".

---

## 7. Serving the directory on the cloud nodes

### One port, three services

Directory, DirectorySync and Phase 1's Node service share **one port**. gRPC routes each call by name. That means no new firewall rules, and one connection carries everything (**multiplexing**).

### The mute switch (fault injection)

Phase 1 can **mute** a node to simulate a crash:
- **Muted when a call arrives:** the call is held, then dropped. The caller sees **silence until its own timeout**, like a crashed machine (**crash / omission failure**).
- **Muted while handling a call:** the reply is thrown away. The change may be saved, but the client retries, and that's safe because calls are idempotent: **at-least-once + idempotent = effectively once**.

### The logs (for the metrics)

- **Node side:** one CSV row per directory call (the call, the client, the outcome such as created / retry / alive / unknown / deregistered, the duration).
- **Client side:** one row per directory call per node, in the peer log as direction `cloud`.

Both use the same run ID, so Habiba can **join them**. This gives:
- **discovery query latency**
- **presence-table convergence**: the gap between the first and last node applying the same change

### Configuration

Every number is in the cluster config file, so it can be tuned **without recompiling**:

| Setting | Default | Used by |
|---|---|---|
| Registration lease | **30 s** | nodes |
| Heartbeat interval | **10 s** (must be shorter than the lease) | clients |
| Deregister tombstone | 60 s | nodes |
| Anti-entropy round | 30 s | nodes |
| Sweep of expired entries | 1 s | nodes |
| Note lifetime | 120 s | nodes |
| Notes per client | 20 | nodes |
| Call timeout | 1 s | clients |
| Resend gaps | 2 s, doubling to 30 s | clients |

Bad values (like 0, or a heartbeat slower than the lease) stop the program at startup.

---

## 8. The client middleware (Ramy)

The layer between a client's app and the network.

### Auto-register

- Register goes to all 3 nodes and is done at the first OK (section 6).
- **New epoch** on start, on **reconnect**, on a **zone move** (registered right away, so the move is visible at once) and on an **offer change**.
- **While disconnected** (Ziad's fault switch) the client sends **nothing**. On reconnect, it registers again with a new epoch.

### Heartbeats and Deregister

- A background loop sends a heartbeat round every 10 s, with a rising seq.
- **No resends:** the next round, 10 s later, *is* the retry.
- Any **UNKNOWN** makes the client register again with the same epoch.
- **Deregister** stops the heartbeats and is delivered like Register.
- Nothing is sent before the first Register, after a Deregister, or while disconnected.

### Notes

- Notes in a Register reply are **handled first**, before the client does anything else, so it catches up on what it missed.
- Each note is handled **once**: the client remembers note IDs for 120 s.
- It acks after handling, and **re-acks** a note it sees again (that node missed the ack).

### Query

Sent to **all 3 nodes**; the **fastest answer wins** and the slower calls are cancelled. That gives low latency, and a silent node costs nothing. (The Contract says "one node with fallback"; this is waiting on the professor's answer to question 2.5.)

### Candidate order: who to ask for a resource

1. **Rank** offers: available first, then not suspected, then nearest, then by ID (deterministic).
2. Ask owners **one at a time**.
3. If an owner is **silent**: report it as a suspect, leave it a NEED note, and **skip its other offers**.
4. On a grant: **subscribe** to the owner, to hear about lease changes.

---

## 9. Teammates' parts, and how they connect

- **Ziad (#49, #50):** duplicate-safe peer replies (the same request ID is processed once), the client fault switch (disconnect / slow), the peer listener and calls, subscriptions, and the peer log.
- **Farida (#52):** the client's notes mailbox and offline behaviour, which plug into the note handling above.
- **Yasmina (#53–#56):**
  - storage safety without timing (D-13)
  - the SeaweedFS 4.56 pin
  - peer copy sync (D-08)
  - the memory-first directory, tombstones and node anti-entropy (D-17 to D-19)
- **Laila (#58):** the lease manager (owner side: grant, renew, release, expire).
- **Habiba (#57):** metric fixes from Phase 1.

---

## 10. What the system guarantees, and its known limits

| Property | Status |
|---|---|
| No lost updates inside a node | ✅ compare-and-swap |
| Retries and duplicates are harmless | ✅ every call is idempotent |
| The 3 directory copies converge | ✅ client multicast + heartbeat repair (≤10 s) + anti-entropy (≤30 s) |
| No clock is compared across machines | ✅ leases counted on each node's own clock; durations travel |
| A dead or muted node never blocks a client | ✅ done at the first OK |
| A restarted node catches up | ✅ rebuild from storage + a peer before answering |
| Storage down doesn't stop the directory | ✅ memory first, backup retried every second |
| A left client can't be brought back by a late message | ✅ 60 s tombstone |
| **Notes are not synced between nodes** | ⚠️ They rely on client multicast and the backup; a note can be missing on one node for a while |
| **A note can be delivered twice** | ⚠️ The client remembers note IDs for 120 s, so it acts only once |
| **Busy offers appear in queries** | ℹ️ On purpose: the directory is a hint, the owner decides |
| **A client whose clock goes backwards after a restart** | ⚠️ Its Register is STALE until the old entry expires (~30 s); the client handling of STALE is still to do |

---

## 11. Questions you might get, with answers

**"Isn't the cloud just relying on SeaweedFS again?"**
No. Each node answers from its own memory. Storage is only the backup for restarts, written in the background, and the nodes keep working if it's down.

**"How do the nodes stay consistent?"**
Three layers. The client sends every change to all 3 nodes. Heartbeats fix a node that missed a Register within 10 s. Anti-entropy compares copies every 30 s and takes the higher version. Because every change is idempotent and "newest epoch wins", the copies converge in any order.

**"What about clock differences between PCs?"**
We never compare clocks across machines. Each node counts a client's lease from the moment *it* received the heartbeat. Sync sends "time left", not a time. Epochs are only compared with the same client's epochs.

**"Why heartbeats instead of re-registering?"**
A heartbeat is tiny and never touches storage. It also detects a node that missed a Register (UNKNOWN), so it doubles as a repair mechanism.

**"Why is a register done after only one OK?"**
Availability. In an emergency, a client must not wait because one node is down. The others are caught up in the background.

**"What happens to a client that crashes?"**
It stops heartbeating, and after 30 s every node drops it (soft state). Peers that can't reach it report it as a suspect, so others try someone else first.

**"Why keep a tombstone after Deregister?"**
A delayed copy of an old Register could otherwise recreate a client that has left. The marker lasts 60 s, longer than any retry.

**"What is a library and what is ours?"**
- **Library:** gRPC (tonic) for calls and connections; tokio for concurrency.
- **Ours:**
  - the directory rules and epoch ordering
  - heartbeats and leases
  - tombstones
  - multicast with background catch-up
  - anti-entropy and rebuild
  - notes, query and candidate order
  - the mute and disconnect behaviour
  - the logs

---

## 12. What's next (my part)

1. **Submit deadline (D-14):** keep retrying until about 35 s, instead of a fixed 3 attempts. The attempt length (2 s vs 3 s) is still to decide.
2. **Client STALE handling:** use `stale` / `stored_epoch` in the Register reply (register again above the stored epoch), and send the suspect's epoch in ReportSuspect.
3. **Contract and proto batch:**
   - AssignmentUpdate
   - zone subscriptions
   - PENDING_UPDATE
   - Incident EXPIRED
   - Yasmina's two Presence rules
4. **Clock offset measurement (N8).**
5. **End-to-end master script** for the lab run (Thu Dec 3).

---

## Glossary

| Term | Meaning here |
|---|---|
| **Idempotent** | Doing it twice has the same effect as doing it once |
| **Eventual consistency** | Copies may differ briefly but end up the same |
| **Last-writer-wins (by epoch)** | When two versions conflict, the higher epoch is kept |
| **Compare-and-swap** | Write only if nobody changed it since you read it; otherwise re-read and retry |
| **Soft state / lease** | Data that expires unless renewed, so failures clean themselves up |
| **Heartbeat** | A small periodic "still here" message that renews a lease |
| **Tombstone** | A "deleted" marker kept for a while, so late duplicates can't bring the data back |
| **Anti-entropy** | Nodes periodically compare their copies and repair differences |
| **Write-behind backup** | Changes go to memory first and to durable storage in the background |
| **Crash / omission failure** | A failed machine goes silent rather than sending errors |
| **At-least-once delivery** | A message may arrive more than once, but isn't lost while retries continue |
| **Multicast** | The client sends the same message to all nodes |
| **Source of truth** | The one place whose answer wins (here: the resource owner) |

---

## Where it lives (if someone asks to see code)

| Piece | File |
|---|---|
| Message and call definitions | `proto/rescuemesh.proto` |
| Client identity, `[directory]` settings | `crates/common/src/config.rs` |
| Directory rules (Register, Heartbeat, Deregister, Query, Suspect, notes) | `crates/node/src/directory.rs` |
| Memory-first store, backup, sweep | `crates/node/src/memory_first.rs` (Yasmina) |
| Node anti-entropy and rebuild | `crates/node/src/directory_sync.rs` (Yasmina) |
| Directory on the network, mute behaviour | `crates/node/src/directory_service.rs` |
| Auto-register, heartbeats, notes, query | `crates/client/src/presence.rs` |
| Candidate order | `crates/client/src/acquire.rs` |
| Peer building blocks | `crates/client/src/peer/` (Ziad) |
