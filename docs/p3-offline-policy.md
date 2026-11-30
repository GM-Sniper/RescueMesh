# P3: Best-effort offline policy (Phase 2)

Owner: P3 (Farida). Code: `crates/client/src/offline/`. Formats: the Phase 2 Contract.

A client can lose its connection at any time (cable pulled, PC asleep, process killed). This page says what it may still do while offline, how others reach it, and what happens when it comes back. Everything is best effort: nothing waits forever, and silence is never treated as an error.

## 1. Reaching an offline client: notes

| Rule | Value | Why |
|---|---|---|
| Kinds | `NEED_RESOURCE` ("I need your resource", with an urgency 1 to 10) and `RETURN_RESOURCE` ("give it back", with the lease_id) | The only two things a peer may need from someone it cannot reach |
| Where | `notes/<to>/<note_id>` in the cloud, left on **all three nodes** with one request_id | Any node the recipient registers with can deliver it |
| Duplicates | The sender makes the note_id; the cloud stores with create-if-absent; the recipient handles each note_id once | A retry, or the same note on three nodes, is one note |
| Lifetime | 120 s on the cloud node's clock; an expired note is dropped, never delivered | A note is about the current state, not history. A two-minute-old "I need it" is no longer true |
| Cap | 20 notes per recipient; past that the oldest is dropped | One flooding sender cannot fill the store |
| Delivery | Every unexpired note comes back in the recipient's Register reply; it acks the ones it handled, and they are never delivered again | No extra call: a returning client registers anyway |

## 2. When a client comes back

The order is fixed (Contract, borrower rule):

1. **Register.** The reply carries the notes.
2. **Handle the notes before anything else.**
   - `RETURN_RESOURCE` from the lease's owner: drop the lease copy and stop using the resource. If the lease is already gone, there is nothing to do. If the note comes from anyone other than the owner, it is ignored.
   - `NEED_RESOURCE`: if the client still owns the resource, the note becomes an incoming request for the owner logic, with the same urgency rules as a direct request. Otherwise it is dropped.
   - Ack every handled note.
3. **Check the leases with their owners** and decide every action in the offline log (section 4).

## 3. While offline: what a client may do

- **Borrower rule.** A borrower may use a leased resource only until its **local timer** ends. The timer starts when the grant arrives, on the borrower's own clock, so clock differences between PCs do not matter. When the timer ends, the client stops using the resource, even with no connection to anyone.
- **Every action is logged as speculative.** Each time the client acts on a lease or gives one back while disconnected, the action goes into a local log, marked speculative, because the client cannot check the current state.
- **Retention.** At most 50 entries. Past that the oldest is dropped and counted.
- It sends nothing. Outgoing calls are not sent while disconnected; notes and Releases wait for the reconnect.

## 4. Reconnect check: keep, drop or IN_RECONCILIATION

The owner's answer is the truth. Each logged action gets one verdict:

| Situation | Verdict |
|---|---|
| Older than 120 s | **Dropped**: obsolete |
| A later action on the same resource is about a newer lease | **Dropped**: replaced by a newer state |
| The owner is silent | **Pending**: stays in the log, still speculative, checked again at the next reconnect |
| Used, and the owner holds the lease at the same version | **Kept** |
| Used, but the owner holds another version or no longer holds it | **IN_RECONCILIATION**: shown in the log and the panel, never accepted silently |
| Released, and the owner still holds it | **Kept**: the Release is sent now |
| Released, and the owner no longer holds it | **Dropped**: nothing left to give back |

Lease copies follow the Contract's STALE rule: a copy the owner no longer holds at that version is dropped. A copy whose timer ended, with nothing logged on it, is dropped without asking anyone.

**Example (unplugged cable).** F holds H's ambulance (lease L1, version 1) and is unplugged. F sends the ambulance to incident 42, so the log gets "Used L1 v1, speculative". H wants it back for a more urgent request, finds F silent, and leaves a RETURN_RESOURCE note. F comes back and registers. It gets the note first, drops its L1 copy and acks the note. Then the check asks H about L1, H says it no longer holds it, and the "Used L1" action is marked IN_RECONCILIATION. The conflict is visible instead of silently accepted. Test: `offline::tests::on_reconnect_notes_come_first_then_the_check`.

## 5. Limits (honest)

- **Obsolete wins over conflict.** An action older than 120 s is dropped even if it would have been a conflict. Leases last 10 s, so after two minutes the action is long over; we report current state, not history.
- **No read-only lease check in the Contract.** The check needs the owner's current version of a lease. The closest call is Renew, which also extends the lease. This is open with P1 and P2.
- **A NEED_RESOURCE note has no open call to answer.** If the owner grants it, the grant must reach the requester another way. This is open with P2 and P5.
- **Stand-in directory.** With P1's in-memory stand-in, each node keeps its own notes, so a note can arrive twice, or late from a node the client did not register with first. The client handles each note_id once (it remembers note_ids for 120 s). With P4's SeaweedFS directory there is one shared table.
- **Numbers are code defaults for now** (50 entries, 120 s), not yet in the cluster config, to avoid clashing with the open config changes. They move to the config once those are merged.
