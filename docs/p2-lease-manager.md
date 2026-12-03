# P2 owner-side lease manager

The client owns its offered resources and is the authority for lease decisions. The implementation
is in `crates/client/src/leases.rs` and `crates/client/src/owner.rs`, with peer and cloud wiring in
`crates/client/src/bin/peer.rs` and `crates/client/src/cloud_assign.rs`.

## Lease behavior

- Direct `RequestResource` calls and P3 `NEED_RESOURCE` notes use the same owner request path.
- Grants are immediate and first-come-first-served; there is no urgency decision window.
- A request with `duration_ms = 0` uses the offer's lease length, or 10,000 ms if unset. A
  non-zero request is capped at that length.
- A lease starts at version 1. Successful renewals, releases and expirations advance the version;
  an old version is rejected as `STALE`.
- Expiration is judged using the owner's clock. Expired and released quantities become available
  again. Stale actions are recorded for reconciliation and do not reserve resources.
- A renewal adds the requested duration to the current end time. Its reply reports remaining time,
  which the borrower uses to restart its local timer.

## Cloud assignment delivery

The owner queues an `AssignmentUpdate` after each grant, renewal, release, revocation and expiry.
The sender calls all distinct configured destinations without waiting for assignment-backup
readiness. An RPC `OK` means the node accepted the update in memory; S3 persistence is asynchronous.

A valid 2-of-3 quorum requires exactly three configured, distinct destinations and at least two
successful acknowledgements. Failed destinations remain in an in-memory retry task and only those
destinations are retried. These retries are not durable across process restarts.

## Restart recovery

Before the peer listener starts, the client queries all three nodes using an owner-scoped assignment
audit. At least two complete, successful responses are required. The client merges records by
`lease_id` and highest version before selecting active records, so released and expired tombstones
prevent older active records from being restored. Recovery failure keeps the listener closed and is
retried.

`AssignmentUpdate.units` carries the lease quantity. A recovered value of zero is normalized to one
for records written by older senders. Quantity is compared during same-version conflict detection,
but never affects highest-version selection.

## Incident TTL and duplicate requests

`TempOwner::release_incident` ends the owner's live leases for an incident idempotently and queues
released assignment records. The node-side incident TTL path currently expires the incident and
releases planner assignments, but no production interface connects that event to
`TempOwner::release_incident`. The P2 TTL integration therefore remains incomplete pending
coordination on the owner notification/interface.

The P2 lease manager does not duplicate request caching. P5's peer reply cache returns the stored
reply for repeated message ids; lease-version checks independently prevent old renew and release
operations from mutating a lease again.

Incident TTL cleanup remains incomplete: the node-side authoritative expiry does not yet notify the
owning client's lease manager. The durable owner-directed event and its P1/P3/P4 routing are
intentionally not implemented here pending agreement across those components.
