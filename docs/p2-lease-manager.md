# P2 owner-side lease manager

The client owns its offered resources and is the authority for lease decisions. The implementation
is in `crates/client/src/leases.rs` and `crates/client/src/owner.rs`, with peer and cloud wiring in
`crates/client/src/bin/peer.rs` and `crates/client/src/cloud_assign.rs`.

## Lease behavior

- Direct `RequestResource` calls reach the owner lease logic. A P3 `NEED_RESOURCE` note only
  displays the request to the owner; the requester asks again when it reconnects.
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

The peer listener starts while an owner-scoped assignment audit runs in the background. Until
recovery succeeds, the owner refuses new grants; recovery retries if fewer than two nodes are
ready. The client queries all three nodes. At least two complete, successful responses are required.
The client merges records by
`lease_id` and highest version before selecting active records, so released and expired tombstones
prevent older active records from being restored. Recovery failure is retried; the listener remains
available for peer-to-peer traffic while grants stay disabled.

`AssignmentUpdate.units` carries the lease quantity. A recovered value of zero is normalized to one
for records written by older senders. Quantity is compared during same-version conflict detection,
but never affects highest-version selection.

## Incident TTL and duplicate requests

The holder starts a monotonic TTL deadline when it submits an incident. At expiry it marks the
incident expired once, stops using and renewing its associated held leases, and sends a Release for
each. If disconnected, it records terminal Release actions so reconnect sends them without a
preceding Renew check. A lost Release is bounded by the owner's independent lease-expiry timer.
Incident TTL never compares clocks across machines and does not add a notification protocol.

The P2 lease manager does not duplicate request caching. P5's peer reply cache returns the stored
reply for repeated message ids; lease-version checks independently prevent old renew and release
operations from mutating a lease again.
