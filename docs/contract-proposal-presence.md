# Proposal for the Contract: two Presence rules

For: Ramy (owner of the Contract and the proto). From: Yasmina (P4, the directory).

Two rules the nodes already apply but the Contract does not state. Without them, client code can
follow the Contract and still be treated wrongly by the nodes. The wording below is meant to go
into the Contract's section "Presence: heartbeat and lease" as it stands.

## 1. Add to the Heartbeat row of the call table ("Effect" column)

> The seq counts up by at least 1 per heartbeat. A heartbeat whose seq is not above the last one
> the node accepted for that epoch is a late or repeated copy: the node ignores it (IGNORED). A
> heartbeat with a newer epoch than the node holds means the node missed the client's Register:
> the node answers UNKNOWN and the client registers again.

## 2. Replace the rule for "Delayed heartbeats" in the spec-problem table

Current:

> A late heartbeat for a live entry just extends it. A heartbeat with an older epoch or a lower
> seq is ignored. A heartbeat for an entry that already expired is answered UNKNOWN, and the
> client registers again

Proposed:

> A late heartbeat for a live entry just extends it. A heartbeat with an older epoch, or a seq
> not above the last one, is ignored. A heartbeat for an entry that already expired, for a client
> the node does not know, or with a newer epoch than the node holds (the node missed a Register)
> is answered UNKNOWN, and the client registers again.

## Why

- **Seq "not above", not only "lower":** a duplicated heartbeat with the same seq must not count
  twice. The client must therefore never resend an old seq; P1's client already counts up.
- **Newer epoch → UNKNOWN:** a node that was down or lost a call during a zone move still holds
  the old epoch. Answering UNKNOWN makes the client register again within one heartbeat (10 s), so
  the node is fixed without waiting for anti-entropy (30 s). P1's node code and client already
  do this; the Contract should say it so other client code does too.
