//! Direct client-to-client calls (owner: P5, Phase 2).
//!
//! Every client runs a `Peer` listener at its endpoint (proto `service Peer`). After discovery,
//! clients call each other directly: the cloud is not in the data path. This module is the
//! transport only. What a call *means* is decided by others, through [`PeerHandler`]:
//! P2's owner logic answers `RequestResource`, `Renew` and `Release`; P1/P3's middleware
//! receives `PushUpdate`; P6's dissemination receives `Forward`.
//!
//! What the transport guarantees (Phase 2 Contract, "Rules that apply to everything"):
//!
//! * **One answer per message_id.** A repeated `message_id` returns the stored reply and the
//!   handler is not called again, even if the repeat arrives while the first is still running
//!   ([`ReplyCache`]). `Forward` keeps the same message_id on every hop, so this also
//!   suppresses duplicate forwards; the log's `repeat` column is the duplicate count.
//!   A handler that crashes fails that one call; a retry with the same ID runs it again.
//! * **Silence is not an error.** An outgoing call waits at most the contact timeout;
//!   no answer, or nobody listening, is [`CallResult::Silent`], distinct from a refusal
//!   (which is a normal reply, e.g. `REFUSED_BUSY`), so P1's fallback can tell them apart.
//! * **Subscriptions** cover only the two parties: the owner keeps who subscribed to which
//!   resource, pushes `Update`s, and drops a subscriber after a few failed pushes in a row.
//! * **Zone subscriptions** ([`ZoneSubscriptions`]): a peer subscribes to incident updates for
//!   one or more zones (`SubscribeZones` / `UnsubscribeZones`); `PeerNode::push_incident` sends
//!   an incident summary to that zone's subscribers as an `INCIDENT_SUMMARY` forward, which
//!   P6's dissemination passes on under the hop limit. Same drop rule as above.
//! * **Every call is logged** with its latency, on both sides ([`PeerLog`]): the proof that the
//!   cloud is off the path is that every row's address is a client listener.
//! * **Client fault injection** ([`PeerNode::disconnect_for`], `kill`, `rejoin`, `set_delay`),
//!   so the demo can take any client offline and create a conflicting claim. The same
//!   [`FaultSwitch`] is shared with P1's middleware, so a disconnected client also stops
//!   reaching the cloud.
//!
//! The contact timeout, the reply memory and the push limit come from the cluster file's
//! `[peer]` table (`common::config::PeerSettings`; defaults 1 s, 120 s and 2).
//!
//! Works the same whether a process hosts one client or hundreds (Contract decision 5):
//! each logical client is one [`PeerNode`] with its own port; they can share one [`PeerLog`].

mod caller;
mod dedup;
mod faults;
mod handler;
mod log;
mod node;
mod seeded;
mod server;
mod subscriptions;
mod zones;

#[cfg(test)]
mod retry_tests;
#[cfg(test)]
mod seeded_tests;
#[cfg(test)]
mod review_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod zone_tests;

pub use caller::{CallResult, PeerCaller, ResourceOutcome, new_message_id};
pub use dedup::{ReplyCache, WorkFailed};
pub use faults::FaultSwitch;
pub use handler::{PeerHandler, StandInHandler};
pub use log::{ATTEMPT_MEMORY, AttemptCounter, FLUSH_EVERY, FLUSH_EVERY_ROWS, PeerLog, PeerLogRow};
pub use node::{PeerConfig, PeerNode};
pub use seeded::{FaultKind, SeededFaults};
pub use subscriptions::{EndpointResolver, PushReport, StaticResolver, Subscriptions};
pub use zones::{GRID, MyZoneSubscriptions, ZoneKey, ZoneSubscriptions, check_zones, zone_key, zone_of};
