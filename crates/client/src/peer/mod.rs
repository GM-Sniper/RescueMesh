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
//!   ([`ReplyCache`]). Replies are kept for 120 s (the Contract's seen-message memory).
//!   `Forward` keeps the same message_id on every hop, so this also suppresses duplicate
//!   forwards; the log's `repeat` column is the duplicate count.
//! * **Every call is logged** with its latency, on both sides ([`PeerLog`]).
//! * **Client fault injection** ([`FaultSwitch`]): disconnect, delay.
//!
//! PR 1 holds these building blocks; the listener, the outgoing calls and the subscriptions
//! build on them (PR 2), then the per-client fault commands (PR 3).

mod dedup;
mod faults;
mod handler;
mod log;

pub use dedup::ReplyCache;
pub use faults::FaultSwitch;
pub use handler::{PeerHandler, StandInHandler};
pub use log::{PeerLog, PeerLogRow};

use std::time::Duration;

/// How long a caller waits for a peer before treating it as silent (Contract default).
pub const CONTACT_TIMEOUT: Duration = Duration::from_millis(1_000);

/// How long a reply is kept for a repeated message_id (Contract: seen-message memory).
pub const REPLY_MEMORY: Duration = Duration::from_millis(120_000);

/// Failed pushes in a row before a subscriber is dropped (Contract default).
pub const MAX_FAILED_PUSHES: u32 = 2;
