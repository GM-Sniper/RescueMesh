//! What notes mean, and offline behaviour (owner: P3, Phase 2).
//!
//! A note is how a client talks to someone who is offline: "I need your resource"
//! (NEED_RESOURCE) or "give it back" (RETURN_RESOURCE). Notes are about the current state, not
//! history: an old note is dropped, never replayed.
//!
//! Split with P1: **delivery is P1's** (`presence.rs`: LeaveNote to all three nodes, notes from
//! the Register reply, duplicates filtered, acks), with the cloud-side rules in P1's
//! `directory.rs` and P4's storage. **Meaning is P3's**, here:
//!
//! | Piece | File | What it does |
//! |---|---|---|
//! | Notes | `notes.rs` | builds the two kinds of note |
//! | Held leases | `held.rs` | the borrower's copy of each lease and its local timer |
//! | Inbox | `inbox.rs` | what each delivered note means (P1's `NoteHandler`) |
//! | Offline log | `log.rs` | what the client did while disconnected, each entry speculative |
//! | Reconnect check | `reconnect.rs` | each logged action: kept, dropped or IN_RECONCILIATION |
//!
//! [`Offline`] ties them together. The policy, for the report: `docs/p3-offline-policy.md`.
//!
//! Comments marked `FLAG(<person>)` are places where another piece has to plug in or decide.

mod held;
mod inbox;
mod log;
mod notes;
mod reconnect;

pub use held::{HeldLease, HeldLeases, NotUsable};
pub use inbox::{HandledNote, Inbox, NoOwner, NoteOutcome, OwnerInbox};
pub use log::{ActionKind, LoggedAction, OfflineLog};
pub use notes::{need_note, return_note};
pub use reconnect::{LeaseChecker, OwnerView, ReconnectReport, Verdict, decide, obsolete_reason, reconnect_check};

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::pb;

use crate::peer::FaultSwitch;
use crate::presence::NoteHandler;

// FLAG(P1 Ramy): these are defaults in code, not in the cluster file, while the open P4 branches
// still edit common/config.rs. Once those are merged, P3 moves them into the config (an
// [offline] table) and builds `OfflineSettings` from it.
/// The numbers of the offline policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfflineSettings {
    /// Most actions the offline log keeps; past this the oldest is dropped. Default 50.
    pub log_capacity: usize,
    /// A logged action older than this is obsolete and dropped on reconnect. Default 120 s.
    pub obsolete_after_ms: u64,
    /// How long a handled note_id is remembered, so a note delivered twice is handled once.
    /// Default 120 s, the note lifetime (after that the note cannot come back).
    pub seen_note_memory_ms: u64,
}

impl Default for OfflineSettings {
    fn default() -> Self {
        OfflineSettings { log_capacity: 50, obsolete_after_ms: 120_000, seen_note_memory_ms: 120_000 }
    }
}

/// One client's offline behaviour.
pub struct Offline {
    me: u32,
    settings: OfflineSettings,
    faults: Arc<FaultSwitch>,
    held: Arc<HeldLeases>,
    log: Arc<OfflineLog>,
    inbox: Inbox,
}

impl Offline {
    /// `faults` is the client's switch (P5), so the log knows when the client is disconnected.
    /// `owner` is P2's owner logic (or [`NoOwner`] until it lands).
    pub fn new(me: u32, settings: OfflineSettings, faults: Arc<FaultSwitch>, owner: Arc<dyn OwnerInbox>) -> Self {
        let held = Arc::new(HeldLeases::new());
        let inbox = Inbox::new(me, held.clone(), owner, Duration::from_millis(settings.seen_note_memory_ms));
        Offline { me, settings, faults, held, log: Arc::new(OfflineLog::new(settings.log_capacity)), inbox }
    }

    /// The lease copies (the middleware records grants and renewals here).
    pub fn held(&self) -> &Arc<HeldLeases> {
        &self.held
    }

    pub fn log(&self) -> &Arc<OfflineLog> {
        &self.log
    }

    // FLAG(P1 Ramy): call this before the client acts on a lease (for example sends the resource
    // to an incident). It refuses once the local timer ended, online or not.
    /// The client acts on a lease. Borrower rule: refused once the lease is not held or its local
    /// timer ended. While disconnected, the action is logged as speculative and returned.
    pub fn use_lease(&self, lease_id: &str, what: &str) -> Result<Option<LoggedAction>, NotUsable> {
        let copy = self.held.check_use(lease_id)?;
        if !self.faults.is_disconnected() {
            return Ok(None);
        }
        Ok(Some(self.log.record(ActionKind::Used, &copy, what, now_ms())))
    }

    // FLAG(P1 Ramy): call this when the client is done with a resource. If connected, send the
    // Release to the owner right after; if disconnected, the reconnect check says whether to send it.
    /// The client stops using a lease early: the copy is dropped. While disconnected the Release
    /// is logged, and the reconnect check returns it in `releases_to_send` if it is still needed.
    pub fn stop_using(&self, lease_id: &str) -> Option<HeldLease> {
        let copy = self.held.drop_lease(lease_id)?;
        if self.faults.is_disconnected() {
            self.log.record(ActionKind::Released, &copy, "stopped using", now_ms());
        }
        Some(copy)
    }

    // FLAG(P1 Ramy): pass this `Offline` (as `Arc<dyn NoteHandler>`) to `Presence::new`, so the
    // notes are handled before `register` returns. Then call this right after every successful
    // Register (start and reconnect) and let nothing else run until it returns. In
    // `spawn_reconnect_watch` the callback is synchronous, so spawn it there.
    /// After a Register (whose notes are already handled): check the lease versions with the
    /// owners and decide each action in the offline log (Contract: notes first, then the check).
    pub async fn after_register(&self, checker: Arc<dyn LeaseChecker>) -> ReconnectReport {
        reconnect_check(self.me, &self.log, &self.held, checker, self.settings.obsolete_after_ms, now_ms()).await
    }
}

/// P1's delivery hands each note here, once, oldest first, before the client goes back to work;
/// it acks the note after this returns.
#[tonic::async_trait]
impl NoteHandler for Offline {
    async fn handle(&self, note: pb::Note) {
        self.inbox.handle(note).await;
    }
}

/// The client's clock in unix ms.
pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::reconnect::tests::FakeChecker;
    use super::*;
    use crate::presence::tests::{FakeState, Mode, start_with};

    const ME: u32 = 10_001; // the client ID of P1's test Presence
    const OWNER: u32 = 20_002;

    fn lease(id: &str) -> pb::Lease {
        pb::Lease { lease_id: id.into(), resource_id: 5, version: 1, duration_ms: 10_000 }
    }

    fn offline(faults: &Arc<FaultSwitch>) -> Arc<Offline> {
        Arc::new(Offline::new(ME, OfflineSettings::default(), faults.clone(), Arc::new(NoOwner)))
    }

    #[test]
    fn actions_are_logged_only_while_disconnected() {
        let faults = Arc::new(FaultSwitch::new());
        let off = offline(&faults);
        off.held().on_grant(OWNER, &lease("L1"));
        assert_eq!(off.use_lease("L1", "online"), Ok(None));
        faults.disconnect();
        let logged = off.use_lease("L1", "sent to incident 42").unwrap().unwrap();
        assert!(logged.speculative);
        assert_eq!(off.use_lease("nope", ""), Err(NotUsable::NotHeld));
        assert!(off.stop_using("L1").is_some());
        let kinds: Vec<ActionKind> = off.log().pending().iter().map(|a| a.kind).collect();
        assert_eq!(kinds, vec![ActionKind::Used, ActionKind::Released]);
        assert_eq!(off.use_lease("L1", ""), Err(NotUsable::NotHeld), "given back: no longer usable");
    }

    /// The unplugged-cable case, through P1's real Register path. The client keeps using a lease
    /// while disconnected; meanwhile the owner wants it back and leaves a note. On reconnect,
    /// Register hands the note to `Offline` (the copy is dropped) and P1 acks it on every node;
    /// then `after_register` finds the owner no longer holds the lease for this client, so the
    /// offline action is IN_RECONCILIATION instead of silently accepted.
    #[tokio::test]
    async fn on_reconnect_notes_come_first_then_the_check() {
        let back = return_note(OWNER, ME, 5, "L1");
        let nodes: Vec<Arc<FakeState>> =
            (0..3).map(|_| Arc::new(FakeState::new(Mode::Ok).with_these_notes(vec![back.clone()]))).collect();
        let faults = Arc::new(FaultSwitch::new());
        let off = offline(&faults);
        let presence = start_with(&nodes, off.clone(), faults.clone()).await;
        off.held().on_grant(OWNER, &lease("L1"));

        faults.disconnect();
        off.use_lease("L1", "sent to incident 42").unwrap();
        faults.reconnect();

        let registered = presence.register().await.unwrap();
        assert_eq!(registered.notes.len(), 1, "handled once, though all three nodes had it");
        assert!(off.held().get("L1").is_none(), "the note was handled before register returned");

        let checker = FakeChecker::with(&[("L1", OwnerView::Gone)]);
        let report = off.after_register(checker.clone()).await;
        // The check still asked about the lease the client acted on, after the note dropped the copy.
        assert_eq!(checker.asked.lock().unwrap().clone(), vec![(OWNER, "L1".to_string(), 1)]);
        assert!(matches!(report.decided[0].1, Verdict::InReconciliation(_)));
        assert!(off.log().pending().is_empty());

        // P1 acks the handled note on the nodes (in the background, after the handler returned).
        for _ in 0..50 {
            if nodes.iter().all(|n| n.acked().contains(&back.note_id)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the note was not acked on every node");
    }
}
