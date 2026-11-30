//! Notes mailbox and offline behaviour (owner: P3, Phase 2).
//!
//! A note is how a client talks to someone who is offline: "I need your resource"
//! (NEED_RESOURCE) or "give it back" (RETURN_RESOURCE). Notes are about the current state, not
//! history: an old note is dropped, never replayed. The cloud side of the note rules is in the
//! directory (P1's rules, P4's storage). This module is the client side:
//!
//! | Piece | File | What it does |
//! |---|---|---|
//! | Mailbox | `mailbox.rs` | LeaveNote and AckNotes, to all three nodes with one request_id |
//! | Held leases | `held.rs` | the borrower's copy of each lease and its local timer |
//! | Inbox | `inbox.rs` | handles the notes in the Register reply, before anything else |
//! | Offline log | `log.rs` | what the client did while disconnected, each entry speculative |
//! | Reconnect check | `reconnect.rs` | each logged action: kept, dropped or IN_RECONCILIATION |
//!
//! [`Offline`] ties them together. The policy, for the report: `docs/p3-offline-policy.md`.
//!
//! Comments marked `FLAG(<person>)` are places where another piece has to plug in or decide.

mod held;
mod inbox;
mod log;
mod mailbox;
mod reconnect;
#[cfg(test)]
mod test_cloud;

pub use held::{HeldLease, HeldLeases, NotUsable};
pub use inbox::{HandledNote, Inbox, InboxReport, NoOwner, NoteOutcome, OwnerInbox};
pub use log::{ActionKind, LoggedAction, OfflineLog};
pub use mailbox::{Mailbox, Sent};
pub use reconnect::{LeaseChecker, OwnerView, ReconnectReport, Verdict, decide, obsolete_reason, reconnect_check};

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::pb;

use crate::peer::FaultSwitch;

// FLAG(P1 Ramy): these are defaults in code, not in the cluster file, because three open
// branches edit common/config.rs right now. Once Phase2/P1-Tasks is merged, P3 moves them into
// the config (an [offline] table) and builds `OfflineSettings` from it.
/// The numbers of the offline policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfflineSettings {
    /// Most actions the offline log keeps; past this the oldest is dropped. Default 50.
    pub log_capacity: usize,
    /// A logged action older than this is obsolete and dropped on reconnect. Default 120 s.
    pub obsolete_after_ms: u64,
    /// How long a handled note_id is remembered, so a note delivered again by another node is
    /// handled once. Default 120 s, the note lifetime (after that the note cannot come back).
    pub seen_note_memory_ms: u64,
}

impl Default for OfflineSettings {
    fn default() -> Self {
        OfflineSettings { log_capacity: 50, obsolete_after_ms: 120_000, seen_note_memory_ms: 120_000 }
    }
}

/// What happened after a Register: the notes first, then the lease check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AfterRegister {
    pub notes: InboxReport,
    /// The AckNotes for the handled notes; None if there was nothing to ack.
    pub acked: Option<Sent>,
    pub check: ReconnectReport,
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

    // FLAG(P1 Ramy): call this after every successful Register (start, reconnect), with the notes
    // from the reply, and let nothing else run until it returns (Contract: notes first). With
    // `spawn_reconnect_watch`, the `on_registered` callback is synchronous, so spawn this there
    // and hold the client's other actions until it finishes.
    /// After a Register: handle the notes and ack them, then check the lease versions with the
    /// owners and decide each action in the offline log. In that order.
    pub async fn on_registered(
        &self,
        notes: Vec<pb::Note>,
        mailbox: &Mailbox,
        checker: Arc<dyn LeaseChecker>,
    ) -> AfterRegister {
        let notes = self.inbox.handle(notes).await;
        let acked = if notes.ack.is_empty() {
            None
        } else {
            Some(mailbox.ack_notes(&Mailbox::new_request_id(), &notes.ack).await)
        };
        let check = reconnect_check(self.me, &self.log, &self.held, checker, self.settings.obsolete_after_ms, now_ms()).await;
        AfterRegister { notes, acked, check }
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

    const ME: u32 = 10001;
    const OWNER: u32 = 20002;

    fn lease(id: &str) -> pb::Lease {
        pb::Lease { lease_id: id.into(), resource_id: 5, version: 1, duration_ms: 10_000 }
    }

    fn offline(faults: &Arc<FaultSwitch>) -> Offline {
        Offline::new(ME, OfflineSettings::default(), faults.clone(), Arc::new(NoOwner))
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

    /// The unplugged-cable case: the client keeps using a lease while disconnected; meanwhile the
    /// owner wants it back and leaves a note. On reconnect the note is handled first (the copy is
    /// dropped and the note acked), then the check finds the owner no longer holds the lease for
    /// it, so the offline action is IN_RECONCILIATION instead of silently accepted.
    #[tokio::test]
    async fn on_reconnect_notes_come_first_then_the_check() {
        let (a1, n1) = test_cloud::start().await;
        let (a2, n2) = test_cloud::start().await;
        let faults = Arc::new(FaultSwitch::new());
        let mailbox = Mailbox::new(ME, &[(1, &a1), (2, &a2)], Duration::from_millis(300), faults.clone()).unwrap();
        let off = offline(&faults);
        off.held().on_grant(OWNER, &lease("L1"));

        faults.disconnect();
        off.use_lease("L1", "sent to incident 42").unwrap();
        faults.reconnect();

        let note = pb::Note {
            note_id: "n1".into(),
            to: ME,
            from: OWNER,
            kind: pb::NoteKind::ReturnResource as i32,
            resource_id: 5,
            lease_id: "L1".into(),
            ..Default::default()
        };
        let checker = FakeChecker::with(&[("L1", OwnerView::Gone)]);
        let after = off.on_registered(vec![note], &mailbox, checker.clone()).await;

        assert_eq!(after.notes.handled[0].outcome, NoteOutcome::LeaseDropped { lease_id: "L1".into() });
        assert_eq!(after.acked, Some(Sent::Ok { by: vec![1, 2] }));
        for node in [&n1, &n2] {
            assert_eq!(node.acks.lock().unwrap()[0].note_ids, vec!["n1".to_string()]);
        }
        // The check still asked about the lease the client acted on, after the note dropped the copy.
        assert_eq!(checker.asked.lock().unwrap().clone(), vec![(OWNER, "L1".to_string(), 1)]);
        assert!(matches!(after.check.decided[0].1, Verdict::InReconciliation(_)));
        assert!(off.log().pending().is_empty());
    }

    #[tokio::test]
    async fn nothing_to_ack_sends_nothing() {
        let (a1, n1) = test_cloud::start().await;
        let faults = Arc::new(FaultSwitch::new());
        let mailbox = Mailbox::new(ME, &[(1, &a1)], Duration::from_millis(300), faults.clone()).unwrap();
        let after = offline(&faults).on_registered(vec![], &mailbox, FakeChecker::with(&[])).await;
        assert_eq!(after.acked, None);
        assert!(n1.acks.lock().unwrap().is_empty());
    }
}
