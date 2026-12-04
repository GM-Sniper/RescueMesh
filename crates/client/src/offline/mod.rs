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
//! | CSV log | `csv.rs` | one row per offline event, for the evidence and P6's metrics |
//!
//! [`Offline`] ties them together. The policy, for the report: `docs/p3-offline-policy.md`.
//!
//! Comments marked `FLAG(<person>)` are places where another piece has to plug in or decide.

mod csv;
mod held;
mod inbox;
mod log;
mod notes;
mod reconnect;

pub use csv::{CsvRow, OfflineCsv};
pub use held::{HeldLease, HeldLeases, NotUsable};
pub use inbox::{HandledNote, Inbox, NoOwner, NoteOutcome, OwnerInbox, UpdateSink};
pub use log::{ActionKind, LoggedAction, OfflineLog};
pub use notes::{need_note, return_note};
pub use reconnect::{LeaseChecker, OwnerView, ReconnectReport, Verdict, decide, obsolete_reason, reconnect_check};

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
    /// (lease_id, sender) of the RETURN_RESOURCE notes handled lately, so a conflict can say
    /// whether the owner took the lease back.
    taken_back: Mutex<HashMap<(String, u32), Instant>>,
    csv: OnceLock<Arc<OfflineCsv>>,
}

impl Offline {
    /// `faults` is the client's switch (P5), so the log knows when the client is disconnected.
    /// `owner` is P2's owner logic (or [`NoOwner`] until it lands).
    pub fn new(me: u32, settings: OfflineSettings, faults: Arc<FaultSwitch>, owner: Arc<dyn OwnerInbox>) -> Self {
        let held = Arc::new(HeldLeases::new());
        let inbox = Inbox::new(me, held.clone(), owner, Duration::from_millis(settings.seen_note_memory_ms));
        let log = Arc::new(OfflineLog::new(settings.log_capacity));
        let taken_back = Mutex::new(HashMap::new());
        Offline { me, settings, faults, held, log, inbox, taken_back, csv: OnceLock::new() }
    }

    // FLAG(P1 Ramy): open this at client start next to your peer-call log, for example
    // `OfflineCsv::open("logs/offline-<client_id>.csv", run_id)` (one file per process is fine:
    // rows carry the client_id), and call this before the first Register.
    // FLAG(P6 Habiba): the columns and what each metric reads are in `csv.rs`.
    /// Writes this client's offline events to `csv` from now on. Only the first call counts.
    pub fn set_csv(&self, csv: Arc<OfflineCsv>) {
        let _ = self.csv.set(csv);
    }

    // FLAG(P1 Ramy, P6 Habiba): pass the client's `Dissemination` here (`diss.clone()`), so a
    // PENDING_UPDATE note's update reaches it as if it had arrived by Forward (#80).
    /// Where PENDING_UPDATE notes go. Until this is called they are ignored. Only the first call counts.
    pub fn set_update_sink(&self, sink: Arc<dyn UpdateSink>) {
        self.inbox.set_update_sink(sink);
    }

    fn record(&self, row: CsvRow) {
        if let Some(csv) = self.csv.get() {
            csv.record(row);
        }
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
        let action = self.log.record(ActionKind::Used, &copy, what, now_ms());
        self.record(CsvRow::logged_offline(self.me, &action));
        Ok(Some(action))
    }

    // FLAG(P1 Ramy): call this when the client is done with a resource. If connected, send the
    // Release to the owner right after; if disconnected, the reconnect check says whether to send it.
    /// The client stops using a lease early: the copy is dropped. While disconnected the Release
    /// is logged, and the reconnect check returns it in `releases_to_send` if it is still needed.
    pub fn stop_using(&self, lease_id: &str) -> Option<HeldLease> {
        let copy = self.held.drop_lease(lease_id)?;
        if self.faults.is_disconnected() {
            let action = self.log.record(ActionKind::Released, &copy, "stopped using", now_ms());
            self.record(CsvRow::logged_offline(self.me, &action));
        }
        Some(copy)
    }

    /// Marks a TTL release before reconnect can begin checking leases.
    pub fn prepare_incident_release(&self, lease_id: &str) -> Option<HeldLease> {
        let copy = self.held.get(lease_id)?;
        let action = self.log.record_terminal_release(&copy, "incident TTL expired", now_ms());
        if self.faults.is_disconnected() {
            self.record(CsvRow::logged_offline(self.me, &action));
        }
        Some(copy)
    }

    /// Drops a TTL-expired held copy exactly once.
    pub fn expire_incident_lease(&self, lease_id: &str) -> Option<HeldLease> {
        self.held.drop_lease(lease_id)
    }

    /// Settles a TTL marker only after the owner has acknowledged Release.
    pub fn complete_incident_release(&self, lease_id: &str) {
        let decisions: Vec<_> = self
            .log
            .pending()
            .into_iter()
            .filter(|action| action.terminal && action.lease_id == lease_id)
            .map(|action| (action, Verdict::Kept))
            .collect();
        self.log.settle(&decisions);
    }

    // FLAG(P1 Ramy): pass this `Offline` (as `Arc<dyn NoteHandler>`) to `Presence::new`, so the
    // notes are handled before `register` returns. Then call this right after every successful
    // Register (start and reconnect) and let nothing else run until it returns. In
    // `spawn_reconnect_watch` the callback is synchronous, so spawn it there.
    /// After a Register (whose notes are already handled): check the lease versions with the
    /// owners and decide each action in the offline log (Contract: notes first, then the check).
    pub async fn after_register(&self, checker: Arc<dyn LeaseChecker>) -> ReconnectReport {
        self.record(CsvRow::reconnected(self.me));
        let taken_back: HashSet<(String, u32)> = self.taken_back.lock().unwrap().keys().cloned().collect();
        let obsolete_after_ms = self.settings.obsolete_after_ms;
        let report =
            reconnect_check(self.me, &self.log, &self.held, checker, &taken_back, obsolete_after_ms, now_ms()).await;
        for (lease_id, why) in &report.copies_dropped {
            self.record(CsvRow::copy_dropped(self.me, lease_id, why));
        }
        for (action, verdict) in &report.decided {
            self.record(CsvRow::decided(self.me, action, verdict));
        }
        report
    }
}

/// P1's delivery hands each note here, once, oldest first, before the client goes back to work;
/// it acks the note after this returns.
#[tonic::async_trait]
impl NoteHandler for Offline {
    async fn handle(&self, note: pb::Note) {
        let (lease_id, resource_id) = (note.lease_id.clone(), note.resource_id);
        if note.to == self.me && note.kind == pb::NoteKind::ReturnResource as i32 {
            // Kept as long as an action can still be decided (then it is obsolete anyway).
            let keep = Duration::from_millis(self.settings.obsolete_after_ms);
            let now = Instant::now();
            let mut taken_back = self.taken_back.lock().unwrap();
            taken_back.retain(|_, at| now.duration_since(*at) <= keep);
            taken_back.insert((lease_id.clone(), note.from), now);
        }
        let done = self.inbox.handle(note).await;
        self.record(CsvRow::note_delivered(self.me, &lease_id, resource_id, &done));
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
        let csv = Arc::new(OfflineCsv::in_memory());
        off.set_csv(csv.clone());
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
        let rows: Vec<(&str, &str)> = csv.rows().iter().map(|r| (r.event, r.kind)).collect();
        assert_eq!(
            rows,
            vec![("logged_offline", "USED"), ("logged_offline", "RELEASED")],
            "only the actions taken while disconnected are in the CSV"
        );
    }

    #[test]
    fn ttl_expiry_drops_a_lease_once_and_queues_a_terminal_release_offline() {
        let faults = Arc::new(FaultSwitch::new());
        let off = offline(&faults);
        off.held().on_grant(OWNER, &lease("L1"));
        off.held().on_grant(OWNER, &lease("L2"));
        faults.disconnect();

        assert!(off.prepare_incident_release("L1").is_some());
        assert!(off.expire_incident_lease("L1").is_some());
        assert!(off.expire_incident_lease("L1").is_none());
        assert!(off.held().get("L2").is_some(), "a different incident's lease is untouched");
        let pending = off.log().pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].lease_id, "L1");
        assert_eq!(pending[0].kind, ActionKind::Released);
        assert!(pending[0].terminal);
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
        let csv = Arc::new(OfflineCsv::in_memory());
        off.set_csv(csv.clone());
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

        // The CSV tells the same story, in order, and says the owner took the lease back.
        let rows = csv.rows();
        let story: Vec<(&str, &str)> = rows.iter().map(|r| (r.event, r.verdict)).collect();
        assert_eq!(
            story,
            vec![("logged_offline", ""), ("note_delivered", ""), ("reconnected", ""), ("decided", "IN_RECONCILIATION")]
        );
        assert!(rows[0].detail.starts_with("speculative; lease L1 v1"));
        assert!(rows[3].detail.starts_with("taken_back; lease L1 v1"));
        assert_eq!(rows[3].item_id, rows[0].item_id, "the verdict points back at the action");
        assert_eq!((rows[1].item_id.as_str(), rows[1].peer_client), (back.note_id.as_str(), Some(OWNER)));

        // P1 acks the handled note on the nodes (in the background, after the handler returned).
        for _ in 0..50 {
            if nodes.iter().all(|n| n.acked().contains(&back.note_id)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the note was not acked on every node");
    }

    /// A lease that just ended while offline, and a return note from someone who is not its
    /// owner: both are conflicts, and neither is labelled as taken back.
    #[tokio::test]
    async fn a_lease_that_ended_is_not_labelled_taken_back() {
        let faults = Arc::new(FaultSwitch::new());
        let off = offline(&faults);
        off.held().on_grant(OWNER, &pb::Lease { duration_ms: 100, resource_id: 6, ..lease("short") });
        off.held().on_grant(OWNER, &lease("long"));
        faults.disconnect();
        off.use_lease("short", "").unwrap();
        off.use_lease("long", "").unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        faults.reconnect();
        NoteHandler::handle(off.as_ref(), return_note(30_003, ME, 5, "long")).await;

        let checker = FakeChecker::with(&[("short", OwnerView::Gone), ("long", OwnerView::Gone)]);
        let report = off.after_register(checker).await;
        let why: Vec<String> = report.decided.iter().map(|(_, v)| v.to_string()).collect();
        assert!(why[0].starts_with("IN_RECONCILIATION (lease_ended:"), "{why:?}");
        assert!(why[1].starts_with("IN_RECONCILIATION (stale_version:"), "{why:?}");
    }
}
