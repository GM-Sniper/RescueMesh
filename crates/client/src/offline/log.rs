//! The local log of what a client did while disconnected (P3, Phase 2).
//!
//! While disconnected, a client cannot ask anyone, so whatever it does with a lease is a guess
//! about the current state: each entry is labelled **speculative**. On reconnect, after the notes,
//! `reconnect.rs` decides for each entry: kept, dropped, or IN_RECONCILIATION.
//!
//! * Retention: at most `capacity` entries waiting (default 50); past that the oldest is dropped.
//! * Decided entries move to a short history (also `capacity` long) for the log and the panel.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Instant;

use super::held::HeldLease;
use super::reconnect::Verdict;

/// What the client did with a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    /// Acted on the lease (for example sent the ambulance to an incident).
    Used,
    /// Stopped using it early. The owner still has to be told (a Release).
    Released,
}

/// One action taken while disconnected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggedAction {
    /// Order in the log: a higher seq is newer.
    pub seq: u64,
    /// The client's clock (unix ms) when it acted.
    pub at_ms: u64,
    pub kind: ActionKind,
    pub owner: u32,
    pub resource_id: u64,
    pub lease_id: String,
    /// The lease version the client believed it held.
    pub version: u64,
    /// When the lease's local timer ended (or ends), as known when the client acted.
    pub lease_until: Instant,
    /// Free text for the log and the panel, e.g. "sent to incident 42".
    pub what: String,
    /// Always true here: done without being able to check with the owner.
    pub speculative: bool,
}

struct Inner {
    next_seq: u64,
    pending: VecDeque<LoggedAction>,
    history: VecDeque<(LoggedAction, Verdict)>,
    dropped_when_full: u64,
}

// FLAG(P6 Habiba): `history()` holds every decided offline action with its verdict (kept,
// dropped, IN_RECONCILIATION) for the demo panel. The CSV for the metrics is `csv.rs`.
pub struct OfflineLog {
    capacity: usize,
    inner: Mutex<Inner>,
}

impl OfflineLog {
    pub fn new(capacity: usize) -> Self {
        OfflineLog {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner {
                next_seq: 1,
                pending: VecDeque::new(),
                history: VecDeque::new(),
                dropped_when_full: 0,
            }),
        }
    }

    /// Adds a speculative entry about `lease`. Past the capacity, the oldest entry is dropped.
    pub fn record(&self, kind: ActionKind, lease: &HeldLease, what: &str, at_ms: u64) -> LoggedAction {
        let mut inner = self.inner.lock().unwrap();
        let action = LoggedAction {
            seq: inner.next_seq,
            at_ms,
            kind,
            owner: lease.owner,
            resource_id: lease.resource_id,
            lease_id: lease.lease_id.clone(),
            version: lease.version,
            lease_until: lease.until,
            what: what.to_string(),
            speculative: true,
        };
        inner.next_seq += 1;
        if inner.pending.len() >= self.capacity {
            inner.pending.pop_front();
            inner.dropped_when_full += 1;
        }
        inner.pending.push_back(action.clone());
        action
    }

    /// The entries not decided yet, oldest first.
    pub fn pending(&self) -> Vec<LoggedAction> {
        self.inner.lock().unwrap().pending.iter().cloned().collect()
    }

    /// How many entries were dropped because the log was full.
    pub fn dropped_when_full(&self) -> u64 {
        self.inner.lock().unwrap().dropped_when_full
    }

    /// Decided entries with their verdict, oldest first.
    pub fn history(&self) -> Vec<(LoggedAction, Verdict)> {
        self.inner.lock().unwrap().history.iter().cloned().collect()
    }

    /// Records the reconnect check's verdicts. An entry still pending (owner silent) stays in
    /// the log; every other one moves to the history. Entries added meanwhile are untouched.
    pub(crate) fn settle(&self, decided: &[(LoggedAction, Verdict)]) {
        let mut inner = self.inner.lock().unwrap();
        for (action, verdict) in decided {
            if *verdict == Verdict::StillPending {
                continue;
            }
            inner.pending.retain(|a| a.seq != action.seq);
            if inner.history.len() >= self.capacity {
                inner.history.pop_front();
            }
            inner.history.push_back((action.clone(), verdict.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn copy(id: &str) -> HeldLease {
        HeldLease { lease_id: id.into(), owner: 7, resource_id: 5, version: 1, until: Instant::now() }
    }

    #[test]
    fn entries_are_speculative_and_numbered_in_order() {
        let log = OfflineLog::new(50);
        let a = log.record(ActionKind::Used, &copy("L1"), "sent to incident 42", 1_000);
        let b = log.record(ActionKind::Released, &copy("L1"), "done", 2_000);
        assert!(a.speculative && b.speculative);
        assert!(b.seq > a.seq);
        assert_eq!((a.owner, a.resource_id, a.version), (7, 5, 1));
        assert_eq!(log.pending(), vec![a, b]);
    }

    #[test]
    fn past_the_capacity_the_oldest_entry_is_dropped() {
        let log = OfflineLog::new(3);
        for i in 0..5 {
            log.record(ActionKind::Used, &copy(&format!("L{i}")), "", i);
        }
        let left: Vec<String> = log.pending().into_iter().map(|a| a.lease_id).collect();
        assert_eq!(left, vec!["L2", "L3", "L4"]);
        assert_eq!(log.dropped_when_full(), 2);
    }

    #[test]
    fn settle_moves_decided_entries_and_keeps_pending_ones() {
        let log = OfflineLog::new(50);
        let a = log.record(ActionKind::Used, &copy("L1"), "", 1);
        let b = log.record(ActionKind::Used, &copy("L2"), "", 2);
        log.settle(&[(a.clone(), Verdict::Kept), (b.clone(), Verdict::StillPending)]);
        let late = log.record(ActionKind::Used, &copy("L3"), "", 3);
        assert_eq!(log.pending(), vec![b, late]);
        assert_eq!(log.history(), vec![(a, Verdict::Kept)]);
    }
}
