//! The reconnect check (P3, Phase 2): after the notes, the client asks each owner about its
//! leases and decides each action in the offline log (Contract, borrower rule: "When it
//! reconnects it processes its notes first, then checks its lease versions with the owner").
//!
//! The owner's answer is the truth. For each logged action:
//!
//! | Situation | Verdict |
//! |---|---|
//! | older than `obsolete_after_ms` (default 120 s) | DROPPED, obsolete |
//! | a later action on the same resource is about a newer lease (other lease_id or higher version) | DROPPED, replaced by a newer state |
//! | owner silent | still PENDING: stays in the log and speculative, checked at the next reconnect |
//! | Used, owner holds the lease at the same version | KEPT |
//! | Used, owner holds another version or no longer holds it | IN_RECONCILIATION (the client acted on a lease it no longer had) |
//! | Released, owner holds the lease at the same version | KEPT: the middleware sends the Release now |
//! | Released, owner no longer holds it | DROPPED: nothing left to give back |
//!
//! Lease copies follow the Contract's STALE rule: a copy the owner no longer holds at that
//! version is dropped. A copy whose local timer ended, with no action logged on it, is dropped
//! without asking (by the borrower rule it is over anyway).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tokio::task::JoinSet;

use super::held::HeldLeases;
use super::log::{ActionKind, LoggedAction, OfflineLog};

/// What the owner says about one lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerView {
    /// The owner holds this lease for this client at `version`.
    Current { version: u64 },
    /// The owner no longer holds it for this client: STALE, expired, revoked, released or unknown.
    Gone,
    /// No answer within the contact timeout. Silence is not an error: decided later.
    Silent,
}

// FLAG(P1 Ramy, P2 Laila): the Contract has no read-only "which version of this lease do you
// hold" call. The middleware implements this trait; the closest call today is Renew with the
// held version (GRANTED = Current with the new version, STALE or REFUSED_UNKNOWN = Gone, no
// answer = Silent), but a Renew also extends the lease. Decide whether to add a check call to
// the Contract or accept that side effect.
/// Asks an owner about one lease. Must answer within the contact timeout (return Silent).
#[tonic::async_trait]
pub trait LeaseChecker: Send + Sync + 'static {
    async fn check(&self, owner: u32, lease_id: &str, version: u64) -> OwnerView;
}

/// The decision for one logged action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The action stands; it is no longer speculative.
    Kept,
    /// The action no longer matters (obsolete, or the owner already moved on).
    Dropped(String),
    /// The client acted on a lease it did not hold any more. Shown in the log and the panel,
    /// never accepted silently.
    InReconciliation(String),
    /// The owner was silent: stays in the log, still speculative.
    StillPending,
}

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Verdict::Kept => write!(f, "KEPT"),
            Verdict::Dropped(why) => write!(f, "DROPPED ({why})"),
            Verdict::InReconciliation(why) => write!(f, "IN_RECONCILIATION ({why})"),
            Verdict::StillPending => write!(f, "PENDING (owner silent)"),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconnectReport {
    /// Every pending action with its verdict, oldest first.
    pub decided: Vec<(LoggedAction, Verdict)>,
    /// Lease copies dropped, with the reason.
    pub copies_dropped: Vec<(String, String)>,
    // FLAG(P1 Ramy): send a Release to the owner for each of these (with its lease_id and version).
    /// Releases made while offline that the owner still has to hear about.
    pub releases_to_send: Vec<LoggedAction>,
}

/// Why `action` is obsolete, if it is: older than `obsolete_after_ms`, or a later action in
/// `all` on the same resource is about a newer lease.
pub fn obsolete_reason(action: &LoggedAction, all: &[LoggedAction], now_ms: u64, obsolete_after_ms: u64) -> Option<String> {
    if now_ms.saturating_sub(action.at_ms) > obsolete_after_ms {
        return Some(format!("obsolete: older than {} s", obsolete_after_ms / 1000));
    }
    let replaced = all.iter().any(|b| {
        b.seq > action.seq
            && b.resource_id == action.resource_id
            && b.owner == action.owner
            && (b.lease_id != action.lease_id || b.version > action.version)
    });
    replaced.then(|| "obsolete: replaced by a newer state of the same resource".to_string())
}

/// The verdict for an action that is not obsolete, given the owner's answer.
pub fn decide(action: &LoggedAction, view: &OwnerView) -> Verdict {
    match (action.kind, view) {
        (_, OwnerView::Silent) => Verdict::StillPending,
        (ActionKind::Used, OwnerView::Current { version }) if *version == action.version => Verdict::Kept,
        (ActionKind::Used, OwnerView::Current { version }) => Verdict::InReconciliation(format!(
            "owner holds version {version}, the client acted on version {}",
            action.version
        )),
        (ActionKind::Used, OwnerView::Gone) => {
            Verdict::InReconciliation("the owner no longer holds this lease for the client".into())
        }
        (ActionKind::Released, OwnerView::Current { version }) if *version == action.version => Verdict::Kept,
        (ActionKind::Released, _) => Verdict::Dropped("the owner already moved on; nothing to release".into()),
    }
}

/// Runs the check: one question per lease (in parallel), then the STALE rule on the copies,
/// then a verdict for every pending action. Updates `held` and `log`.
pub async fn reconnect_check(
    me: u32,
    log: &OfflineLog,
    held: &HeldLeases,
    checker: Arc<dyn LeaseChecker>,
    obsolete_after_ms: u64,
    now_ms: u64,
) -> ReconnectReport {
    let now = Instant::now();
    let pending = log.pending();
    let obsolete: HashMap<u64, String> = pending
        .iter()
        .filter_map(|a| obsolete_reason(a, &pending, now_ms, obsolete_after_ms).map(|why| (a.seq, why)))
        .collect();

    // Which leases to ask about: every copy still worth asking about, and every pending action
    // that is not obsolete. lease_id -> (owner, version).
    let mut report = ReconnectReport::default();
    let mut ask: HashMap<String, (u32, u64)> = HashMap::new();
    for copy in held.all() {
        let acted_on = pending.iter().any(|a| a.lease_id == copy.lease_id);
        if copy.timer_ended(now) && !acted_on {
            held.drop_lease(&copy.lease_id);
            report.copies_dropped.push((copy.lease_id, "local timer ended".into()));
            continue;
        }
        ask.insert(copy.lease_id, (copy.owner, copy.version));
    }
    for a in pending.iter().filter(|a| !obsolete.contains_key(&a.seq)) {
        ask.entry(a.lease_id.clone()).or_insert((a.owner, a.version));
    }

    let mut calls = JoinSet::new();
    for (lease_id, (owner, version)) in ask {
        let checker = checker.clone();
        calls.spawn(async move {
            let view = checker.check(owner, &lease_id, version).await;
            (lease_id, view)
        });
    }
    let mut views: HashMap<String, OwnerView> = HashMap::new();
    while let Some(joined) = calls.join_next().await {
        if let Ok((lease_id, view)) = joined {
            views.insert(lease_id, view);
        } // a panicked check counts as silence: the lease is simply not in `views`
    }

    // STALE rule: drop copies the owner no longer holds at that version.
    for copy in held.all() {
        let why = match views.get(&copy.lease_id) {
            Some(OwnerView::Gone) => Some("the owner no longer holds it".to_string()),
            Some(OwnerView::Current { version }) if *version != copy.version => {
                Some(format!("stale: the owner holds version {version}, the copy is {}", copy.version))
            }
            _ => None,
        };
        if let Some(why) = why {
            held.drop_lease(&copy.lease_id);
            report.copies_dropped.push((copy.lease_id, why));
        }
    }

    for action in pending {
        let verdict = match obsolete.get(&action.seq) {
            Some(why) => Verdict::Dropped(why.clone()),
            None => decide(&action, views.get(&action.lease_id).unwrap_or(&OwnerView::Silent)),
        };
        eprintln!(
            "[offline] client {me}: offline action #{} {:?} on lease {} (resource {}, \"{}\"): {verdict}",
            action.seq, action.kind, action.lease_id, action.resource_id, action.what
        );
        if action.kind == ActionKind::Released && verdict == Verdict::Kept {
            report.releases_to_send.push(action.clone());
        }
        report.decided.push((action, verdict));
    }
    log.settle(&report.decided);
    report
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use common::pb;
    use std::sync::Mutex;

    /// Answers from a fixed table (missing = Silent) and records what it was asked.
    #[derive(Default)]
    pub(crate) struct FakeChecker {
        pub views: Mutex<HashMap<String, OwnerView>>,
        pub asked: Mutex<Vec<(u32, String, u64)>>,
    }

    impl FakeChecker {
        pub(crate) fn with(views: &[(&str, OwnerView)]) -> Arc<Self> {
            let c = FakeChecker::default();
            for (id, v) in views {
                c.views.lock().unwrap().insert(id.to_string(), v.clone());
            }
            Arc::new(c)
        }
    }

    #[tonic::async_trait]
    impl LeaseChecker for FakeChecker {
        async fn check(&self, owner: u32, lease_id: &str, version: u64) -> OwnerView {
            self.asked.lock().unwrap().push((owner, lease_id.to_string(), version));
            self.views.lock().unwrap().get(lease_id).cloned().unwrap_or(OwnerView::Silent)
        }
    }

    fn action(seq: u64, kind: ActionKind, lease_id: &str, version: u64, at_ms: u64) -> LoggedAction {
        LoggedAction {
            seq,
            at_ms,
            kind,
            owner: 7,
            resource_id: 5,
            lease_id: lease_id.into(),
            version,
            what: String::new(),
            speculative: true,
        }
    }

    fn lease(id: &str, version: u64, duration_ms: u64) -> pb::Lease {
        pb::Lease { lease_id: id.into(), resource_id: 5, version, duration_ms }
    }

    #[test]
    fn the_verdict_table() {
        let used = action(1, ActionKind::Used, "L1", 2, 0);
        let released = action(2, ActionKind::Released, "L1", 2, 0);
        assert_eq!(decide(&used, &OwnerView::Silent), Verdict::StillPending);
        assert_eq!(decide(&used, &OwnerView::Current { version: 2 }), Verdict::Kept);
        assert!(matches!(decide(&used, &OwnerView::Current { version: 3 }), Verdict::InReconciliation(_)));
        assert!(matches!(decide(&used, &OwnerView::Gone), Verdict::InReconciliation(_)));
        assert_eq!(decide(&released, &OwnerView::Current { version: 2 }), Verdict::Kept);
        assert!(matches!(decide(&released, &OwnerView::Gone), Verdict::Dropped(_)));
        assert_eq!(decide(&released, &OwnerView::Silent), Verdict::StillPending);
    }

    #[test]
    fn old_or_replaced_actions_are_obsolete() {
        let old = action(1, ActionKind::Used, "L1", 1, 0);
        assert!(obsolete_reason(&old, std::slice::from_ref(&old), 120_001, 120_000).is_some());
        assert!(obsolete_reason(&old, std::slice::from_ref(&old), 120_000, 120_000).is_none());

        // A later action on a newer lease of the same resource replaces it.
        let newer = action(2, ActionKind::Used, "L2", 1, 0);
        assert!(obsolete_reason(&old, &[old.clone(), newer.clone()], 1, 120_000).is_some());
        assert!(obsolete_reason(&newer, &[old.clone(), newer.clone()], 1, 120_000).is_none());

        // Used then Released on the same lease: both still count (a conflict must not be hidden).
        let release = action(3, ActionKind::Released, "L1", 1, 0);
        assert!(obsolete_reason(&old, &[old.clone(), release.clone()], 1, 120_000).is_none());
    }

    #[tokio::test]
    async fn acting_on_a_lease_the_owner_took_back_is_in_reconciliation() {
        let (log, held) = (OfflineLog::new(50), HeldLeases::new());
        held.on_grant(7, &lease("L1", 1, 10_000));
        log.record(ActionKind::Used, &held.get("L1").unwrap(), "sent to incident 42", 1_000);
        let checker = FakeChecker::with(&[("L1", OwnerView::Gone)]);
        let report = reconnect_check(10001, &log, &held, checker, 120_000, 2_000).await;
        assert!(matches!(report.decided[0].1, Verdict::InReconciliation(_)));
        assert!(held.get("L1").is_none(), "the holder drops its copy");
        assert!(log.pending().is_empty());
        assert!(matches!(log.history()[0].1, Verdict::InReconciliation(_)));
    }

    #[tokio::test]
    async fn a_still_valid_lease_is_kept_and_a_release_is_queued_to_send() {
        let (log, held) = (OfflineLog::new(50), HeldLeases::new());
        held.on_grant(7, &lease("L1", 1, 10_000));
        let copy = held.get("L1").unwrap();
        log.record(ActionKind::Used, &copy, "", 1_000);
        log.record(ActionKind::Released, &copy, "", 1_500);
        held.drop_lease("L1"); // stop_using drops the copy when the Release is logged
        let checker = FakeChecker::with(&[("L1", OwnerView::Current { version: 1 })]);
        let report = reconnect_check(10001, &log, &held, checker.clone(), 120_000, 2_000).await;
        assert_eq!(report.decided.iter().map(|d| d.1.clone()).collect::<Vec<_>>(), vec![Verdict::Kept, Verdict::Kept]);
        assert_eq!(report.releases_to_send.len(), 1);
        assert_eq!(checker.asked.lock().unwrap().len(), 1, "one question per lease");
    }

    #[tokio::test]
    async fn a_silent_owner_leaves_the_action_pending_and_the_copy_in_place() {
        let (log, held) = (OfflineLog::new(50), HeldLeases::new());
        held.on_grant(7, &lease("L1", 1, 10_000));
        log.record(ActionKind::Used, &held.get("L1").unwrap(), "", 1_000);
        let report = reconnect_check(10001, &log, &held, FakeChecker::with(&[]), 120_000, 2_000).await;
        assert_eq!(report.decided[0].1, Verdict::StillPending);
        assert_eq!(log.pending().len(), 1, "still in the log, still speculative");
        assert!(held.get("L1").is_some());
    }

    #[tokio::test]
    async fn stale_copies_and_ended_timers_are_dropped() {
        let (log, held) = (OfflineLog::new(50), HeldLeases::new());
        held.on_grant(7, &lease("stale", 1, 10_000));
        held.on_grant(7, &lease("ok", 1, 10_000));
        held.on_grant(7, &lease("ended", 1, 0)); // its timer ends at once
        let checker = FakeChecker::with(&[
            ("stale", OwnerView::Current { version: 2 }),
            ("ok", OwnerView::Current { version: 1 }),
        ]);
        let report = reconnect_check(10001, &log, &held, checker.clone(), 120_000, 0).await;
        let mut dropped: Vec<&str> = report.copies_dropped.iter().map(|(id, _)| id.as_str()).collect();
        dropped.sort();
        assert_eq!(dropped, vec!["ended", "stale"]);
        assert!(held.get("ok").is_some());
        assert!(checker.asked.lock().unwrap().iter().all(|(_, id, _)| id != "ended"), "not asked: it is over anyway");
    }

    #[tokio::test]
    async fn obsolete_actions_are_dropped_without_asking() {
        let (log, held) = (OfflineLog::new(50), HeldLeases::new());
        let copy = super::super::held::HeldLease {
            lease_id: "L1".into(),
            owner: 7,
            resource_id: 5,
            version: 1,
            until: Instant::now(),
        };
        log.record(ActionKind::Used, &copy, "", 1_000);
        let checker = FakeChecker::with(&[]);
        let report = reconnect_check(10001, &log, &held, checker.clone(), 120_000, 200_000).await;
        assert!(matches!(report.decided[0].1, Verdict::Dropped(_)));
        assert!(checker.asked.lock().unwrap().is_empty());
        assert!(log.pending().is_empty());
    }
}
