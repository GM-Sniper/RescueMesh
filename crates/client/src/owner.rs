//! Owner side of one client (P2). `peer` calls these methods for RequestResource, Renew,
//! Release and expiry.
//!
//! Rules:
//! - Grant immediately, first come, first served. No urgency window.
//! - Version starts at 1 and increases on every change. An older version is STALE.
//! - Expiry uses only this owner's clock (`Instant` mapped to milliseconds from startup,
//!   plus the wall time at startup so a reload can compare stored `expires_at_ms`).
//! - `duration_ms = 0` means this offer's default length (10_000 ms when the offer sets none).
//! - A renewal's request duration is extra time and never shortens the lease. The reply
//!   duration is the time still left, which is what the borrower's timer restarts from.
//! - Every grant, renewal, release and expiry is queued as an `AssignmentUpdate` for all
//!   three cloud nodes. `reload` puts active records back after a restart.

use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::pb;

use crate::lease_log::{LeaseLog, LeaseRow};
use crate::leases::{EndedLease, LeaseManager, ReconciliationRecord};

/// One lease this owner granted, as `status` prints it.
#[derive(Debug, Clone)]
pub struct OwnedLease {
    pub lease_id: String,
    pub resource_id: u64,
    pub holder: u32,
    pub quantity: u32,
    pub version: u64,
    /// This owner's clock: the lease ends then.
    pub until: Instant,
    /// false once released, expired or revoked.
    pub active: bool,
}

/// A lease that just ended (expired or revoked): the program tells the holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub resource_id: u64,
    pub lease_id: String,
    pub holder: u32,
    pub quantity: u32,
    pub version: u64,
}

struct State {
    mgr: LeaseManager,
    /// `Instant` at construction. Later instants are measured from here.
    origin: Instant,
    /// Wall time at construction, so stored `expires_at_ms` survives a restart on this machine.
    origin_ms: u64,
}

/// The owner side of one client.
pub struct TempOwner {
    state: Mutex<State>,
    recovery_ready: AtomicBool,
    /// The lease log (`lease_log.rs`), once the program sets one. No log = no rows.
    log: OnceLock<Arc<LeaseLog>>,
}

impl TempOwner {
    pub fn new(offers: &[pb::Offer]) -> Self {
        let owner_id = offers.first().map(|o| o.owner).unwrap_or(0);
        let mut mgr = LeaseManager::new(owner_id);
        for o in offers {
            mgr.add_offer(o.resource_id, o.quantity, o.lease_ms);
        }
        TempOwner {
            state: Mutex::new(State { mgr, origin: Instant::now(), origin_ms: wall_ms() }),
            recovery_ready: AtomicBool::new(true),
            log: OnceLock::new(),
        }
    }

    /// Every decision from now on is written to `log` (one row each). Set once; later calls
    /// are ignored.
    pub fn set_log(&self, log: Arc<LeaseLog>) {
        let _ = self.log.set(log);
    }

    /// Prevents new grants until the owner's durable assignment state has been recovered.
    pub fn set_recovery_ready(&self, ready: bool) {
        self.recovery_ready.store(ready, Ordering::Release);
    }

    pub fn client_id(&self) -> u32 {
        self.state.lock().unwrap().mgr.owner_id()
    }

    /// Does this client offer this resource?
    pub fn owns(&self, resource_id: u64) -> bool {
        self.state.lock().unwrap().mgr.owns(resource_id)
    }

    /// Units of `resource_id` not lent out right now.
    pub fn free(&self, resource_id: u64, now: Instant) -> u32 {
        let s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.free(resource_id, now_ms)
    }

    /// RequestResource.
    pub fn request(&self, req: &pb::ResourceRequest, now: Instant) -> pb::ResourceReply {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        if !self.recovery_ready.load(Ordering::Acquire) {
            let reply = pb::ResourceReply {
                status: pb::ResourceStatus::RefusedBusy as i32,
                busy_for_ms: 1_000,
                ..Default::default()
            };
            self.log_refusal(&s, req, "REFUSED_BUSY", now_ms);
            return reply;
        }
        let start = s.mgr.queued_updates();
        let reply = s.mgr.request(req, now_ms);
        match pb::ResourceStatus::try_from(reply.status) {
            Ok(pb::ResourceStatus::Granted) => {
                self.log_updates(&s, start, "GRANTED", &req.message_id, Some(req.urgency), now_ms)
            }
            Ok(pb::ResourceStatus::RefusedUnknown) => self.log_refusal(&s, req, "REFUSED_UNKNOWN", now_ms),
            _ => self.log_refusal(&s, req, "REFUSED_BUSY", now_ms),
        }
        reply
    }

    /// Renew: only the current version of a live lease. Never shortens it.
    pub fn renew(&self, req: &pb::RenewRequest, now: Instant) -> pb::RenewReply {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        let start = s.mgr.queued_updates();
        let reply = s.mgr.renew(req, now_ms);
        // Phase 2 fix 3: a reconnect check (check_only) changes nothing, so a GRANTED check has no
        // row; a refused one is a conflict the check found (stale_check / ended_check).
        let action = if req.check_only { "check" } else { "renew" };
        if reply.status == pb::RenewStatus::Granted as i32 {
            self.log_updates(&s, start, "RENEWED", &req.message_id, None, now_ms);
        } else {
            self.log_stale(&s, &req.lease_id, req.version, action, &req.message_id, now_ms);
        }
        reply
    }

    /// Release: only the current version of a live lease.
    pub fn release(&self, req: &pb::ReleaseRequest, now: Instant) -> pb::ReleaseReply {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        let start = s.mgr.queued_updates();
        let reply = s.mgr.release(req, now_ms);
        if reply.status == pb::ReleaseStatus::Ok as i32 {
            self.log_updates(&s, start, "RELEASED", &req.message_id, None, now_ms);
        } else {
            self.log_stale(&s, &req.lease_id, req.version, "release", &req.message_id, now_ms);
        }
        reply
    }

    /// Ends every live lease whose time is up (this owner's clock).
    pub fn expire(&self, now: Instant) -> Vec<Ended> {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        let start = s.mgr.queued_updates();
        let gone: Vec<Ended> = s.mgr.expire(now_ms).into_iter().map(ended).collect();
        self.log_updates(&s, start, "EXPIRED", "", None, now_ms);
        gone
    }

    /// The owner takes a resource back early: `lease_id`, or its only live lease if empty.
    pub fn revoke(&self, lease_id: &str, now: Instant) -> Option<Ended> {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        let start = s.mgr.queued_updates();
        let taken = s.mgr.revoke(lease_id, now_ms).map(ended);
        self.log_updates(&s, start, "REVOKED", "", None, now_ms);
        taken
    }

    /// After a restart: active records selected from `Assignments.AuditAssignments(owner)`.
    /// A record that ran out while the owner was away is ended at the next version (EXPIRED).
    pub fn reload(&self, records: &[pb::AssignmentUpdate], now: Instant) {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        let start = s.mgr.queued_updates();
        s.mgr.reload_active(records, now_ms);
        self.log_updates(&s, start, "EXPIRED", "", None, now_ms);
    }

    // ---- the lease log (lease_log.rs); called with the state locked, so rows follow decisions

    /// One row per AssignmentUpdate the last call queued (from position `start`). The update is
    /// what the three nodes are told, so the log and the cloud's record cannot disagree.
    fn log_updates(&self, s: &State, start: usize, event: &'static str, message_id: &str, urgency: Option<u32>, now_ms: u64) {
        let Some(log) = self.log.get() else { return };
        for u in s.mgr.updates_from(start) {
            let live = u.state == pb::LeaseState::Active as i32;
            log.record(LeaseRow {
                owner: u.owner,
                resource_id: u.resource_id,
                lease_id: u.lease_id.clone(),
                holder: u.holder,
                version: u.version,
                event,
                urgency,
                message_id: message_id.to_string(),
                units: u.units,
                capacity: s.mgr.capacity(u.resource_id),
                owner_ms: now_ms,
                ends_at_ms: live.then_some(u.expires_at_ms),
                update_id: u.request_id.clone(),
                ..Default::default()
            });
        }
    }

    /// A refused request: no lease, nothing sent to the cloud.
    fn log_refusal(&self, s: &State, req: &pb::ResourceRequest, event: &'static str, now_ms: u64) {
        let Some(log) = self.log.get() else { return };
        log.record(LeaseRow {
            owner: s.mgr.owner_id(),
            resource_id: req.resource_id,
            holder: req.from,
            event,
            urgency: Some(req.urgency),
            message_id: req.message_id.clone(),
            units: req.quantity.max(1),
            capacity: s.mgr.capacity(req.resource_id),
            owner_ms: now_ms,
            ..Default::default()
        });
    }

    /// A renew or release that was refused: the version check failed (STALE). The type says why.
    fn log_stale(&self, s: &State, lease_id: &str, sent: u64, action: &str, message_id: &str, now_ms: u64) {
        let Some(log) = self.log.get() else { return };
        let info = s.mgr.lease_info(lease_id);
        let conflict_type = match (info, action) {
            (None, _) => "unknown_lease",
            (Some((cur, ..)), "renew") if sent != cur => "stale_renew",
            (Some((cur, ..)), "check") if sent != cur => "stale_check",
            (Some((cur, ..)), _) if sent != cur => "stale_release",
            (Some(_), "renew") => "ended_renew",
            (Some(_), "check") => "ended_check",
            (Some(_), _) => "ended_release",
        };
        let (current, holder, resource_id, units) = info.map_or((None, 0, 0, 0), |(v, h, r, u)| (Some(v), h, r, u));
        log.record(LeaseRow {
            owner: s.mgr.owner_id(),
            resource_id,
            lease_id: lease_id.to_string(),
            holder,
            version: sent,
            event: "STALE",
            conflict_type,
            message_id: message_id.to_string(),
            units,
            capacity: s.mgr.capacity(resource_id),
            owner_ms: now_ms,
            current_version: current,
            ..Default::default()
        });
    }

    /// Assignment updates queued since the last call (grant, renew, release, expiry, revoke).
    pub fn take_updates(&self) -> Vec<pb::AssignmentUpdate> {
        self.state.lock().unwrap().mgr.take_updates()
    }

    /// Stale actions since the last call. The lease itself is unchanged.
    pub fn take_reconciliation(&self) -> Vec<ReconciliationRecord> {
        self.state.lock().unwrap().mgr.take_reconciliation()
    }

    /// Every live lease, for `status`.
    pub fn live(&self, now: Instant) -> Vec<OwnedLease> {
        let s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr
            .live(now_ms)
            .into_iter()
            .map(|l| {
                let left = s.mgr.remaining_ms(&l.lease_id, now_ms).unwrap_or(0);
                OwnedLease {
                    lease_id: l.lease_id,
                    resource_id: l.resource_id,
                    holder: l.holder,
                    quantity: l.quantity,
                    version: l.version,
                    until: now + Duration::from_millis(left),
                    active: true,
                }
            })
            .collect()
    }
}

impl State {
    fn at(&self, now: Instant) -> u64 {
        self.origin_ms.saturating_add(now.saturating_duration_since(self.origin).as_millis() as u64)
    }
}

fn ended(l: EndedLease) -> Ended {
    Ended {
        resource_id: l.resource_id,
        lease_id: l.lease_id,
        holder: l.holder,
        quantity: l.quantity,
        version: l.version,
    }
}

fn wall_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner() -> TempOwner {
        TempOwner::new(&[pb::Offer { resource_id: 7, owner: 10_001, quantity: 1, available: true, lease_ms: 10_000, ..Default::default() }])
    }

    fn ask(from: u32, duration_ms: u64) -> pb::ResourceRequest {
        pb::ResourceRequest { message_id: format!("m{from}"), from, resource_id: 7, quantity: 1, urgency: 5, duration_ms, ..Default::default() }
    }

    #[test]
    fn first_come_first_served_then_busy_with_the_time_left() {
        let o = owner();
        let t = Instant::now();
        let first = o.request(&ask(10_002, 4_000), t);
        assert_eq!(first.status, pb::ResourceStatus::Granted as i32);
        let lease = first.lease.unwrap();
        assert_eq!((lease.version, lease.duration_ms), (1, 4_000));
        let second = o.request(&ask(10_003, 4_000), t + Duration::from_millis(1_000));
        assert_eq!(second.status, pb::ResourceStatus::RefusedBusy as i32);
        assert!((2_990..=3_000).contains(&second.busy_for_ms), "until the lease ends");
        let unknown = pb::ResourceRequest { message_id: "unknown".into(), resource_id: 99, ..ask(10_003, 0) };
        assert_eq!(o.request(&unknown, t).status, pb::ResourceStatus::RefusedUnknown as i32);
    }

    #[test]
    fn refuses_new_leases_until_assignment_recovery_is_ready() {
        let o = owner();
        o.set_recovery_ready(false);
        let t = Instant::now();

        let refused = o.request(&ask(10_002, 0), t);
        assert_eq!(refused.status, pb::ResourceStatus::RefusedBusy as i32);
        assert_eq!(o.free(7, t), 1);

        o.set_recovery_ready(true);
        assert_eq!(o.request(&ask(10_002, 0), t).status, pb::ResourceStatus::Granted as i32);
    }

    #[test]
    fn zero_means_the_offer_length_and_longer_asks_are_capped() {
        let o = owner();
        let t = Instant::now();
        assert_eq!(o.request(&ask(10_002, 0), t).lease.unwrap().duration_ms, 10_000);
        let o = owner();
        assert_eq!(o.request(&ask(10_002, 60_000), t).lease.unwrap().duration_ms, 10_000);
    }

    #[test]
    fn renew_and_release_need_the_current_version() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        let renew = |version| pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version, duration_ms: 4_000, check_only: false };
        let r = o.renew(&renew(1), t + Duration::from_millis(1_000));
        assert_eq!(r.status, pb::RenewStatus::Granted as i32);
        assert_eq!(r.lease.unwrap().version, 2);
        assert_eq!(o.renew(&renew(1), t).status, pb::RenewStatus::Stale as i32, "an old version is STALE");
        let release = |version| pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version };
        assert_eq!(o.release(&release(1), t).status, pb::ReleaseStatus::Stale as i32);
        assert_eq!(o.release(&release(2), t).status, pb::ReleaseStatus::Ok as i32);
        assert_eq!(o.free(7, t), 1, "released: free again");
    }

    /// Phase 2 fix 3: the reconnect check (check_only) is a read. It changes neither the version
    /// nor the end, queues no cloud update and writes no lease-log row, so a release with the
    /// version the holder had still works; a check with an old version is a `stale_check`.
    #[test]
    fn a_check_only_renew_changes_nothing_and_a_release_after_it_still_works() {
        let o = owner();
        let log = Arc::new(LeaseLog::in_memory());
        o.set_log(log.clone());
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        let rows_after_grant = log.rows().len();
        let updates_after_grant = o.take_updates().len();
        assert_eq!(updates_after_grant, 1);
        let check = |version| pb::RenewRequest {
            message_id: format!("c{version}"),
            lease_id: lease.lease_id.clone(),
            version,
            duration_ms: 0,
            check_only: true,
        };
        let r = o.renew(&check(1), t + Duration::from_millis(1_000));
        assert_eq!(r.status, pb::RenewStatus::Granted as i32);
        let seen = r.lease.unwrap();
        assert_eq!((seen.version, seen.duration_ms), (1, 3_000), "same version, the time left");
        assert!(o.take_updates().is_empty(), "a check sends nothing to the cloud");
        assert_eq!(log.rows().len(), rows_after_grant, "a granted check is not a decision");
        let release = pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version: 1 };
        assert_eq!(o.release(&release, t + Duration::from_millis(1_500)).status, pb::ReleaseStatus::Ok as i32);
        // After the release the lease is version 2: a check with version 1 finds a conflict.
        assert_eq!(o.renew(&check(1), t + Duration::from_millis(1_600)).status, pb::RenewStatus::Stale as i32);
        let last = log.rows().last().cloned().unwrap();
        assert_eq!((last.event, last.conflict_type), ("STALE", "stale_check"));
    }

    #[test]
    fn a_renewal_adds_extra_time_to_the_existing_lease() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 8_000), t).lease.unwrap();
        let r = o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id, version: 1, duration_ms: 1, check_only: false }, t);
        assert_eq!(r.lease.unwrap().duration_ms, 8_001, "the requested 1 ms is added to the existing lease");
    }

    #[test]
    fn expiry_and_revoke_end_the_lease_and_move_the_version() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        assert!(o.expire(t + Duration::from_millis(3_999)).is_empty());
        let gone = o.expire(t + Duration::from_millis(4_000));
        assert_eq!(
            gone,
            vec![Ended {
                resource_id: 7,
                lease_id: lease.lease_id.clone(),
                holder: 10_002,
                quantity: 1,
                version: 2,
            }]
        );
        assert_eq!(o.free(7, t + Duration::from_millis(4_000)), 1);

        let again = o.request(&ask(10_003, 4_000), t).lease.unwrap();
        let taken = o.revoke("", t).unwrap();
        assert_eq!((taken.lease_id, taken.holder, taken.version), (again.lease_id, 10_003, 2));
        assert!(o.revoke("", t).is_none(), "nothing left to take back");
    }

    #[test]
    fn an_unreleased_default_lease_frees_its_resource_after_ten_seconds() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 0), t).lease.unwrap();
        assert_eq!(lease.duration_ms, 10_000);
        assert_eq!(o.free(7, t + Duration::from_millis(9_999)), 0);
        assert!(o.expire(t + Duration::from_millis(9_999)).is_empty());
        assert_eq!(o.expire(t + Duration::from_millis(10_000))[0].lease_id, lease.lease_id);
        assert_eq!(o.free(7, t + Duration::from_millis(10_000)), 1);
    }

    #[test]
    fn live_leases_report_the_granted_quantity() {
        let o = TempOwner::new(&[pb::Offer {
            resource_id: 7,
            owner: 10_001,
            quantity: 5,
            available: true,
            lease_ms: 10_000,
            ..Default::default()
        }]);
        let t = Instant::now();
        let mut req = ask(10_002, 4_000);
        req.quantity = 3;
        o.request(&req, t);

        assert_eq!(o.free(7, t), 2);
        assert_eq!(o.live(t)[0].quantity, 3);
    }

    #[test]
    fn every_decision_is_one_lease_log_row_tied_to_its_cloud_update() {
        let o = owner();
        let log = Arc::new(LeaseLog::in_memory());
        o.set_log(log.clone());
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        o.request(&ask(10_003, 4_000), t); // busy
        let renew = |version| pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version, duration_ms: 1_000, check_only: false };
        o.renew(&renew(1), t);
        o.renew(&renew(1), t); // the old version again: STALE
        o.release(&pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version: 2 }, t);
        o.release(&pb::ReleaseRequest { message_id: "y".into(), lease_id: "never-granted".into(), version: 1 }, t);
        let again = o.request(&ask(10_003, 1_000), t).lease.unwrap();
        o.expire(t + Duration::from_millis(1_000));

        let rows = log.rows();
        let events: Vec<_> = rows.iter().map(|r| (r.event, r.conflict_type, r.version)).collect();
        assert_eq!(
            events,
            vec![
                ("GRANTED", "", 1),
                ("REFUSED_BUSY", "", 0),
                ("RENEWED", "", 2),
                ("STALE", "stale_renew", 1),
                ("RELEASED", "", 3),
                ("STALE", "unknown_lease", 1),
                ("GRANTED", "", 1),
                ("EXPIRED", "", 2),
            ]
        );
        assert_eq!(rows[3].current_version, Some(2), "the stale row shows both versions");
        assert_eq!((rows[1].holder, rows[1].capacity), (10_003, 1));
        assert!(rows[0].ends_at_ms.is_some() && rows[4].ends_at_ms.is_none(), "only live leases have an end time");
        assert_eq!(rows[6].lease_id, again.lease_id);
        // Each state change names the update sent to the nodes; refusals and STALE send none.
        let updates = o.take_updates();
        let sent: Vec<&str> = updates.iter().map(|u| u.request_id.as_str()).collect();
        let logged: Vec<&str> = rows.iter().filter(|r| !r.update_id.is_empty()).map(|r| r.update_id.as_str()).collect();
        assert_eq!(logged, sent);
    }

    #[test]
    fn a_renewal_after_the_owner_ended_the_lease_is_an_ended_conflict() {
        let o = owner();
        let log = Arc::new(LeaseLog::in_memory());
        o.set_log(log.clone());
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 1_000), t).lease.unwrap();
        // The holder still sends version 1, but the lease ran out at 1 s on the owner's clock.
        o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id, version: 1, duration_ms: 0, check_only: false }, t + Duration::from_millis(1_500));
        let last = log.rows().pop().unwrap();
        assert_eq!((last.event, last.conflict_type, last.current_version), ("STALE", "ended_renew", Some(1)));
    }

    #[test]
    fn grant_renew_release_and_expiry_queue_an_update_with_owner_and_version() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version: 1, duration_ms: 1_000, check_only: false }, t);
        o.release(&pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version: 2 }, t);
        let updates = o.take_updates();
        assert_eq!(updates.iter().map(|u| u.version).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert!(updates.iter().all(|u| u.owner == 10_001 && u.lease_id == lease.lease_id));
        assert_eq!(
            updates.iter().map(|u| u.state).collect::<Vec<_>>(),
            vec![pb::LeaseState::Active as i32, pb::LeaseState::Active as i32, pb::LeaseState::Released as i32]
        );
    }
}
