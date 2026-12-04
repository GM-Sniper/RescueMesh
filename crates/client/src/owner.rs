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
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::pb;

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
        }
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
        if !self.recovery_ready.load(Ordering::Acquire) {
            return pb::ResourceReply {
                status: pb::ResourceStatus::RefusedBusy as i32,
                busy_for_ms: 1_000,
                ..Default::default()
            };
        }
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.request(req, now_ms)
    }

    /// Renew: only the current version of a live lease. Never shortens it.
    pub fn renew(&self, req: &pb::RenewRequest, now: Instant) -> pb::RenewReply {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.renew(req, now_ms)
    }

    /// Release: only the current version of a live lease.
    pub fn release(&self, req: &pb::ReleaseRequest, now: Instant) -> pb::ReleaseReply {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.release(req, now_ms)
    }

    /// Ends every live lease whose time is up (this owner's clock).
    pub fn expire(&self, now: Instant) -> Vec<Ended> {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.expire(now_ms).into_iter().map(ended).collect()
    }

    /// The owner takes a resource back early: `lease_id`, or its only live lease if empty.
    pub fn revoke(&self, lease_id: &str, now: Instant) -> Option<Ended> {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.revoke(lease_id, now_ms).map(ended)
    }

    /// After a restart: active records selected from `Assignments.AuditAssignments(owner)`.
    pub fn reload(&self, records: &[pb::AssignmentUpdate], now: Instant) {
        let mut s = self.state.lock().unwrap();
        let now_ms = s.at(now);
        s.mgr.reload_active(records, now_ms);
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
        let renew = |version| pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version, duration_ms: 4_000 };
        let r = o.renew(&renew(1), t + Duration::from_millis(1_000));
        assert_eq!(r.status, pb::RenewStatus::Granted as i32);
        assert_eq!(r.lease.unwrap().version, 2);
        assert_eq!(o.renew(&renew(1), t).status, pb::RenewStatus::Stale as i32, "an old version is STALE");
        let release = |version| pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version };
        assert_eq!(o.release(&release(1), t).status, pb::ReleaseStatus::Stale as i32);
        assert_eq!(o.release(&release(2), t).status, pb::ReleaseStatus::Ok as i32);
        assert_eq!(o.free(7, t), 1, "released: free again");
    }

    #[test]
    fn a_renewal_adds_extra_time_to_the_existing_lease() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 8_000), t).lease.unwrap();
        let r = o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id, version: 1, duration_ms: 1 }, t);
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
    fn grant_renew_release_and_expiry_queue_an_update_with_owner_and_version() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version: 1, duration_ms: 1_000 }, t);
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
