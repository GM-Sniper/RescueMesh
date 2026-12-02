//! The borrower's copy of each lease it holds (P3, Phase 2), with its local timer.
//!
//! Contract, borrower rule: the borrower stops using a resource when its local timer ends, even
//! if it is offline. The timer starts when the grant arrives, on the borrower's own clock, so
//! clock differences between PCs do not matter. The owner keeps the real lease record (P2); this
//! is only the holder's copy, and the owner's answer is the truth (see `reconnect.rs`).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::pb;

/// One lease this client holds, as it last heard from the owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldLease {
    pub lease_id: String,
    /// The client that owns the resource and granted the lease.
    pub owner: u32,
    pub resource_id: u64,
    /// The version from the last grant or renewal. The owner answers STALE to an older one.
    pub version: u64,
    /// When the local timer ends: arrival of the grant (or renewal) + its duration_ms.
    pub until: Instant,
}

impl HeldLease {
    /// True once the local timer has ended: the resource may no longer be used.
    pub fn timer_ended(&self, now: Instant) -> bool {
        now >= self.until
    }
}

/// Why the client may not use a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotUsable {
    /// This client does not hold that lease (never granted, given back, or taken back by a note).
    NotHeld,
    /// The local timer ended (borrower rule). Renew it or ask again.
    TimerEnded,
}

/// Every lease this client holds, by lease_id.
#[derive(Default)]
pub struct HeldLeases {
    leases: Mutex<HashMap<String, HeldLease>>,
}

impl HeldLeases {
    pub fn new() -> Self {
        Self::default()
    }

    // FLAG(P1 Ramy): the middleware should call this on every GRANTED reply to a RequestResource,
    // with the owner's client ID, as soon as the reply arrives (the local timer starts here).
    /// A grant arrived from `owner`: keep a copy and start the local timer now.
    pub fn on_grant(&self, owner: u32, lease: &pb::Lease) {
        self.on_grant_at(owner, lease, Instant::now());
    }

    /// `on_grant` with the arrival time given (tests).
    pub fn on_grant_at(&self, owner: u32, lease: &pb::Lease, now: Instant) {
        let copy = HeldLease {
            lease_id: lease.lease_id.clone(),
            owner,
            resource_id: lease.resource_id,
            version: lease.version,
            until: now + Duration::from_millis(lease.duration_ms),
        };
        let mut leases = self.leases.lock().unwrap();
        match leases.get(&copy.lease_id) {
            Some(old) if old.version > copy.version => {} // a late copy of an older grant: keep the newer one
            _ => {
                leases.insert(copy.lease_id.clone(), copy);
            }
        }
    }

    // FLAG(P1 Ramy): call this on a GRANTED reply to Renew.
    // FLAG(P2 Laila): this reads the renewed Lease's duration_ms as "from the moment the reply
    // arrives" (the same as a first grant). Tell P3 if the owner means something else.
    /// A renewal was granted: the new version, and the timer restarts for the new duration.
    /// Returns false if this client no longer holds the lease (it was dropped meanwhile).
    pub fn on_renewed(&self, lease: &pb::Lease) -> bool {
        self.on_renewed_at(lease, Instant::now())
    }

    /// `on_renewed` with the arrival time given (tests).
    pub fn on_renewed_at(&self, lease: &pb::Lease, now: Instant) -> bool {
        let mut leases = self.leases.lock().unwrap();
        match leases.get_mut(&lease.lease_id) {
            Some(copy) if lease.version > copy.version => {
                copy.version = lease.version;
                copy.until = now + Duration::from_millis(lease.duration_ms);
                true
            }
            Some(_) => true, // the same or an older version: a repeated reply, nothing changes
            None => false,
        }
    }

    // FLAG(P5 Ziad): the holder side of `PeerHandler::on_update` should pass every pushed Update here.
    /// An owner pushed a change. EXPIRED or REVOKED for a lease this client holds, at its version
    /// or newer: the copy is dropped. An older version is a late push and is ignored. RENEWED and
    /// AVAILABLE change nothing here (the holder's own Renew reply carries its renewal).
    /// Returns the dropped copy.
    pub fn on_update(&self, update: &pb::Update) -> Option<HeldLease> {
        let ends = matches!(
            pb::UpdateState::try_from(update.state),
            Ok(pb::UpdateState::Expired | pb::UpdateState::Revoked)
        );
        if !ends {
            return None;
        }
        let mut leases = self.leases.lock().unwrap();
        match leases.get(&update.lease_id) {
            Some(copy) if update.version >= copy.version => leases.remove(&update.lease_id),
            _ => None,
        }
    }

    /// Drops the copy (given back, taken back by a note, or STALE). Returns it if it was there.
    pub fn drop_lease(&self, lease_id: &str) -> Option<HeldLease> {
        self.leases.lock().unwrap().remove(lease_id)
    }

    pub fn get(&self, lease_id: &str) -> Option<HeldLease> {
        self.leases.lock().unwrap().get(lease_id).cloned()
    }

    /// Borrower rule: a lease may be used only while it is held and before its local timer
    /// ends, connected or not.
    pub fn check_use(&self, lease_id: &str) -> Result<HeldLease, NotUsable> {
        self.check_use_at(lease_id, Instant::now())
    }

    /// `check_use` at a given time (tests).
    pub fn check_use_at(&self, lease_id: &str, now: Instant) -> Result<HeldLease, NotUsable> {
        match self.get(lease_id) {
            None => Err(NotUsable::NotHeld),
            Some(copy) if copy.timer_ended(now) => Err(NotUsable::TimerEnded),
            Some(copy) => Ok(copy),
        }
    }

    /// Every copy, including ones whose timer ended. Those stay until dropped, so the reconnect
    /// check can still ask the owner about an action taken on them.
    pub fn all(&self) -> Vec<HeldLease> {
        self.leases.lock().unwrap().values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lease(id: &str, version: u64, duration_ms: u64) -> pb::Lease {
        pb::Lease { lease_id: id.into(), resource_id: 5, version, duration_ms }
    }

    #[test]
    fn a_grant_can_be_used_until_its_local_timer_ends() {
        let held = HeldLeases::new();
        let t0 = Instant::now();
        held.on_grant_at(7, &lease("L1", 1, 10_000), t0);
        let copy = held.check_use_at("L1", t0 + Duration::from_millis(9_999)).unwrap();
        assert_eq!((copy.owner, copy.resource_id, copy.version), (7, 5, 1));
        assert_eq!(held.check_use_at("L1", t0 + Duration::from_millis(10_000)), Err(NotUsable::TimerEnded));
        assert_eq!(held.check_use_at("L2", t0), Err(NotUsable::NotHeld));
    }

    #[test]
    fn a_renewal_moves_the_version_and_restarts_the_timer() {
        let held = HeldLeases::new();
        let t0 = Instant::now();
        held.on_grant_at(7, &lease("L1", 1, 10_000), t0);
        let t1 = t0 + Duration::from_millis(8_000);
        assert!(held.on_renewed_at(&lease("L1", 2, 10_000), t1));
        let copy = held.check_use_at("L1", t0 + Duration::from_millis(17_000)).unwrap();
        assert_eq!(copy.version, 2);
        // A repeated reply with the old version changes nothing.
        assert!(held.on_renewed_at(&lease("L1", 1, 1), t1));
        assert_eq!(held.get("L1").unwrap().version, 2);
        // A renewal for a lease no longer held.
        assert!(!held.on_renewed_at(&lease("gone", 2, 10_000), t1));
    }

    #[test]
    fn a_late_older_grant_does_not_replace_a_newer_copy() {
        let held = HeldLeases::new();
        let t0 = Instant::now();
        held.on_grant_at(7, &lease("L1", 1, 10_000), t0);
        held.on_renewed_at(&lease("L1", 2, 10_000), t0);
        held.on_grant_at(7, &lease("L1", 1, 10_000), t0);
        assert_eq!(held.get("L1").unwrap().version, 2);
    }

    #[test]
    fn expired_or_revoked_pushes_drop_the_copy_but_late_ones_do_not() {
        let held = HeldLeases::new();
        held.on_grant(7, &lease("L1", 2, 10_000));
        let push = |version, state: pb::UpdateState| pb::Update {
            message_id: "m".into(),
            resource_id: 5,
            lease_id: "L1".into(),
            version,
            state: state as i32,
        };
        assert_eq!(held.on_update(&push(1, pb::UpdateState::Revoked)), None, "older version: a late push");
        assert_eq!(held.on_update(&push(3, pb::UpdateState::Renewed)), None, "renewed: nothing to drop");
        assert!(held.get("L1").is_some());
        assert!(held.on_update(&push(2, pb::UpdateState::Expired)).is_some());
        assert_eq!(held.check_use("L1"), Err(NotUsable::NotHeld));
    }
}
