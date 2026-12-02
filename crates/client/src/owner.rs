//! A temporary owner side (P1, Phase 2), so the `peer` program can lend its resources until P2's
//! lease manager plugs in behind the same calls. It follows the Contract's rules in their
//! simplest form:
//!
//! - **Grant** first come, first served: a free unit gets a lease with version 1, lasting the
//!   duration asked for (0 = the offer's `lease_ms`), at most the offer's `lease_ms`. No free
//!   unit: REFUSED_BUSY with roughly how long until the soonest lease ends. Unknown resource:
//!   REFUSED_UNKNOWN.
//! - **Renew** and **Release** only with the current version; anything else is STALE. A renewal
//!   never shortens a lease. Every change moves the version up by one.
//! - **Expiry** on this owner's clock only (`Instant`), so no clocks are compared.
//! - **Take back** (`revoke`): the owner ends a lease early; the holder hears REVOKED, or a
//!   RETURN_RESOURCE note if it is offline.
//!
//! Duplicates need no code here: the peer transport (P5) answers a repeated message_id with the
//! stored reply and calls this once.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::pb;
use uuid::Uuid;

/// One lease this owner granted.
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
    pub version: u64,
}

#[derive(Default)]
struct State {
    offers: HashMap<u64, pb::Offer>,
    leases: HashMap<String, OwnedLease>,
}

/// The owner side of one client.
#[derive(Default)]
pub struct TempOwner {
    state: Mutex<State>,
}

impl TempOwner {
    pub fn new(offers: &[pb::Offer]) -> Self {
        let owner = TempOwner::default();
        owner.state.lock().unwrap().offers = offers.iter().map(|o| (o.resource_id, o.clone())).collect();
        owner
    }

    /// Does this client offer this resource?
    pub fn owns(&self, resource_id: u64) -> bool {
        self.state.lock().unwrap().offers.contains_key(&resource_id)
    }

    /// Units of `resource_id` not lent out right now.
    pub fn free(&self, resource_id: u64, now: Instant) -> u32 {
        let s = self.state.lock().unwrap();
        free_units(&s, resource_id, now)
    }

    /// RequestResource.
    pub fn request(&self, req: &pb::ResourceRequest, now: Instant) -> pb::ResourceReply {
        let mut s = self.state.lock().unwrap();
        let Some(offer) = s.offers.get(&req.resource_id).cloned() else {
            return reply(pb::ResourceStatus::RefusedUnknown, None, 0);
        };
        let quantity = req.quantity.max(1);
        if free_units(&s, req.resource_id, now) < quantity {
            let soonest = s
                .leases
                .values()
                .filter(|l| l.resource_id == req.resource_id && l.active && l.until > now)
                .map(|l| l.until - now)
                .min()
                .unwrap_or_default();
            return reply(pb::ResourceStatus::RefusedBusy, None, soonest.as_millis() as u64);
        }
        let longest = offer.lease_ms.max(1);
        let duration_ms = if req.duration_ms == 0 { longest } else { req.duration_ms.min(longest) };
        let lease = OwnedLease {
            lease_id: Uuid::new_v4().to_string(),
            resource_id: req.resource_id,
            holder: req.from,
            quantity,
            version: 1,
            until: now + Duration::from_millis(duration_ms),
            active: true,
        };
        let granted = pb::Lease { lease_id: lease.lease_id.clone(), resource_id: lease.resource_id, version: 1, duration_ms };
        s.leases.insert(lease.lease_id.clone(), lease);
        reply(pb::ResourceStatus::Granted, Some(granted), 0)
    }

    /// Renew: only the current version of a live lease. Never shortens it.
    pub fn renew(&self, req: &pb::RenewRequest, now: Instant) -> pb::RenewReply {
        let mut s = self.state.lock().unwrap();
        let longest = match s.leases.get(&req.lease_id).and_then(|l| s.offers.get(&l.resource_id)) {
            Some(offer) => offer.lease_ms.max(1),
            None => return renew_reply(pb::RenewStatus::Stale, None),
        };
        let lease = s.leases.get_mut(&req.lease_id).expect("checked above");
        if !lease.active || lease.until <= now || lease.version != req.version {
            return renew_reply(pb::RenewStatus::Stale, None);
        }
        let extra = if req.duration_ms == 0 { longest } else { req.duration_ms.min(longest) };
        lease.until = lease.until.max(now + Duration::from_millis(extra));
        lease.version += 1;
        let left = (lease.until - now).as_millis() as u64;
        let renewed = pb::Lease { lease_id: lease.lease_id.clone(), resource_id: lease.resource_id, version: lease.version, duration_ms: left };
        renew_reply(pb::RenewStatus::Granted, Some(renewed))
    }

    /// Release: only the current version of a live lease.
    pub fn release(&self, req: &pb::ReleaseRequest, now: Instant) -> pb::ReleaseReply {
        let mut s = self.state.lock().unwrap();
        let status = match s.leases.get_mut(&req.lease_id) {
            Some(l) if l.active && l.until > now && l.version == req.version => {
                l.active = false;
                l.version += 1;
                pb::ReleaseStatus::Ok
            }
            _ => pb::ReleaseStatus::Stale,
        };
        pb::ReleaseReply { status: status as i32 }
    }

    /// Ends every live lease whose time is up (this owner's clock).
    pub fn expire(&self, now: Instant) -> Vec<Ended> {
        let mut s = self.state.lock().unwrap();
        s.leases
            .values_mut()
            .filter(|l| l.active && l.until <= now)
            .map(|l| {
                l.active = false;
                l.version += 1;
                ended(l)
            })
            .collect()
    }

    /// The owner takes a resource back early: `lease_id`, or its only live lease if empty.
    pub fn revoke(&self, lease_id: &str, now: Instant) -> Option<Ended> {
        let mut s = self.state.lock().unwrap();
        let l = if lease_id.is_empty() {
            let mut live = s.leases.values_mut().filter(|l| l.active && l.until > now);
            let first = live.next()?;
            if live.next().is_some() {
                return None; // more than one: say which
            }
            first
        } else {
            s.leases.get_mut(lease_id).filter(|l| l.active && l.until > now)?
        };
        l.active = false;
        l.version += 1;
        Some(ended(l))
    }

    /// Every live lease, for `status`.
    pub fn live(&self, now: Instant) -> Vec<OwnedLease> {
        let s = self.state.lock().unwrap();
        let mut v: Vec<OwnedLease> = s.leases.values().filter(|l| l.active && l.until > now).cloned().collect();
        v.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        v
    }
}

fn free_units(s: &State, resource_id: u64, now: Instant) -> u32 {
    let Some(offer) = s.offers.get(&resource_id) else { return 0 };
    let lent: u32 = s
        .leases
        .values()
        .filter(|l| l.resource_id == resource_id && l.active && l.until > now)
        .map(|l| l.quantity)
        .sum();
    offer.quantity.saturating_sub(lent)
}

fn ended(l: &OwnedLease) -> Ended {
    Ended { resource_id: l.resource_id, lease_id: l.lease_id.clone(), holder: l.holder, version: l.version }
}

fn reply(status: pb::ResourceStatus, lease: Option<pb::Lease>, busy_for_ms: u64) -> pb::ResourceReply {
    pb::ResourceReply { status: status as i32, lease, busy_for_ms }
}

fn renew_reply(status: pb::RenewStatus, lease: Option<pb::Lease>) -> pb::RenewReply {
    pb::RenewReply { status: status as i32, lease }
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
        assert_eq!(second.busy_for_ms, 3_000, "until the lease ends");
        let unknown = pb::ResourceRequest { resource_id: 99, ..ask(10_003, 0) };
        assert_eq!(o.request(&unknown, t).status, pb::ResourceStatus::RefusedUnknown as i32);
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
    fn a_renewal_never_shortens_a_lease() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 8_000), t).lease.unwrap();
        let r = o.renew(&pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id, version: 1, duration_ms: 1 }, t);
        assert_eq!(r.lease.unwrap().duration_ms, 8_000, "asked for 1 ms more: the end stays");
    }

    #[test]
    fn expiry_and_revoke_end_the_lease_and_move_the_version() {
        let o = owner();
        let t = Instant::now();
        let lease = o.request(&ask(10_002, 4_000), t).lease.unwrap();
        assert!(o.expire(t + Duration::from_millis(3_999)).is_empty());
        let gone = o.expire(t + Duration::from_millis(4_000));
        assert_eq!(gone, vec![Ended { resource_id: 7, lease_id: lease.lease_id.clone(), holder: 10_002, version: 2 }]);
        assert_eq!(o.free(7, t + Duration::from_millis(4_000)), 1);

        let again = o.request(&ask(10_003, 4_000), t).lease.unwrap();
        let taken = o.revoke("", t).unwrap();
        assert_eq!((taken.lease_id, taken.holder, taken.version), (again.lease_id, 10_003, 2));
        assert!(o.revoke("", t).is_none(), "nothing left to take back");
    }
}
