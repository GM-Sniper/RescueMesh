//! Owner-side leases (P2). The owner is the authority: expiry is compared only with `now_ms`
//! supplied by the caller (this process's clock). Cloud copies are records, not decisions.
//!
//! Grant is immediate, first come, first served. `duration_ms = 0` uses this resource's default
//! (the offer's length, or [`DEFAULT_LEASE_MS`] when the offer does not set one).
//!
//! A renewal's `duration_ms` is extra time (Contract: "extra duration_ms"; a check that sends
//! 1 ms must not shrink the lease). The reply's `duration_ms` is the time still left, because
//! the borrower's copy restarts its timer from the moment that reply arrives.

use std::collections::HashMap;

use common::pb;
use uuid::Uuid;

/// Default lease length when a request asks for 0 and the offer has no length of its own.
pub const DEFAULT_LEASE_MS: u64 = 10_000;

/// An action that arrived with an older lease version. Shown, not applied.
/// The live or ended lease is left as it is, so a released or expired lease does not keep
/// its units reserved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciliationRecord {
    pub lease_id: String,
    pub attempted_version: u64,
    pub current_version: u64,
    pub action: &'static str,
    pub recorded_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndedLease {
    pub resource_id: u64,
    pub lease_id: String,
    pub holder: u32,
    pub quantity: u32,
    pub version: u64,
}

#[derive(Debug, Clone)]
struct Offer {
    quantity: u32,
    /// Owner's default length for this resource. 0 means [`DEFAULT_LEASE_MS`].
    default_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    Expired,
    Released,
    Revoked,
}

#[derive(Debug, Clone)]
struct Lease {
    lease_id: String,
    resource_id: u64,
    holder: u32,
    quantity: u32,
    version: u64,
    granted_at_ms: u64,
    expires_at_ms: u64,
    incident_id: u64,
    state: State,
}

/// Per-resource owner state: what is offered, what is lent, and what is waiting on a stale action.
#[derive(Debug)]
pub struct LeaseManager {
    owner_id: u32,
    offers: HashMap<u64, Offer>,
    leases: HashMap<String, Lease>,
    reconciliation: Vec<ReconciliationRecord>,
    unreported_reconciliation: Vec<ReconciliationRecord>,
    updates: Vec<pb::AssignmentUpdate>,
}

impl LeaseManager {
    pub fn new(owner_id: u32) -> Self {
        LeaseManager {
            owner_id,
            offers: HashMap::new(),
            leases: HashMap::new(),
            reconciliation: Vec::new(),
            unreported_reconciliation: Vec::new(),
            updates: Vec::new(),
        }
    }

    pub fn add_offer(&mut self, resource_id: u64, quantity: u32, default_ms: u64) {
        self.offers.insert(resource_id, Offer { quantity, default_ms });
    }

    pub fn owns(&self, resource_id: u64) -> bool {
        self.offers.contains_key(&resource_id)
    }

    pub fn owner_id(&self) -> u32 {
        self.owner_id
    }

    /// Units not held by an active, unexpired lease. Reconciliation records do not count.
    pub fn free(&self, resource_id: u64, now_ms: u64) -> u32 {
        let Some(offer) = self.offers.get(&resource_id) else { return 0 };
        let held: u32 = self
            .leases
            .values()
            .filter(|l| l.resource_id == resource_id && l.holds(now_ms))
            .map(|l| l.quantity)
            .sum();
        offer.quantity.saturating_sub(held)
    }

    /// RequestResource and a NEED_RESOURCE note both enter here.
    pub fn request(&mut self, req: &pb::ResourceRequest, now_ms: u64) -> pb::ResourceReply {
        self.grant(req, now_ms)
    }

    fn grant(&mut self, req: &pb::ResourceRequest, now_ms: u64) -> pb::ResourceReply {
        let Some(offer) = self.offers.get(&req.resource_id).cloned() else {
            return resource_reply(pb::ResourceStatus::RefusedUnknown, None, 0);
        };
        let quantity = req.quantity.max(1);
        let free = self.free(req.resource_id, now_ms);
        if free < quantity {
            return resource_reply(pb::ResourceStatus::RefusedBusy, None, self.busy_for(req.resource_id, now_ms));
        }
        let default_ms = if offer.default_ms == 0 { DEFAULT_LEASE_MS } else { offer.default_ms };
        let duration_ms = if req.duration_ms == 0 { default_ms } else { req.duration_ms.min(default_ms) };
        let lease = Lease {
            lease_id: Uuid::new_v4().to_string(),
            resource_id: req.resource_id,
            holder: req.from,
            quantity,
            version: 1,
            granted_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(duration_ms),
            incident_id: req.incident_id.unwrap_or(0),
            state: State::Active,
        };
        let granted = pb::Lease {
            lease_id: lease.lease_id.clone(),
            resource_id: lease.resource_id,
            version: 1,
            duration_ms,
        };
        self.record(&lease);
        self.leases.insert(lease.lease_id.clone(), lease);
        resource_reply(pb::ResourceStatus::Granted, Some(granted), 0)
    }

    /// Renew. The requested extra time is added to the existing lease end.
    /// The reply duration is the remaining time from `now_ms`.
    pub fn renew(&mut self, req: &pb::RenewRequest, now_ms: u64) -> pb::RenewReply {
        let Some(lease) = self.leases.get(&req.lease_id).cloned() else {
            return renew_reply(pb::RenewStatus::Stale, None);
        };
        if !lease.holds(now_ms) || lease.version != req.version {
            if req.version < lease.version {
                self.note_stale(&lease, req.version, "renew", now_ms);
            }
            return renew_reply(pb::RenewStatus::Stale, None);
        }
        let default_ms = self.offers.get(&lease.resource_id).map(|o| o.default_ms).unwrap_or(0);
        let default_ms = if default_ms == 0 { DEFAULT_LEASE_MS } else { default_ms };
        let extra = if req.duration_ms == 0 { default_ms } else { req.duration_ms.min(default_ms) };
        let mut lease = lease;
        lease.expires_at_ms = lease.expires_at_ms.max(now_ms).saturating_add(extra);
        lease.version += 1;
        let left = lease.expires_at_ms.saturating_sub(now_ms);
        let renewed = pb::Lease {
            lease_id: lease.lease_id.clone(),
            resource_id: lease.resource_id,
            version: lease.version,
            duration_ms: left,
        };
        self.record(&lease);
        self.leases.insert(lease.lease_id.clone(), lease);
        renew_reply(pb::RenewStatus::Granted, Some(renewed))
    }

    pub fn release(&mut self, req: &pb::ReleaseRequest, now_ms: u64) -> pb::ReleaseReply {
        let Some(lease) = self.leases.get(&req.lease_id).cloned() else {
            return pb::ReleaseReply { status: pb::ReleaseStatus::Stale as i32 };
        };
        if !lease.holds(now_ms) || lease.version != req.version {
            if req.version < lease.version {
                self.note_stale(&lease, req.version, "release", now_ms);
            }
            return pb::ReleaseReply { status: pb::ReleaseStatus::Stale as i32 };
        }
        let mut lease = lease;
        lease.state = State::Released;
        lease.version += 1;
        self.record(&lease);
        self.leases.insert(lease.lease_id.clone(), lease);
        pb::ReleaseReply { status: pb::ReleaseStatus::Ok as i32 }
    }

    /// Ends active leases whose owner-clock deadline has passed. Each version moves up by one.
    pub fn expire(&mut self, now_ms: u64) -> Vec<EndedLease> {
        let ids: Vec<String> = self
            .leases
            .values()
            .filter(|l| l.state == State::Active && now_ms >= l.expires_at_ms)
            .map(|l| l.lease_id.clone())
            .collect();
        let mut ended = Vec::new();
        for id in ids {
            let Some(lease) = self.leases.get_mut(&id) else { continue };
            lease.state = State::Expired;
            lease.version += 1;
            ended.push(EndedLease {
                resource_id: lease.resource_id,
                lease_id: lease.lease_id.clone(),
                holder: lease.holder,
                quantity: lease.quantity,
                version: lease.version,
            });
            let copy = lease.clone();
            self.record(&copy);
        }
        ended
    }

    /// The owner takes a live lease back. Empty `lease_id` means the only live lease.
    pub fn revoke(&mut self, lease_id: &str, now_ms: u64) -> Option<EndedLease> {
        let id = if lease_id.is_empty() {
            let mut live = self.leases.values().filter(|l| l.holds(now_ms)).map(|l| l.lease_id.clone());
            let first = live.next()?;
            if live.next().is_some() {
                return None;
            }
            first
        } else {
            lease_id.to_string()
        };
        let lease = self.leases.get_mut(&id).filter(|l| l.holds(now_ms))?;
        lease.state = State::Revoked;
        lease.version += 1;
        let ended = EndedLease {
            resource_id: lease.resource_id,
            lease_id: lease.lease_id.clone(),
            holder: lease.holder,
            quantity: lease.quantity,
            version: lease.version,
        };
        let copy = lease.clone();
        self.record(&copy);
        Some(ended)
    }

    /// Incident TTL on this owner: end every live lease tied to the incident, same as a release.
    /// Safe to call twice, and safe if the leases already expired or were released.
    pub fn release_incident(&mut self, incident_id: u64, now_ms: u64) -> Vec<EndedLease> {
        if incident_id == 0 {
            return Vec::new();
        }
        let ids: Vec<String> = self
            .leases
            .values()
            .filter(|l| l.incident_id == incident_id && l.holds(now_ms))
            .map(|l| l.lease_id.clone())
            .collect();
        let mut ended = Vec::new();
        for id in ids {
            let Some(lease) = self.leases.get_mut(&id) else { continue };
            lease.state = State::Released;
            lease.version += 1;
            ended.push(EndedLease {
                resource_id: lease.resource_id,
                lease_id: lease.lease_id.clone(),
                holder: lease.holder,
                quantity: lease.quantity,
                version: lease.version,
            });
            let copy = lease.clone();
            self.record(&copy);
        }
        ended
    }

    /// Active records from `Assignments.AuditAssignments`. Records already expired on this
    /// owner's clock are recorded as expired at the next version instead of being restored.
    /// Older records with units = 0 represent one unit.
    pub fn reload_active(&mut self, records: &[pb::AssignmentUpdate], now_ms: u64) {
        for u in records {
            if u.owner != self.owner_id || u.state != pb::LeaseState::Active as i32 {
                continue;
            }
            if u.version == 0 {
                continue;
            }
            if self.leases.get(&u.lease_id).is_some_and(|l| l.version >= u.version) {
                continue;
            }
            let expired = u.expires_at_ms <= now_ms;
            let lease = Lease {
                lease_id: u.lease_id.clone(),
                resource_id: u.resource_id,
                holder: u.holder,
                quantity: u.units.max(1),
                version: if expired { u.version.saturating_add(1) } else { u.version },
                granted_at_ms: u.created_at_ms,
                expires_at_ms: u.expires_at_ms,
                incident_id: u.incident_id,
                state: if expired { State::Expired } else { State::Active },
            };
            if expired {
                self.record(&lease);
            }
            self.leases.insert(lease.lease_id.clone(), lease);
        }
    }

    pub fn take_updates(&mut self) -> Vec<pb::AssignmentUpdate> {
        std::mem::take(&mut self.updates)
    }

    pub fn take_reconciliation(&mut self) -> Vec<ReconciliationRecord> {
        std::mem::take(&mut self.unreported_reconciliation)
    }

    pub fn reconciliation_history(&self) -> &[ReconciliationRecord] {
        &self.reconciliation
    }

    pub fn live(&self, now_ms: u64) -> Vec<EndedLease> {
        let mut v: Vec<EndedLease> = self
            .leases
            .values()
            .filter(|l| l.holds(now_ms))
            .map(|l| EndedLease {
                resource_id: l.resource_id,
                lease_id: l.lease_id.clone(),
                holder: l.holder,
                quantity: l.quantity,
                version: l.version,
            })
            .collect();
        v.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        v
    }

    /// Remaining time of a live lease, for the status line.
    pub fn remaining_ms(&self, lease_id: &str, now_ms: u64) -> Option<u64> {
        let lease = self.leases.get(lease_id)?;
        lease.holds(now_ms).then(|| lease.expires_at_ms.saturating_sub(now_ms))
    }

    fn busy_for(&self, resource_id: u64, now_ms: u64) -> u64 {
        self.leases
            .values()
            .filter(|l| l.resource_id == resource_id && l.holds(now_ms))
            .map(|l| l.expires_at_ms.saturating_sub(now_ms))
            .min()
            .unwrap_or(0)
    }

    fn note_stale(&mut self, lease: &Lease, attempted: u64, action: &'static str, now_ms: u64) {
        let record = ReconciliationRecord {
            lease_id: lease.lease_id.clone(),
            attempted_version: attempted,
            current_version: lease.version,
            action,
            recorded_at_ms: now_ms,
        };
        self.reconciliation.push(record.clone());
        self.unreported_reconciliation.push(record);
    }

    fn record(&mut self, lease: &Lease) {
        if self.owner_id == 0 {
            return;
        }
        self.updates.push(pb::AssignmentUpdate {
            request_id: Uuid::new_v4().to_string(),
            lease_id: lease.lease_id.clone(),
            resource_id: lease.resource_id,
            owner: self.owner_id,
            holder: lease.holder,
            incident_id: lease.incident_id,
            version: lease.version,
            state: match lease.state {
                State::Active => pb::LeaseState::Active,
                State::Expired => pb::LeaseState::Expired,
                State::Released => pb::LeaseState::Released,
                State::Revoked => pb::LeaseState::Revoked,
            } as i32,
            created_at_ms: lease.granted_at_ms,
            expires_at_ms: lease.expires_at_ms,
            units: lease.quantity,
        });
    }
}

impl Lease {
    fn holds(&self, now_ms: u64) -> bool {
        self.state == State::Active && now_ms < self.expires_at_ms
    }
}

fn resource_reply(status: pb::ResourceStatus, lease: Option<pb::Lease>, busy_for_ms: u64) -> pb::ResourceReply {
    pb::ResourceReply { status: status as i32, lease, busy_for_ms }
}

fn renew_reply(status: pb::RenewStatus, lease: Option<pb::Lease>) -> pb::RenewReply {
    pb::RenewReply { status: status as i32, lease }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manager() -> LeaseManager {
        let mut m = LeaseManager::new(10_001);
        m.add_offer(7, 1, DEFAULT_LEASE_MS);
        m
    }

    fn ask(from: u32, message: &str, duration_ms: u64) -> pb::ResourceRequest {
        pb::ResourceRequest {
            message_id: message.into(),
            from,
            resource_id: 7,
            quantity: 1,
            urgency: 5,
            duration_ms,
            ..Default::default()
        }
    }

    #[test]
    fn two_requests_at_once_first_is_granted_and_the_second_is_busy() {
        let mut m = manager();
        let first = m.request(&ask(10_002, "a", 4_000), 1_000);
        let second = m.request(&ask(10_003, "b", 4_000), 1_000);
        assert_eq!(first.status, pb::ResourceStatus::Granted as i32);
        assert_eq!(first.lease.unwrap().version, 1);
        assert_eq!(second.status, pb::ResourceStatus::RefusedBusy as i32);
        assert_eq!(second.busy_for_ms, 4_000);
        assert_eq!(m.free(7, 1_000), 0);
    }

    #[test]
    fn zero_duration_uses_the_default() {
        let mut m = manager();
        let req = ask(10_002, "same", 0);
        let first = m.request(&req, 0);
        assert_eq!(first.lease.as_ref().unwrap().duration_ms, DEFAULT_LEASE_MS);
    }

    #[test]
    fn a_stale_version_is_rejected_and_does_not_keep_the_units() {
        let mut m = manager();
        let lease = m.request(&ask(10_002, "a", 4_000), 0).lease.unwrap();
        m.release(&pb::ReleaseRequest { message_id: "x".into(), lease_id: lease.lease_id.clone(), version: 1 }, 100);
        assert_eq!(m.free(7, 100), 1, "released units are free");
        let stale = m.renew(
            &pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id.clone(), version: 1, duration_ms: 4_000 },
            200,
        );
        assert_eq!(stale.status, pb::RenewStatus::Stale as i32);
        let notes = m.take_reconciliation();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].action, "renew");
        assert_eq!(m.free(7, 200), 1, "the reconciliation record does not reserve a unit");
        let next = m.request(&ask(10_003, "b", 1_000), 200);
        assert_eq!(next.status, pb::ResourceStatus::Granted as i32);
    }

    #[test]
    fn expiry_frees_the_resource_and_records_an_update() {
        let mut m = manager();
        let lease = m.request(&ask(10_002, "a", 4_000), 1_000).lease.unwrap();
        assert!(m.expire(4_999).is_empty());
        let gone = m.expire(5_000);
        assert_eq!(gone[0].version, 2);
        assert_eq!(gone[0].lease_id, lease.lease_id);
        assert_eq!(m.free(7, 5_000), 1);
        let states: Vec<i32> = m.take_updates().into_iter().map(|u| u.state).collect();
        assert_eq!(states, vec![pb::LeaseState::Active as i32, pb::LeaseState::Expired as i32]);
    }

    #[test]
    fn multi_unit_expiry_restores_the_full_quantity_once() {
        let mut m = LeaseManager::new(10_001);
        m.add_offer(7, 5, DEFAULT_LEASE_MS);
        let mut req = ask(10_002, "multi", 4_000);
        req.quantity = 3;
        let lease = m.request(&req, 1_000).lease.unwrap();

        assert_eq!(m.free(7, 1_000), 2);
        assert_eq!(m.live(1_000)[0].quantity, 3);
        let ended = m.expire(5_000);
        assert_eq!(ended[0].quantity, 3);
        assert_eq!(m.free(7, 5_000), 5);
        assert!(m.expire(5_000).is_empty());

        let updates = m.take_updates();
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[0].lease_id, lease.lease_id);
        assert_eq!(updates.iter().map(|u| u.units).collect::<Vec<_>>(), vec![3, 3]);
        assert_eq!(
            updates.iter().map(|u| u.state).collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Expired as i32
            ]
        );
        assert!(
            m.take_updates().is_empty(),
            "a duplicate expiry adds no update"
        );
    }

    #[test]
    fn assignment_updates_preserve_quantity_across_grant_renew_release_and_expiry() {
        let mut m = LeaseManager::new(10_001);
        m.add_offer(7, 5, DEFAULT_LEASE_MS);
        let mut request = ask(10_002, "multi-lifecycle", 100);
        request.quantity = 3;
        let lease = m.request(&request, 0).lease.unwrap();
        m.renew(
            &pb::RenewRequest {
                message_id: "renew".into(),
                lease_id: lease.lease_id.clone(),
                version: 1,
                duration_ms: 100,
            },
            10,
        );
        m.release(
            &pb::ReleaseRequest {
                message_id: "release".into(),
                lease_id: lease.lease_id,
                version: 2,
            },
            20,
        );
        let lifecycle_updates = m.take_updates();
        assert_eq!(
            lifecycle_updates.iter().map(|u| u.units).collect::<Vec<_>>(),
            vec![3, 3, 3]
        );
        assert_eq!(
            lifecycle_updates.iter().map(|u| u.state).collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Active as i32,
                pb::LeaseState::Released as i32
            ]
        );

        let mut expiring = ask(10_003, "multi-expiry", 50);
        expiring.quantity = 2;
        let expiring_lease = m.request(&expiring, 30).lease.unwrap();
        assert_eq!(m.expire(80).len(), 1);
        let expiry_updates = m.take_updates();
        assert_eq!(expiry_updates.len(), 2);
        assert!(expiry_updates.iter().all(|u| u.units == 2));
        assert!(expiry_updates.iter().all(|u| u.lease_id == expiring_lease.lease_id));
        assert_eq!(
            expiry_updates.iter().map(|u| u.state).collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Expired as i32
            ]
        );
    }

    #[test]
    fn reload_restores_multiple_units_and_normalizes_legacy_zero_to_one() {
        let mut m = LeaseManager::new(10_001);
        m.add_offer(7, 5, DEFAULT_LEASE_MS);
        let multi = pb::AssignmentUpdate {
            lease_id: "multi".into(),
            resource_id: 7,
            owner: 10_001,
            holder: 10_002,
            version: 2,
            state: pb::LeaseState::Active as i32,
            expires_at_ms: 9_000,
            units: 3,
            ..Default::default()
        };
        let legacy = pb::AssignmentUpdate {
            lease_id: "legacy".into(),
            holder: 10_003,
            expires_at_ms: 9_000,
            units: 0,
            ..multi.clone()
        };

        m.reload_active(&[multi, legacy], 5_000);

        let live = m.live(5_000);
        assert_eq!(live.len(), 2);
        assert_eq!(
            live.iter()
                .map(|lease| (lease.lease_id.as_str(), lease.quantity))
                .collect::<Vec<_>>(),
            vec![("legacy", 1), ("multi", 3)]
        );
        assert_eq!(m.free(7, 5_000), 1);
    }

    #[test]
    fn repeated_old_renew_and_release_versions_do_not_mutate_the_lease_again() {
        let mut m = manager();
        let lease = m.request(&ask(10_002, "a", 8_000), 0).lease.unwrap();
        let renew = pb::RenewRequest {
            message_id: "renew".into(),
            lease_id: lease.lease_id.clone(),
            version: 1,
            duration_ms: 4_000,
        };
        assert_eq!(
            m.renew(&renew, 1_000).status,
            pb::RenewStatus::Granted as i32
        );
        assert_eq!(m.renew(&renew, 1_000).status, pb::RenewStatus::Stale as i32);
        assert_eq!(m.live(1_000)[0].version, 2);

        let release = pb::ReleaseRequest {
            message_id: "release".into(),
            lease_id: lease.lease_id,
            version: 2,
        };
        assert_eq!(
            m.release(&release, 1_000).status,
            pb::ReleaseStatus::Ok as i32
        );
        assert_eq!(
            m.release(&release, 1_000).status,
            pb::ReleaseStatus::Stale as i32
        );
        assert_eq!(m.free(7, 1_000), 1);
        let updates = m.take_updates();
        assert_eq!(
            updates.iter().map(|u| u.version).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            updates.iter().map(|u| u.state).collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Active as i32,
                pb::LeaseState::Released as i32
            ]
        );
    }

    #[test]
    fn reload_restores_only_an_active_lease_that_has_not_ended() {
        let mut m = manager();
        let live = pb::AssignmentUpdate {
            lease_id: "live".into(),
            resource_id: 7,
            owner: 10_001,
            holder: 10_002,
            version: 3,
            state: pb::LeaseState::Active as i32,
            created_at_ms: 1_000,
            expires_at_ms: 9_000,
            units: 1,
            ..Default::default()
        };
        let finished = pb::AssignmentUpdate {
            lease_id: "done".into(),
            expires_at_ms: 2_000,
            version: 2,
            ..live.clone()
        };
        let released = pb::AssignmentUpdate {
            lease_id: "rel".into(),
            state: pb::LeaseState::Released as i32,
            expires_at_ms: 9_000,
            version: 4,
            ..live.clone()
        };
        m.reload_active(&[finished, released, live], 5_000);
        let held = m.live(5_000);
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].lease_id, "live");
        assert_eq!(held[0].version, 3);
        assert_eq!(m.free(7, 5_000), 0);
    }

    #[test]
    fn renewal_adds_the_requested_extra_time_and_replies_with_time_left() {
        let mut m = manager();
        let lease = m.request(&ask(10_002, "a", 8_000), 0).lease.unwrap();
        let r = m.renew(
            &pb::RenewRequest { message_id: "r".into(), lease_id: lease.lease_id, version: 1, duration_ms: 4_000 },
            1_000,
        );
        let lease = r.lease.unwrap();
        assert_eq!(lease.version, 2);
        assert_eq!(lease.duration_ms, 11_000, "the 4 s extension is added to the original 8 s lease");
    }

    #[test]
    fn reload_expiry_records_a_new_cloud_version() {
        let mut m = manager();
        let expired = pb::AssignmentUpdate {
            lease_id: "expired".into(),
            resource_id: 7,
            owner: 10_001,
            holder: 10_002,
            version: 4,
            state: pb::LeaseState::Active as i32,
            created_at_ms: 1_000,
            expires_at_ms: 2_000,
            units: 1,
            ..Default::default()
        };
        m.reload_active(&[expired], 2_000);
        assert_eq!(m.free(7, 2_000), 1);
        let update = m.take_updates().pop().unwrap();
        assert_eq!((update.version, update.state), (5, pb::LeaseState::Expired as i32));
    }

    #[test]
    fn reconciliation_is_reported_once_and_remains_in_history() {
        let mut m = manager();
        let lease = m.request(&ask(10_002, "a", 4_000), 0).lease.unwrap();
        m.release(
            &pb::ReleaseRequest { message_id: "release".into(), lease_id: lease.lease_id.clone(), version: 1 },
            10,
        );
        m.renew(
            &pb::RenewRequest { message_id: "stale".into(), lease_id: lease.lease_id, version: 1, duration_ms: 1 },
            20,
        );
        assert_eq!(m.take_reconciliation().len(), 1);
        assert!(m.take_reconciliation().is_empty());
        assert_eq!(m.reconciliation_history().len(), 1);
        assert_eq!(m.free(7, 20), 1);
    }

    #[test]
    fn releasing_an_incident_frees_only_its_leases() {
        let mut m = manager();
        let mut tied = ask(10_002, "a", 4_000);
        tied.incident_id = Some(42);
        m.request(&tied, 0);
        m.request(&ask(10_003, "b", 4_000), 0);
        // quantity 1: the second is busy. Use a second unit.
        m.add_offer(8, 1, DEFAULT_LEASE_MS);
        let mut other = ask(10_004, "c", 4_000);
        other.resource_id = 8;
        other.incident_id = Some(99);
        m.request(&other, 0);
        assert_eq!(m.release_incident(42, 10).len(), 1);
        assert_eq!(m.free(7, 10), 1);
        assert_eq!(m.free(8, 10), 0, "a different incident stays lent");
        assert!(
            m.release_incident(42, 10).is_empty(),
            "a second TTL pass releases nothing"
        );
        let updates = m.take_updates();
        let ended = updates
            .iter()
            .find(|update| {
                update.incident_id == 42 && update.state == pb::LeaseState::Released as i32
            })
            .expect("incident release is propagated as a terminal assignment");
        assert_eq!(ended.version, 2);
        assert!(
            m.take_updates().is_empty(),
            "a repeated TTL pass emits no duplicate update"
        );
    }

    #[test]
    fn incident_release_and_lease_expiry_races_emit_one_terminal_update() {
        let mut expired_first = manager();
        let mut tied = ask(10_002, "expired-first", 1_000);
        tied.incident_id = Some(42);
        expired_first.request(&tied, 0);
        assert_eq!(expired_first.expire(1_000).len(), 1);
        assert!(expired_first.release_incident(42, 1_000).is_empty());
        assert_eq!(
            expired_first
                .take_updates()
                .iter()
                .map(|update| update.state)
                .collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Expired as i32
            ]
        );

        let mut incident_first = manager();
        let mut tied = ask(10_002, "incident-first", 1_000);
        tied.incident_id = Some(42);
        incident_first.request(&tied, 0);
        assert_eq!(incident_first.release_incident(42, 999).len(), 1);
        assert!(incident_first.expire(1_000).is_empty());
        assert_eq!(
            incident_first
                .take_updates()
                .iter()
                .map(|update| update.state)
                .collect::<Vec<_>>(),
            vec![
                pb::LeaseState::Active as i32,
                pb::LeaseState::Released as i32
            ]
        );
    }
}
