//! P4, #97 (design B): the free client offers the planner may plan over.
//!
//! Built from this node's own memory only (no storage call on the submit path):
//!
//! * the directory (`memory_first.rs`): registrations live by THIS node's receipt time (its
//!   presence view for the stored epoch), never `Registration.expires_at_ms`, and not suspected;
//! * the lease records (`assignments.rs`, fed by the owners' AssignmentUpdates, #96): the units
//!   of every ACTIVE lease, per (owner, resource_id), are subtracted. State only: the owner's
//!   `expires_at_ms` is another machine's clock and is never compared.
//!
//! An offer is keyed by (owner, resource_id): two owners may use the same id and both appear.
//! Nothing is returned until BOTH stores are ready (the directory rebuilt, the lease backup
//! loaded): a half-built view could name a leased offer as free. Nor until the cloud's own
//! resource ids are known: they come from what this node's store actually holds (read once at
//! start, `set_cloud_ids`), never from a default list. In the final system (#100) the store
//! seeds nothing, so the set is empty and no offer is skipped as a clash.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};

use common::conversions::resource_from_pb;
use common::domain::{Resource, ResourceId};
use common::pb;

use crate::assignments::AssignmentStore;
use crate::memory_first::MemoryFirstStore;

pub struct PlannerOffers {
    directory: Arc<MemoryFirstStore>,
    assignments: Arc<AssignmentStore>,
    /// The cloud's own resource ids (owner 0), as this node's store holds them; unset until read.
    /// An offer with one of these ids is skipped: the planner and the claims key on the id alone.
    cloud_ids: OnceLock<HashSet<ResourceId>>,
    /// (owner, resource_id) already logged as skipped, so each is logged once, not per Submit.
    logged: Mutex<HashSet<(u32, ResourceId)>>,
}

impl PlannerOffers {
    /// Returns nothing until `set_cloud_ids` has been called.
    pub fn new(directory: Arc<MemoryFirstStore>, assignments: Arc<AssignmentStore>) -> Self {
        PlannerOffers { directory, assignments, cloud_ids: OnceLock::new(), logged: Mutex::new(HashSet::new()) }
    }

    /// The ids of the resources this node's store holds (owner 0): the ones it loaded or seeded
    /// at start, empty with no cloud resources. Set once; a later call changes nothing.
    pub fn set_cloud_ids(&self, ids: impl IntoIterator<Item = ResourceId>) {
        let _ = self.cloud_ids.set(ids.into_iter().collect());
    }

    /// The free client offers at `now_ms` (this node's clock, unix ms), sorted by
    /// (resource id, owner). Each is a `Resource` with `owner` = the offering client's id,
    /// `quantity` = units not held by an ACTIVE lease, `location` = the offer's zone (else the
    /// client's zone), `lease_expiry` = 0. Skipped: offers marked not available, with nothing
    /// left, with an id of a cloud resource, or that are not valid (type unspecified, bad zone).
    /// Empty until both stores are ready and the cloud ids are known.
    pub fn offers_for_planning(&self, now_ms: u64) -> Vec<Resource> {
        let Some(cloud_ids) = self.cloud_ids.get() else { return Vec::new() };
        if !self.directory.is_ready() || !self.assignments.is_loaded() {
            return Vec::new();
        }
        let leased = self.assignments.active_units();
        let mut seen: HashSet<(u32, ResourceId)> = HashSet::new();
        let mut out = Vec::new();
        for reg in self.directory.live_unsuspected(now_ms) {
            let owner = reg.client_id; // not offer.owner: the client sets that one
            for offer in &reg.offers {
                let key = (owner, offer.resource_id);
                if !seen.insert(key) {
                    self.log_once(key, "the same resource id twice in one registration; the first kept");
                    continue;
                }
                if cloud_ids.contains(&offer.resource_id) {
                    self.log_once(key, "id clashes with a cloud resource (owner 0); offer skipped");
                    continue;
                }
                if !offer.available {
                    continue;
                }
                let left = offer.quantity.saturating_sub(leased.get(&key).copied().unwrap_or(0));
                if left == 0 {
                    continue;
                }
                let r = pb::Resource {
                    id: offer.resource_id,
                    resource_type: offer.resource_type,
                    quantity: left,
                    available: true,
                    location: offer.location.or(reg.zone),
                    lease_expiry_ms: 0,
                    owner,
                    lease_duration_ms: offer.lease_ms,
                };
                match resource_from_pb(r) {
                    Ok(r) => out.push(r),
                    Err(reason) => self.log_once(key, &format!("not a valid offer ({reason}); skipped")),
                }
            }
        }
        out.sort_by_key(|r| (r.id, r.owner));
        out
    }

    fn log_once(&self, (owner, resource_id): (u32, ResourceId), why: &str) {
        if self.logged.lock().unwrap().insert((owner, resource_id)) {
            tracing::warn!(owner, resource_id, "planner offers: {why}");
        }
    }
}

/// Design B (#100): what the planner sees is the cloud's own resources plus the free client
/// offers this node knows of. Called on the Submit path and by the dispatcher, after the
/// snapshot. Returns how many offers were added (0 until `PlannerOffers` is ready).
pub fn add_client_offers(state: &crate::state::NodeState, snapshot: &mut common::domain::Snapshot, now_ms: u64) -> usize {
    let Some(offers) = state.planner_offers.get() else { return 0 };
    let free = offers.offers_for_planning(now_ms);
    let added = free.len();
    snapshot.resources.extend(free);
    added
}

/// The PLAN row's `detail`: resources the plan names from the cloud and from clients, and the
/// client offers it could choose from. Spaces, not commas: the request log is a CSV.
pub fn plan_detail(plan: &common::domain::Plan, offers: usize) -> String {
    let clients = plan.assignments.iter().filter(|a| a.owner != 0).count();
    format!("cloud={} clients={clients} offers={offers}", plan.assignments.len() - clients)
}

#[cfg(test)]
#[path = "planner_offers_tests.rs"]
mod tests;
