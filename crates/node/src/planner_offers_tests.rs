//! Tests of `planner_offers.rs` (#97): the real stores, filled through their real paths
//! (`MemoryFirstStore::put`, `AssignmentStore::record`).

use std::sync::Arc;

use common::domain::Resource;
use common::pb;

use super::*;
use crate::directory::DirectoryStore;

const NOW: u64 = 1_000_000;
/// `Times::default().lease_ms`: a registration put at NOW is live until NOW + LEASE.
const LEASE: u64 = 30_000;

fn offer(resource_id: u64, quantity: u32) -> pb::Offer {
    pb::Offer {
        resource_id,
        owner: 0, // ignored: the owner is the registration's client_id
        resource_type: pb::ResourceType::Ambulance as i32,
        quantity,
        available: true,
        location: Some(pb::Zone { x: 1, y: 2 }),
        lease_ms: 10_000,
    }
}

fn reg(client_id: u32, offers: Vec<pb::Offer>) -> pb::Registration {
    pb::Registration {
        client_id,
        role: "test".into(),
        zone: Some(pb::Zone { x: 0, y: 0 }),
        endpoint: "127.0.0.1:1".into(),
        offers,
        epoch: 1,
        expires_at_ms: 0, // never read: a registration is live by this node's receipt time
        suspect: None,
    }
}

fn lease(lease_id: &str, owner: u32, resource_id: u64, units: u32, state: pb::LeaseState) -> pb::AssignmentUpdate {
    pb::AssignmentUpdate {
        request_id: format!("r-{lease_id}"),
        lease_id: lease_id.into(),
        resource_id,
        owner,
        holder: 99,
        incident_id: 7,
        version: 1,
        state: state as i32,
        created_at_ms: 0,
        expires_at_ms: 1, // the owner's clock, long past: must not matter (state only)
        units,
    }
}

/// A ready directory holding `regs` (put at NOW) and a lease store holding `leases`, loaded
/// only when `loaded`.
async fn offers(regs: Vec<pb::Registration>, leases: Vec<pb::AssignmentUpdate>, loaded: bool, cloud: &[u64]) -> PlannerOffers {
    let dir = Arc::new(MemoryFirstStore::new());
    for r in regs {
        assert!(dir.put(r, None, NOW).await.unwrap());
    }
    let asg = Arc::new(AssignmentStore::new(None));
    for l in leases {
        asg.record(l);
    }
    if loaded {
        asg.load_backup().await.unwrap();
    }
    let p = PlannerOffers::new(dir, asg);
    p.set_cloud_ids(cloud.iter().copied());
    p
}

fn keys(rs: &[Resource]) -> Vec<(u32, u64, u32)> {
    rs.iter().map(|r| (r.owner, r.id, r.quantity)).collect()
}

#[tokio::test]
async fn two_owners_one_leased_only_the_free_offer() {
    let p = offers(
        vec![reg(11, vec![offer(1101, 1)]), reg(12, vec![offer(1201, 1)])],
        vec![lease("a", 11, 1101, 1, pb::LeaseState::Active)],
        true,
        &[],
    )
    .await;
    let got = p.offers_for_planning(NOW + 1);
    assert_eq!(keys(&got), vec![(12, 1201, 1)]);
    let r = &got[0];
    assert_eq!((r.location.x, r.location.y, r.available, r.lease_expiry), (1, 2, true, 0));
    assert_eq!(r.rtype, common::domain::ResourceType::Ambulance);
}

#[tokio::test]
async fn same_id_two_owners_both_listed_and_a_lease_touches_only_its_owner() {
    let regs = || vec![reg(11, vec![offer(500, 1)]), reg(12, vec![offer(500, 1)])];
    let p = offers(regs(), vec![], true, &[]).await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 500, 1), (12, 500, 1)]);

    let p = offers(regs(), vec![lease("a", 12, 500, 1, pb::LeaseState::Active)], true, &[]).await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 500, 1)]);
}

#[tokio::test]
async fn units_are_subtracted_and_zero_counts_as_one() {
    let p = offers(
        vec![reg(11, vec![offer(1101, 3), offer(1102, 3)])],
        vec![
            lease("a", 11, 1101, 2, pb::LeaseState::Active),
            lease("b", 11, 1102, 0, pb::LeaseState::Active), // an older sender: 1 unit
        ],
        true,
        &[],
    )
    .await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 1101, 1), (11, 1102, 2)]);
}

#[tokio::test]
async fn ended_leases_free_the_units_and_a_fully_leased_offer_is_dropped() {
    let p = offers(
        vec![reg(11, vec![offer(1101, 2), offer(1102, 1)])],
        vec![
            lease("a", 11, 1101, 1, pb::LeaseState::Released),
            lease("b", 11, 1101, 1, pb::LeaseState::Expired),
            lease("c", 11, 1101, 1, pb::LeaseState::Revoked),
            lease("d", 11, 1102, 1, pb::LeaseState::Active),
        ],
        true,
        &[],
    )
    .await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 1101, 2)]);
}

#[tokio::test]
async fn expired_registration_contributes_nothing() {
    let p = offers(vec![reg(11, vec![offer(1101, 1)])], vec![], true, &[]).await;
    assert_eq!(p.offers_for_planning(NOW + LEASE - 1).len(), 1);
    assert!(p.offers_for_planning(NOW + LEASE).is_empty()); // live until NOW + LEASE, exclusive
}

#[tokio::test]
async fn stored_expiry_is_never_read() {
    // The stored expires_at_ms says long gone (another machine's clock): still live here.
    let mut r = reg(11, vec![offer(1101, 1)]);
    r.expires_at_ms = 1;
    let p = offers(vec![r], vec![], true, &[]).await;
    assert_eq!(p.offers_for_planning(NOW + 1).len(), 1);
}

#[tokio::test]
async fn suspect_registration_contributes_nothing() {
    let mut s = reg(11, vec![offer(1101, 1)]);
    s.suspect = Some(pb::Suspect { reporter: 12, reported_at_ms: NOW, reported_epoch: 1 });
    let p = offers(vec![s, reg(12, vec![offer(1201, 1)])], vec![], true, &[]).await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(12, 1201, 1)]);
}

#[tokio::test]
async fn cloud_id_clash_is_skipped() {
    let p = offers(vec![reg(11, vec![offer(3, 1), offer(1101, 1)])], vec![], true, &[1, 2, 3]).await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 1101, 1)]);
}

#[tokio::test]
async fn backup_not_loaded_returns_nothing() {
    let p = offers(vec![reg(11, vec![offer(1101, 1)])], vec![], false, &[]).await;
    assert!(p.offers_for_planning(NOW + 1).is_empty());
}

#[tokio::test]
async fn directory_not_ready_returns_nothing() {
    let asg = Arc::new(AssignmentStore::new(None));
    asg.load_backup().await.unwrap();
    let dir = Arc::new(MemoryFirstStore::unready(None, crate::memory_first::Times::default()));
    let p = PlannerOffers::new(dir, asg);
    p.set_cloud_ids([]);
    assert!(p.offers_for_planning(NOW).is_empty());
}

#[tokio::test]
async fn no_cloud_resources_a_default_looking_id_is_returned() {
    // The final system (#100): the store holds no cloud resources, so ids 1..=10 (what the
    // default seed would use) are ordinary client offers.
    let p = offers(vec![reg(11, vec![offer(3, 1), offer(10, 1)])], vec![], true, &[]).await;
    assert_eq!(keys(&p.offers_for_planning(NOW + 1)), vec![(11, 3, 1), (11, 10, 1)]);
}

#[tokio::test]
async fn cloud_ids_not_known_yet_returns_nothing() {
    let dir = Arc::new(MemoryFirstStore::new());
    assert!(dir.put(reg(11, vec![offer(1101, 1)]), None, NOW).await.unwrap());
    let asg = Arc::new(AssignmentStore::new(None));
    asg.load_backup().await.unwrap();
    let p = PlannerOffers::new(dir, asg);
    assert!(p.offers_for_planning(NOW + 1).is_empty());
    p.set_cloud_ids([]);
    assert_eq!(p.offers_for_planning(NOW + 1).len(), 1);
}

#[tokio::test]
async fn invalid_or_unavailable_offers_are_skipped_and_zone_falls_back() {
    let mut unspecified = offer(1101, 1);
    unspecified.resource_type = pb::ResourceType::Unspecified as i32;
    let mut off = offer(1102, 1);
    off.available = false;
    let mut no_zone = offer(1103, 1);
    no_zone.location = None;
    let p = offers(vec![reg(11, vec![unspecified, off, no_zone])], vec![], true, &[]).await;
    let got = p.offers_for_planning(NOW + 1);
    assert_eq!(keys(&got), vec![(11, 1103, 1)]);
    assert_eq!((got[0].location.x, got[0].location.y), (0, 0)); // the client's zone
}
