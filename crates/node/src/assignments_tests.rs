//! Tests of `assignments.rs` (D-20, D-29: P1's AssignmentUpdate with `owner`): the fake gateway
//! for the backup. UpdateAssignment through the Directory service: `directory_service.rs` tests.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::{SharedStateConfig, StateBackend};
use common::pb;

use super::*;
use crate::fake_s3::FakeS3;

/// Resource 501 is owned by client 10_001, 502 by 10_002 (owner = 10_000 + resource_id - 500).
pub(crate) fn update(lease: &str, resource_id: u64, version: u64, state: pb::LeaseState) -> pb::AssignmentUpdate {
    pb::AssignmentUpdate {
        request_id: format!("u-{lease}-{version}"),
        lease_id: lease.into(),
        resource_id,
        owner: (10_000 + resource_id - 500) as u32,
        holder: 10_009,
        incident_id: 7,
        version,
        state: state as i32,
        created_at_ms: 1_000,
        expires_at_ms: 11_000 + version,
    }
}

async fn s3(fake: &FakeS3, bucket: &str) -> Arc<S3Store> {
    let cfg = SharedStateConfig {
        backend: StateBackend::S3,
        endpoint: fake.endpoint.clone(),
        bucket: bucket.into(),
        ..SharedStateConfig::default()
    };
    Arc::new(S3Store::connect(&cfg, Vec::new()).await.unwrap())
}

#[test]
fn the_highest_version_is_kept_whatever_the_arrival_order() {
    use pb::LeaseState::*;
    let versions = [(1, Active), (2, Active), (3, Released), (4, Active), (5, Expired)];
    // Every one of the 120 orders ends with version 5.
    fn perms(rest: Vec<usize>) -> Vec<Vec<usize>> {
        if rest.is_empty() {
            return vec![vec![]];
        }
        let mut out = Vec::new();
        for (k, &first) in rest.iter().enumerate() {
            let mut others = rest.clone();
            others.remove(k);
            for mut p in perms(others) {
                p.insert(0, first);
                out.push(p);
            }
        }
        out
    }
    let orders = perms((0..versions.len()).collect());
    assert_eq!(orders.len(), 120);
    for order in orders {
        let s = AssignmentStore::new(None);
        for &i in &order {
            let (v, st) = versions[i];
            s.record(update("L1", 501, v, st));
        }
        let all = s.audit();
        assert_eq!((all.len(), all[0].version, all[0].state), (1, 5, Expired as i32), "order {order:?}");
    }
    // A repeat of the same version changes nothing.
    let s = AssignmentStore::new(None);
    assert_eq!(s.record(update("L1", 501, 2, Active)), (true, 2));
    let mut other = update("L1", 501, 2, Released);
    other.request_id = "retry".into();
    assert_eq!(s.record(other), (false, 2));
    assert_eq!(s.audit()[0].state, Active as i32);
}

#[test]
fn active_is_what_the_owner_last_said_never_judged_by_time() {
    use pb::LeaseState::*;
    let s = AssignmentStore::new(None);
    s.record(update("L1", 501, 1, Active));
    s.record(update("L2", 501, 3, Released));
    s.record(update("L3", 502, 1, Active));
    let mut long_expired = update("L4", 501, 1, Active);
    long_expired.expires_at_ms = 1; // the owner's clock: not judged here
    s.record(long_expired);
    let ids = |v: Vec<pb::AssignmentUpdate>| v.into_iter().map(|u| u.lease_id).collect::<Vec<_>>();
    assert_eq!(ids(s.active(10_001)), vec!["L1", "L4"], "by owner");
    assert_eq!(ids(s.active(10_002)), vec!["L3"]);
    assert!(s.active(10_009).is_empty(), "the holder is not the owner");
    assert_eq!(ids(s.audit()), vec!["L1", "L2", "L3", "L4"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_backup_moves_forward_only_and_a_restarted_node_reloads_it() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let a = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg").await)));
    a.set_ready();
    a.spawn_backup();
    a.record(update("L1", 501, 2, Active));
    a.record(update("L2", 502, 1, Active));
    // Another node writes a higher version of L1 to the storage directly.
    let b = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg").await)));
    b.set_ready();
    b.spawn_backup();
    b.record(update("L1", 501, 4, Released));
    // A late lower version through a: must not move the stored copy back.
    a.record(update("L1", 501, 3, Active));
    let fresh = AssignmentStore::new(Some(s3(&fake, "asg").await));
    let t = Instant::now();
    loop {
        let f = AssignmentStore::new(Some(s3(&fake, "asg").await));
        f.load_backup().await.unwrap();
        let all = f.audit();
        if all.len() == 2 && all[0].version == 4 {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(5), "backup not written: {all:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await; // let a's late write run
    assert_eq!(fresh.load_backup().await.unwrap(), 2);
    let all = fresh.audit();
    assert_eq!((all[0].lease_id.as_str(), all[0].version, all[0].state), ("L1", 4, Released as i32));
    assert_eq!((all[0].owner, all[0].holder, all[0].incident_id), (10_001, 10_009, 7), "fields survive the backup");
    assert!(fresh.active(10_001).is_empty(), "L1 was released");
    assert_eq!(fresh.active(10_002).len(), 1, "only L2 is active");
}

/// D-29: a record backed up before `owner` existed (and with no incident) still loads: owner 0
/// (the audit shows it; no owner's reload does), incident 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_written_before_the_owner_field_still_loads() {
    let fake = FakeS3::start().await;
    let s3 = s3(&fake, "asg-old").await;
    let old = serde_json::json!({
        "request_id": "u-old", "lease_id": "L9", "resource_id": 501, "holder": 10_009,
        "incident_id": null, "version": 3, "state": pb::LeaseState::Active as i32,
        "created_at_ms": 1_000, "expires_at_ms": 2_000
    });
    assert!(matches!(s3.put(&key("L9"), &old, Cond::IfAbsent).await.unwrap(), Put::Done(_)));
    let f = AssignmentStore::new(Some(s3));
    assert_eq!(f.load_backup().await.unwrap(), 1);
    let all = f.audit();
    assert_eq!((all[0].owner, all[0].incident_id, all[0].version), (0, 0, 3));
    assert!(f.active(10_001).is_empty());
}

#[tokio::test]
async fn audit_is_unavailable_until_ready_and_returns_owner_tombstones() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let store = Arc::new(AssignmentStore::new(Some(s3(&fake, "audit-ready").await)));
    let service = AssignmentService::new(store.clone());
    let request = || tonic::Request::new(pb::AuditAssignmentsRequest { owner: 10_001 });

    fake.set_down(true);
    assert!(store.load_backup().await.is_err());
    let unavailable =
        <AssignmentService as pb::assignments_server::Assignments>::audit_assignments(
            &service,
            request(),
        )
        .await
        .unwrap_err();
    assert_eq!(unavailable.code(), tonic::Code::Unavailable);

    fake.set_down(false);
    store.load_backup().await.unwrap();
    store.record(update("L1", 501, 1, Active));
    store.record(update("L2", 501, 2, Released));
    store.record(update("L3", 502, 1, Active));
    store.set_ready();

    let records = <AssignmentService as pb::assignments_server::Assignments>::audit_assignments(
        &service,
        request(),
    )
    .await
    .unwrap()
    .into_inner()
    .records;
    assert_eq!(
        records
            .iter()
            .map(|record| record.lease_id.as_str())
            .collect::<Vec<_>>(),
        vec!["L1", "L2"]
    );
    assert_eq!(records[1].state, Released as i32);
}

#[test]
fn an_update_needs_its_owner() {
    let mut u = update("L1", 501, 1, pb::LeaseState::Active);
    assert!(check(&u).is_ok());
    u.owner = 0;
    assert_eq!(check(&u).unwrap_err().code(), tonic::Code::InvalidArgument);
}
