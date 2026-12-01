//! Tests of `assignments.rs` (D-20): the fake gateway for the backup.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::{SharedStateConfig, StateBackend};
use common::pb;

use super::*;
use crate::fake_s3::FakeS3;

fn update(lease: &str, resource_id: u64, version: u64, state: pb::LeaseState) -> pb::AssignmentUpdate {
    pb::AssignmentUpdate {
        request_id: format!("u-{lease}-{version}"),
        lease_id: lease.into(),
        resource_id,
        holder: 10_002,
        incident_id: Some(7),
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
    assert_eq!(ids(s.active(&[501])), vec!["L1", "L4"]);
    assert_eq!(ids(s.active(&[501, 502])), vec!["L1", "L3", "L4"]);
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
    assert_eq!(fresh.active(&[501, 502]).len(), 1, "only L2 is active");
}
