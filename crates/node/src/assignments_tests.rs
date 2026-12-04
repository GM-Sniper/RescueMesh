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
        units: 1,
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
    a.spawn_backup();
    a.record(update("L1", 501, 2, Active));
    a.record(update("L2", 502, 1, Active));
    // Another node writes a higher version of L1 to the storage directly.
    let b = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg").await)));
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
    assert_eq!(fresh.load_backup().await.unwrap(), (2, 0));
    let all = fresh.audit();
    assert_eq!((all[0].lease_id.as_str(), all[0].version, all[0].state), ("L1", 4, Released as i32));
    assert_eq!((all[0].owner, all[0].holder, all[0].incident_id), (10_001, 10_009, 7), "fields survive the backup");
    assert!(fresh.active(10_001).is_empty(), "L1 was released");
    assert_eq!(fresh.active(10_002).len(), 1, "only L2 is active");
}

#[test]
fn an_update_needs_its_owner() {
    let mut u = update("L1", 501, 1, pb::LeaseState::Active);
    assert!(check(&u).is_ok());
    u.owner = 0;
    assert_eq!(check(&u).unwrap_err().code(), tonic::Code::InvalidArgument);
}

const NOT_LOADED: &str = "assignment backup not loaded";
const FIRST: Duration = Duration::from_millis(20);
const CAP: Duration = Duration::from_millis(100);

type Reply = Result<Vec<pb::AssignmentUpdate>, Status>;

async fn audit_call(store: &Arc<AssignmentStore>) -> Reply {
    audit_of(store, 0).await
}

/// `AuditAssignments(owner)`; 0 = every record.
async fn audit_of(store: &Arc<AssignmentStore>, owner: u32) -> Reply {
    use pb::assignments_server::Assignments;
    let svc = AssignmentService::new(store.clone());
    svc.audit_assignments(Request::new(pb::AuditAssignmentsRequest { owner })).await.map(|r| r.into_inner().records)
}

async fn active_call(store: &Arc<AssignmentStore>, owner: u32) -> Reply {
    use pb::assignments_server::Assignments;
    let svc = AssignmentService::new(store.clone());
    svc.active_assignments(Request::new(pb::ActiveAssignmentsRequest { owner })).await.map(|r| r.into_inner().records)
}

fn assert_not_loaded(r: Reply) {
    let e = r.expect_err("a node that has not loaded its backup must not answer");
    assert_eq!((e.code(), e.message()), (tonic::Code::Unavailable, NOT_LOADED));
}

/// Waits for the first OK audit.
async fn audit_when_loaded(store: &Arc<AssignmentStore>) -> Vec<pb::AssignmentUpdate> {
    let t = Instant::now();
    loop {
        match audit_call(store).await {
            Ok(r) => return r,
            Err(e) => assert!(t.elapsed() < Duration::from_secs(10), "never loaded: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Writes `u` to the storage as a node would, without a node.
async fn store_copy(s3: &S3Store, u: &pb::AssignmentUpdate) {
    AssignmentStore::write(s3, u).await.unwrap();
}

/// Writes any bytes at `assignments/<name>`.
async fn store_bytes(fake: &FakeS3, bucket: &str, name: &str, body: &str) {
    let url = format!("{}/{bucket}/assignments/{name}", fake.endpoint);
    assert!(fake.client.put(url).header("if-none-match", "*").body(body.to_string()).send().await.unwrap().status().is_success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_the_storage_down_at_start_the_reads_are_unavailable_until_the_backup_loads() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let gw = s3(&fake, "asg-down").await;
    store_copy(&gw, &update("L1", 501, 3, Active)).await;
    fake.set_down(true);
    let node = Arc::new(AssignmentStore::new(Some(gw)));
    node.spawn_load(FIRST, CAP);
    // Long enough for several failed tries.
    for _ in 0..10 {
        assert_not_loaded(audit_call(&node).await);
        assert_not_loaded(active_call(&node, 10_001).await);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    fake.set_down(false);
    assert_eq!(audit_when_loaded(&node).await, vec![update("L1", 501, 3, Active)]);
    assert_eq!(active_call(&node, 10_001).await.unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_storage_loads_as_ok_and_empty() {
    let fake = FakeS3::start().await;
    let node = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-empty").await)));
    assert_not_loaded(audit_call(&node).await);
    node.spawn_load(FIRST, CAP);
    assert!(audit_when_loaded(&node).await.is_empty());
    assert!(active_call(&node, 10_001).await.unwrap().is_empty());
    // Without a storage there is nothing to load.
    let memory = Arc::new(AssignmentStore::new(None));
    memory.spawn_load(FIRST, CAP);
    assert!(audit_when_loaded(&memory).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_records_are_skipped_the_others_load_and_all_stay_in_the_storage() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let gw = s3(&fake, "asg-bad").await;
    store_copy(&gw, &update("L1", 501, 1, Active)).await;
    store_copy(&gw, &update("L2", 502, 2, Released)).await;
    let mut unknown = update("B-status", 501, 4, Active);
    unknown.state = 99;
    store_copy(&gw, &unknown).await;
    let mut unspecified = update("B-unspecified", 501, 4, Active);
    unspecified.state = 0;
    store_copy(&gw, &unspecified).await;
    let mut zero = update("B-version", 501, 1, Active);
    zero.version = 0;
    store_copy(&gw, &zero).await;
    store_bytes(&fake, "asg-bad", "B-notjson", "not json {").await;
    store_bytes(&fake, "asg-bad", "B-fields", r#"{"lease_id":"B-fields","version":2}"#).await;
    // The format before D-29: no owner, so no owner could ever reload it.
    store_bytes(
        &fake,
        "asg-bad",
        "B-old",
        r#"{"request_id":"u-old","lease_id":"B-old","resource_id":501,"holder":10009,"incident_id":null,"version":3,"state":1,"created_at_ms":1000,"expires_at_ms":2000}"#,
    )
    .await;
    let before = fake.objects("asg-bad", "assignments/");
    assert_eq!(before.len(), 8);

    let node = Arc::new(AssignmentStore::new(Some(gw.clone())));
    node.spawn_load(FIRST, CAP);
    let ids: Vec<String> = audit_when_loaded(&node).await.into_iter().map(|u| u.lease_id).collect();
    assert_eq!(ids, vec!["L1", "L2"]);
    assert_eq!(AssignmentStore::new(Some(gw)).load_backup().await.unwrap(), (2, 6), "loaded, skipped");
    assert_eq!(fake.objects("asg-bad", "assignments/"), before, "skipped, never deleted or rewritten");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_before_the_load_is_not_overwritten_by_an_older_stored_version() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let gw = s3(&fake, "asg-early").await;
    store_copy(&gw, &update("L1", 501, 2, Active)).await;
    store_copy(&gw, &update("L2", 502, 5, Released)).await;
    fake.set_down(true);
    let node = Arc::new(AssignmentStore::new(Some(gw)));
    // No spawn_backup: the storage keeps the old copies, so the load's merge decides.
    node.spawn_load(FIRST, CAP);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(node.record(update("L1", 501, 3, Released)), (true, 3), "newer than stored");
    assert_eq!(node.record(update("L2", 502, 1, Active)), (true, 1), "older than stored: not known yet");
    assert_not_loaded(audit_call(&node).await);
    fake.set_down(false);
    let got: Vec<(String, u64, i32)> = audit_when_loaded(&node).await.into_iter().map(|u| (u.lease_id, u.version, u.state)).collect();
    assert_eq!(got, vec![("L1".into(), 3, Released as i32), ("L2".into(), 5, Released as i32)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_keeps_released_and_expired_leases_after_a_restart() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let first = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-audit").await)));
    first.spawn_load(FIRST, CAP);
    audit_when_loaded(&first).await;
    first.spawn_backup();
    // A lease_id with characters that mean something in a URL still comes back.
    let odd = "L ?#%&+/x";
    first.record(update("L1", 501, 1, Active));
    first.record(update("L1", 501, 2, Released));
    first.record(update("L2", 502, 1, Active));
    first.record(update("L2", 502, 2, Expired));
    first.record(update(odd, 501, 1, Revoked));
    let want = vec![(odd.to_string(), 1, Revoked as i32), ("L1".into(), 2, Released as i32), ("L2".into(), 2, Expired as i32)];
    let brief = |v: Vec<pb::AssignmentUpdate>| v.into_iter().map(|u| (u.lease_id, u.version, u.state)).collect::<Vec<_>>();
    assert_eq!(brief(audit_call(&first).await.unwrap()), want, "every status");
    // Restart: a new node on the same storage.
    let t = Instant::now();
    loop {
        let node = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-audit").await)));
        node.spawn_load(FIRST, CAP);
        let got = brief(audit_when_loaded(&node).await);
        if got == want {
            assert!(active_call(&node, 10_001).await.unwrap().is_empty(), "none of them is active");
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(5), "after a restart: {got:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(fake.objects("asg-audit", "assignments/").len(), 3, "one object per lease, none removed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_of_one_owner_has_every_state_of_its_leases_and_nobody_elses() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let first = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-owner").await)));
    assert_not_loaded(audit_of(&first, 10_001).await);
    first.spawn_load(FIRST, CAP);
    audit_when_loaded(&first).await;
    first.spawn_backup();
    first.record(update("L1", 501, 1, Active));
    first.record(update("L1", 501, 2, Released));
    first.record(update("L2", 501, 3, Expired));
    first.record(update("L3", 501, 1, Active));
    first.record(update("L4", 502, 1, Active)); // another owner's
    first.record(update("L5", 502, 2, Released));
    let brief = |v: Vec<pb::AssignmentUpdate>| v.into_iter().map(|u| (u.lease_id, u.version, u.state)).collect::<Vec<_>>();
    let mine = vec![("L1".to_string(), 2, Released as i32), ("L2".into(), 3, Expired as i32), ("L3".into(), 1, Active as i32)];
    let theirs = vec![("L4".to_string(), 1, Active as i32), ("L5".into(), 2, Released as i32)];
    assert_eq!(brief(audit_of(&first, 10_001).await.unwrap()), mine);
    assert_eq!(brief(audit_of(&first, 10_002).await.unwrap()), theirs);
    assert!(audit_of(&first, 10_009).await.unwrap().is_empty(), "the holder is not the owner");
    assert_eq!(brief(audit_call(&first).await.unwrap()), [mine.clone(), theirs].concat(), "no owner: every record");
    // The same from a restarted node.
    let t = Instant::now();
    loop {
        let node = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-owner").await)));
        node.spawn_load(FIRST, CAP);
        audit_when_loaded(&node).await;
        let got = brief(audit_of(&node, 10_001).await.unwrap());
        if got == mine {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(5), "after a restart: {got:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A stored object the load skips does not block its lease for good: the next valid update (higher
/// than anything the node holds for it) replaces it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_valid_update_replaces_an_unreadable_stored_object() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let gw = s3(&fake, "asg-replace").await;
    store_bytes(&fake, "asg-replace", "L8", "not json {").await;
    let mut unknown = update("L9", 501, 9, Active);
    unknown.state = 99;
    store_copy(&gw, &unknown).await;
    let node = Arc::new(AssignmentStore::new(Some(gw.clone())));
    assert_eq!(node.load_backup().await.unwrap(), (0, 2), "loaded, skipped");
    node.spawn_backup();
    assert_eq!(node.record(update("L8", 501, 1, Active)), (true, 1));
    assert_eq!(node.record(update("L9", 501, 3, Released)), (true, 3));
    let want = vec![("L8".to_string(), 1, Active as i32), ("L9".into(), 3, Released as i32)];
    let t = Instant::now();
    loop {
        let fresh = Arc::new(AssignmentStore::new(Some(gw.clone())));
        let counts = fresh.load_backup().await.unwrap();
        let got: Vec<_> = fresh.audit().into_iter().map(|u| (u.lease_id, u.version, u.state)).collect();
        if counts == (2, 0) && got == want {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(5), "not replaced in the storage: {counts:?} {got:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `units` (how many units a lease lends) survives memory, the backup, a reload and both reads;
/// 0 (an older sender) is kept as 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn units_survive_the_backup_and_a_reload_and_zero_means_one() {
    use pb::LeaseState::*;
    let fake = FakeS3::start().await;
    let first = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-units").await)));
    first.spawn_load(FIRST, CAP);
    audit_when_loaded(&first).await;
    first.spawn_backup();
    let mut three = update("L1", 501, 1, Active);
    three.units = 3;
    first.record(three);
    let mut zero = update("L2", 501, 1, Active);
    zero.units = 0;
    first.record(zero);
    let units = |v: Vec<pb::AssignmentUpdate>| v.into_iter().map(|u| (u.lease_id, u.units)).collect::<Vec<_>>();
    let want = vec![("L1".to_string(), 3), ("L2".into(), 1)];
    assert_eq!(units(audit_call(&first).await.unwrap()), want, "in memory");
    // Restart: a new node on the same storage.
    let t = Instant::now();
    loop {
        let node = Arc::new(AssignmentStore::new(Some(s3(&fake, "asg-units").await)));
        node.spawn_load(FIRST, CAP);
        let got = units(audit_when_loaded(&node).await);
        if got == want {
            assert_eq!(units(audit_of(&node, 10_001).await.unwrap()), want, "AuditAssignments(owner)");
            assert_eq!(units(active_call(&node, 10_001).await.unwrap()), want, "ActiveAssignments");
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(5), "after a restart: {got:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // A higher version still wins, and carries its own units.
    let mut two = update("L1", 501, 2, Active);
    two.units = 2;
    assert_eq!(first.record(two), (true, 2));
    let mut late = update("L1", 501, 1, Active);
    late.units = 9;
    assert_eq!(first.record(late), (false, 2));
    assert_eq!(units(audit_call(&first).await.unwrap())[0], ("L1".to_string(), 2));
}

/// A record stored before `units` existed (D-29 format, with `owner`) loads, as 1 unit; a stored
/// `"units":0` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_record_without_units_loads_as_one_unit() {
    let fake = FakeS3::start().await;
    let gw = s3(&fake, "asg-units-old").await;
    store_bytes(
        &fake,
        "asg-units-old",
        "L-old",
        r#"{"request_id":"u-old","lease_id":"L-old","resource_id":501,"owner":10001,"holder":10009,"incident_id":7,"version":3,"state":1,"created_at_ms":1000,"expires_at_ms":2000}"#,
    )
    .await;
    store_bytes(
        &fake,
        "asg-units-old",
        "L-zero",
        r#"{"request_id":"u-zero","lease_id":"L-zero","resource_id":501,"owner":10001,"holder":10009,"incident_id":null,"version":1,"state":1,"created_at_ms":1000,"expires_at_ms":2000,"units":0}"#,
    )
    .await;
    let node = Arc::new(AssignmentStore::new(Some(gw)));
    assert_eq!(node.load_backup().await.unwrap(), (2, 0), "loaded, skipped");
    let got: Vec<_> = audit_of(&node, 10_001).await.unwrap().into_iter().map(|u| (u.lease_id, u.version, u.units)).collect();
    assert_eq!(got, vec![("L-old".to_string(), 3, 1), ("L-zero".into(), 1, 1)]);
    assert_eq!(active_call(&node, 10_001).await.unwrap().iter().map(|u| u.units).collect::<Vec<_>>(), vec![1, 1]);
}

/// A release that never arrives: the units count until the lease must have ended (its own length
/// from this node's receipt, plus the grace), and a renewal counts again. The records stay.
#[test]
fn a_lost_release_stops_counting_after_the_lease_length() {
    use pb::LeaseState::*;
    let store = AssignmentStore::new(None);
    store.record(update("L1", 501, 1, Active)); // created 1000, expires 11001: a 10 s lease
    let held = |at: Instant| store.active_units_at(at).get(&(10_001, 501)).copied();
    let t = Instant::now();
    assert_eq!(held(t + Duration::from_secs(14)), Some(1), "within the lease and the grace");
    assert_eq!(held(t + Duration::from_secs(16)), None, "it must have ended");
    assert_eq!(store.active(10_001).len(), 1, "owner recovery still sees the record");
    assert_eq!(store.audit().len(), 1);
    let mut renewed = update("L1", 501, 2, Active);
    renewed.expires_at_ms = 31_000; // 30 s in all
    store.record(renewed);
    assert_eq!(held(Instant::now() + Duration::from_secs(25)), Some(1), "the renewal counts again");
}

/// Phase 2 fix 1 (docs/phase2-fixes-after-run.md): the planner and the owner's reload read only
/// ACTIVE leases, and memory forgets a lease 10 minutes after it ended (the storage keeps it).
#[test]
fn ended_leases_leave_memory_after_ten_minutes_and_only_active_ones_are_counted() {
    use pb::LeaseState::*;
    let store = AssignmentStore::new(None);
    // 1000 leases that came and went, and one still lent.
    for i in 0..1000 {
        let id = format!("old-{i}");
        store.record(update(&id, 501, 1, Active));
        store.record(update(&id, 501, 2, Released));
    }
    store.record(update("live", 502, 1, Active)); // a 10 s lease
    let t = Instant::now();
    assert_eq!(store.active_units_at(t), HashMap::from([((10_002, 502), 1)]), "only the live lease counts");
    assert_eq!(store.active(10_001).len(), 0);
    assert_eq!(store.active(10_002).len(), 1);

    // Nothing is forgotten before 10 minutes.
    assert_eq!(store.forget_ended_at(t + FORGET_ENDED_AFTER - Duration::from_secs(5)), 0);
    assert_eq!(store.len(), 1001);
    // After them, the released leases go; the live lease stays (its lease and grace not over).
    assert_eq!(store.forget_ended_at(t + FORGET_ENDED_AFTER + Duration::from_secs(1)), 1000);
    assert_eq!(store.len(), 1);
    assert_eq!(store.active(10_002).len(), 1, "an ACTIVE lease within its time stays");
    // An ACTIVE lease whose release was lost goes 10 minutes after it must have ended (15 s).
    assert_eq!(store.forget_ended_at(t + FORGET_ENDED_AFTER + Duration::from_secs(16)), 1);
    assert_eq!(store.len(), 0);
    assert!(store.active_units_at(t).is_empty());
}

/// Fix 1: a lease that goes from ACTIVE to ended leaves the ACTIVE list at once, and a newer
/// ACTIVE version after a reload puts it back.
#[test]
fn the_active_list_follows_every_state_change() {
    use pb::LeaseState::*;
    let store = AssignmentStore::new(None);
    store.record(update("L1", 501, 1, Active));
    assert_eq!(store.active(10_001).len(), 1);
    store.record(update("L1", 501, 2, Expired));
    assert!(store.active(10_001).is_empty());
    assert!(store.active_units().is_empty());
    store.record(update("L1", 501, 1, Active)); // an older version: ignored
    assert!(store.active(10_001).is_empty());
    assert_eq!(store.audit().len(), 1, "the ended record is still in memory for 10 minutes");
}
