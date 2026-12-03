//! Tests of `s3_directory.rs`. Each check is written once over `Arc<dyn DirectoryStore>` and run
//! on the fake S3 gateway (always), on P1's in-memory stand-in where it applies (same rules, same
//! answers), and on a live SeaweedFS gateway (`#[ignore]`d until Docker is free:
//! `RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_directory -- --ignored`).
//! The spec problem each test covers is in its doc line; the map is in docs/p4-directory.md.

use std::collections::HashMap;
use std::sync::Arc;

use common::config::{DirectoryConfig, SharedStateConfig, StateBackend};
use common::{ClientId, pb};

use super::*;
use crate::directory::{DirectoryRules, DirectoryStore, MemoryDirectoryStore, Outcome};
use crate::fake_s3::FakeS3;
use crate::s3_store::{Cond, Put, S3Store};

const NOW: u64 = 1_764_513_600_000;

/// D-29: a PENDING_UPDATE's update and incident_id survive the storage copy (payload bytes
/// included), and a note stored before those fields existed reads back without them.
#[test]
fn a_pending_update_survives_the_stored_note() {
    let n = pb::Note {
        note_id: "p1".into(),
        to: 10_001,
        from: 10_002,
        kind: pb::NoteKind::PendingUpdate as i32,
        incident_id: 42,
        update: Some(pb::ForwardMessage {
            message_id: "m1".into(),
            origin: 10_002,
            kind: pb::ForwardKind::IncidentSummary as i32,
            zone_scope: Some(pb::Zone { x: 2, y: 3 }),
            payload: vec![0x00, 0x7f, 0xff, 0x10],
            hops_left: 2,
            created_at_ms: 1_000,
        }),
        ..Default::default()
    };
    let rec = NoteRecord::from_pb(&n, false);
    let back: NoteRecord = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    assert_eq!(back.to_stored().note, n);
    let old = r#"{"note_id":"o","to":10001,"from":10002,"kind":1,"resource_id":7,"lease_id":"","urgency":5,"created_at_ms":1,"expires_at_ms":2,"acked":false,"write_id":"w"}"#;
    let old: NoteRecord = serde_json::from_str(old).unwrap();
    assert_eq!((old.to_stored().note.update, old.to_stored().note.incident_id), (None, 0));
}
const LEASE: u64 = 30_000; // the Contract's registration lease (P1-Heartbeat's default)

fn cfg(endpoint: &str, bucket: &str) -> SharedStateConfig {
    SharedStateConfig {
        backend: StateBackend::S3,
        endpoint: endpoint.into(),
        bucket: bucket.into(),
        lease_ms: 10_000,
        request_timeout_ms: 2_500,
        directory_tombstone_ms: 60_000,
        directory_sync_ms: 30_000,
        directory_sweep_ms: 1_000,
    }
}

async fn s3_at(endpoint: &str, bucket: &str) -> Arc<S3DirectoryStore> {
    let s3 = S3Store::connect(&cfg(endpoint, bucket), Vec::new())
        .await
        .expect("gateway reachable");
    Arc::new(S3DirectoryStore::new(Arc::new(s3)))
}

fn live_endpoint() -> String {
    std::env::var("RESCUEMESH_S3").unwrap_or_else(|_| "http://127.0.0.1:8333".into())
}

fn live_bucket(tag: &str) -> String {
    format!("rm-dir-test-{tag}-{}", &uuid::Uuid::new_v4().to_string()[..8])
}

/// A live store on a new bucket that already takes writes (see `S3Store::warm_up_live`).
async fn live_at(tag: &str) -> Arc<S3DirectoryStore> {
    let (ep, bucket) = (live_endpoint(), live_bucket(tag));
    S3Store::warm_up_live(&cfg(&ep, &bucket)).await;
    s3_at(&ep, &bucket).await
}

fn rules(store: Arc<dyn DirectoryStore>) -> DirectoryRules {
    DirectoryRules::new(store, DirectoryConfig::default())
}

fn offer(owner: ClientId, id: u64, t: pb::ResourceType) -> pb::Offer {
    pb::Offer {
        resource_id: id,
        owner,
        resource_type: t as i32,
        quantity: 1,
        available: true,
        location: Some(pb::Zone { x: 1, y: 1 }),
        lease_ms: 10_000,
    }
}

fn reg(id: ClientId, x: u32, y: u32, epoch: u64) -> pb::RegisterRequest {
    pb::RegisterRequest {
        request_id: format!("r-{id}-{epoch}"),
        client_id: id,
        role: "hospital".into(),
        zone: Some(pb::Zone { x, y }),
        endpoint: format!("127.0.0.1:{}", 50_000 + id % 10_000),
        offers: vec![],
        epoch,
    }
}

fn query(zone: Option<(u32, u32)>) -> pb::QueryRequest {
    pb::QueryRequest {
        zone: zone.map(|(x, y)| pb::Zone { x, y }),
        capability: 0,
        online_only: false,
        limit: 0,
        client_id: 0, // P1's field (merge): any client
    }
}

fn report(reporter: ClientId, target: ClientId, epoch: u64) -> pb::ReportSuspectRequest {
    pb::ReportSuspectRequest {
        request_id: format!("s-{reporter}-{target}-{epoch}"),
        reporter,
        target,
        epoch,
    }
}

fn ids(found: &[pb::Registration]) -> Vec<ClientId> {
    found.iter().map(|r| r.client_id).collect()
}

// ---- check bodies ------------------------------------------------------------------------------

/// Duplicate registrations + delayed messages: create; a retry (same epoch) writes nothing; a
/// newer epoch replaces; an older one is STALE with the stored epoch.
async fn check_register_epochs(st: Arc<dyn DirectoryStore>) {
    let d = rules(st.clone());
    let (r, o) = d.register(reg(10_001, 1, 1, 500), NOW).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch, r.expires_in_ms), (Outcome::Created, false, 500, LEASE));
    let (_, v1) = st.get(10_001).await.unwrap().unwrap();

    let (r, o) = d.register(reg(10_001, 1, 1, 500), NOW + 1_000).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::Retry, false, 500));
    assert_eq!(r.expires_in_ms, LEASE, "a retry moves this node's in-memory expiry (Dec 1)");
    let (_, v2) = st.get(10_001).await.unwrap().unwrap();
    assert_eq!(v1, v2, "a retry writes nothing");

    let (r, o) = d.register(reg(10_001, 2, 2, 501), NOW + 2_000).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::Replaced, false, 501));
    let (cur, v3) = st.get(10_001).await.unwrap().unwrap();
    assert_ne!(v2, v3);
    assert_eq!(
        (cur.epoch, cur.zone, cur.expires_at_ms),
        (501, Some(pb::Zone { x: 2, y: 2 }), NOW + 2_000 + LEASE)
    );

    let (r, o) = d.register(reg(10_001, 1, 1, 500), NOW + 3_000).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::IgnoredOlder, true, 501));
    let (_, v4) = st.get(10_001).await.unwrap().unwrap();
    assert_eq!(v3, v4, "STALE writes nothing");
    // The client's next try, with stored + 1, is accepted.
    let (_, o) = d.register(reg(10_001, 1, 1, 502), NOW + 4_000).await.unwrap();
    assert_eq!(o, Outcome::Replaced);
}

/// Delayed heartbeats / reports: a report about epoch 500 does not flag the record at 501; a
/// report for 501 does; epoch 0 flags whatever is current.
async fn check_stale_report_ignored(st: Arc<dyn DirectoryStore>) {
    let d = rules(st.clone());
    d.register(reg(10_001, 1, 1, 501), NOW).await.unwrap();
    d.register(reg(10_002, 1, 1, 7), NOW).await.unwrap();
    let (_, v) = st.get(10_001).await.unwrap().unwrap();
    assert_eq!(
        d.report_suspect(&report(10_002, 10_001, 500), NOW + 1).await.unwrap(),
        Outcome::StaleReport
    );
    let (cur, v_after) = st.get(10_001).await.unwrap().unwrap();
    assert!(cur.suspect.is_none());
    assert_eq!(v, v_after, "a stale report writes nothing");
    assert_eq!(
        d.report_suspect(&report(10_002, 10_001, 501), NOW + 2).await.unwrap(),
        Outcome::Marked
    );
    let s = st.get(10_001).await.unwrap().unwrap().0.suspect.unwrap();
    assert_eq!((s.reporter, s.reported_epoch, s.reported_at_ms), (10_002, 501, NOW + 2));
    // A newer registration clears it; then epoch 0 flags the current one.
    d.register(reg(10_001, 1, 1, 502), NOW + 3).await.unwrap();
    assert!(st.get(10_001).await.unwrap().unwrap().0.suspect.is_none());
    assert_eq!(
        d.report_suspect(&report(10_002, 10_001, 0), NOW + 4).await.unwrap(),
        Outcome::Marked
    );
    assert_eq!(st.get(10_001).await.unwrap().unwrap().0.suspect.unwrap().reported_epoch, 502);
}

/// Expired registrations; suspects marked and last; limit applied after sorting.
async fn check_query_rules(st: Arc<dyn DirectoryStore>) {
    let d = rules(st.clone());
    d.register(reg(10_001, 1, 1, 1), NOW).await.unwrap(); // will be a suspect
    d.register(reg(10_002, 1, 1, 1), NOW).await.unwrap();
    d.register(reg(10_003, 1, 1, 1), NOW).await.unwrap();
    d.register(reg(10_004, 1, 1, 1), NOW - LEASE + 500).await.unwrap(); // expires at NOW + 500
    d.report_suspect(&report(10_002, 10_001, 1), NOW + 1).await.unwrap();

    let at = NOW + 1_000; // 10_004 has expired by now
    let all = d.query(&query(None), at).await.unwrap();
    assert_eq!(ids(&all), vec![10_002, 10_003, 10_001], "expired skipped, suspect last");
    assert!(all[2].suspect.is_some(), "the suspect is marked");
    let mut online = query(None);
    online.online_only = true;
    assert_eq!(
        ids(&d.query(&online, at).await.unwrap()),
        vec![10_002, 10_003, 10_001],
        "D-11: online_only still returns suspects"
    );
    let mut two = query(Some((1, 1)));
    two.limit = 2;
    assert_eq!(ids(&d.query(&two, at).await.unwrap()), vec![10_002, 10_003], "limit after sorting");
    let mut one = query(None);
    one.limit = 1;
    assert_eq!(ids(&d.query(&one, at).await.unwrap()), vec![10_002], "not the lowest id (a suspect)");
    // Before 10_004 expired it was listed.
    assert!(ids(&d.query(&query(None), NOW + 400).await.unwrap()).contains(&10_004));
}

/// User moving zones (+ offer change): a Register with a higher epoch moves the entry.
async fn check_zone_move_and_offer_change(st: Arc<dyn DirectoryStore>) {
    let d = rules(st);
    d.register(reg(10_001, 1, 1, 10), NOW).await.unwrap();
    assert_eq!(ids(&d.query(&query(Some((1, 1))), NOW).await.unwrap()), vec![10_001]);
    d.register(reg(10_001, 3, 4, 11), NOW + 1).await.unwrap();
    assert!(d.query(&query(Some((1, 1))), NOW + 1).await.unwrap().is_empty(), "left (1,1)");
    assert_eq!(ids(&d.query(&query(Some((3, 4))), NOW + 1).await.unwrap()), vec![10_001]);

    let mut amb = query(None);
    amb.capability = pb::ResourceType::Ambulance as i32;
    assert!(d.query(&amb, NOW + 1).await.unwrap().is_empty());
    let mut with_offer = reg(10_001, 3, 4, 12);
    with_offer.offers = vec![offer(10_001, 77, pb::ResourceType::Ambulance)];
    d.register(with_offer, NOW + 2).await.unwrap();
    let found = d.query(&amb, NOW + 2).await.unwrap();
    assert_eq!(ids(&found), vec![10_001]);
    assert_eq!(found[0].offers[0].resource_id, 77, "the new offer shows up");
}

/// Register racing ReportSuspect on one client, `rounds` times: no lost update, whoever wins.
/// The register's newer epoch always ends up stored; a suspect flag, if any, is about the stored
/// epoch (never an old report on a new registration).
async fn check_register_races_report(st: Arc<dyn DirectoryStore>, rounds: u64) {
    let d = Arc::new(rules(st.clone()));
    d.register(reg(10_002, 0, 0, 1), NOW).await.unwrap(); // the reporter
    let mut tally: HashMap<String, usize> = HashMap::new();
    for round in 0..rounds {
        let target = 10_100 + round as ClientId;
        d.register(reg(target, 1, 1, 100), NOW).await.unwrap();
        // Odd rounds: the reporter names the epoch it saw (100); even: 0 (flag the current).
        let seen = if round % 2 == 1 { 100 } else { 0 };
        let (dr, dp) = (d.clone(), d.clone());
        let r = tokio::spawn(async move { dr.register(reg(target, 2, 2, 101), NOW + 1).await });
        let p = tokio::spawn(async move {
            dp.report_suspect(&report(10_002, target, seen), NOW + 1).await
        });
        let (r, p) = (r.await.unwrap().unwrap().1, p.await.unwrap().unwrap());
        assert_eq!(r, Outcome::Replaced, "round {round}: the register is never lost");
        let (cur, _) = st.get(target).await.unwrap().unwrap();
        assert_eq!((cur.epoch, cur.zone), (101, Some(pb::Zone { x: 2, y: 2 })), "round {round}");
        match cur.suspect {
            Some(s) => {
                assert_eq!(s.reported_epoch, 101, "round {round}: a flag is about the stored epoch");
                assert_eq!((seen, p), (0, Outcome::Marked), "round {round}");
            }
            None => assert!(
                matches!(p, Outcome::Marked | Outcome::StaleReport),
                "round {round}: report {p:?}"
            ),
        }
        *tally
            .entry(format!("seen={seen} {p:?} flag_left={}", cur.suspect.is_some()))
            .or_default() += 1;
    }
    println!("register vs report: {tally:?}");
}

/// Server failure + state reconstruction (P4, D-17/D-19, Dec 1): a node's store is dropped (the
/// crash) and a new memory-first store on the same bucket reloads it: the same entries and flags,
/// each live for one lease from the reload (expiry is never read from the storage).
async fn check_restart(endpoint: &str, bucket: &str) {
    let before = {
        let d = rules(s3_at(endpoint, bucket).await);
        d.register(reg(10_001, 1, 1, 1), NOW).await.unwrap();
        d.register(reg(10_002, 1, 1, 1), NOW).await.unwrap();
        d.register(reg(10_003, 3, 4, 1), NOW).await.unwrap();
        d.report_suspect(&report(10_002, 10_001, 1), NOW + 1).await.unwrap();
        d.query(&query(None), NOW + 2).await.unwrap()
    };
    let reloaded = Arc::new(crate::memory_first::MemoryFirstStore::unready(
        Some(s3_at(endpoint, bucket).await),
        crate::memory_first::Times { lease_ms: LEASE, tombstone_ms: 60_000 },
    ));
    assert_eq!(reloaded.load_backup(NOW + 2).await.unwrap().0, 3);
    reloaded.set_ready();
    let after = rules(reloaded).query(&query(None), NOW + 2).await.unwrap();
    let strip = |v: Vec<pb::Registration>| {
        v.into_iter().map(|mut r| { r.expires_at_ms = 0; r }).collect::<Vec<_>>()
    };
    assert!(after.iter().all(|r| r.expires_at_ms == NOW + 2 + LEASE), "one lease from the reload");
    assert_eq!(strip(before), strip(after));
}

/// ETag ABA (write_id): write A, change to B, write the same logical A again. The ETag taken at
/// the first A must no longer match.
async fn check_aba(st: Arc<S3DirectoryStore>) {
    let a = pb::Registration {
        client_id: 10_001,
        role: "hospital".into(),
        zone: Some(pb::Zone { x: 1, y: 1 }),
        endpoint: "127.0.0.1:50001".into(),
        offers: vec![],
        epoch: 1,
        expires_at_ms: NOW + LEASE,
        suspect: None,
    };
    assert!(st.put(a.clone(), None, NOW).await.unwrap());
    let (_, etag_a) = st.get(10_001).await.unwrap().unwrap();
    let mut b = a.clone();
    b.suspect = Some(pb::Suspect { reporter: 10_002, reported_at_ms: NOW, reported_epoch: 1 });
    assert!(st.put(b, Some(etag_a.clone()), NOW).await.unwrap());
    let (_, etag_b) = st.get(10_001).await.unwrap().unwrap();
    assert!(st.put(a.clone(), Some(etag_b), NOW).await.unwrap(), "back to the same logical record A");
    let (back, etag_a2) = st.get(10_001).await.unwrap().unwrap();
    assert_eq!(back, a);
    assert_ne!(etag_a, etag_a2, "same logical record, new bytes (write_id), new ETag");
    assert!(!st.put(a, Some(etag_a), NOW).await.unwrap(), "the old ETag no longer matches");
}

/// SeaweedFS answers 404 (not 412) to `If-Match` on a key deleted since it was read. `put` with
/// that stale version must report a lost swap (`false`: the rules read again), not fail with
/// `Unavailable`. The store's cache is warm, so it does not read first: the conditional PUT
/// itself meets the deleted key.
async fn check_put_on_a_deleted_record_is_a_lost_swap(st: Arc<S3DirectoryStore>) {
    let d = rules(st.clone());
    d.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    let (cur, v) = st.get(10_001).await.unwrap().unwrap();
    st.s3.delete_any(&directory_key(10_001)).await.unwrap();
    let mut newer = cur.clone();
    newer.epoch = 6;
    assert!(!st.put(newer, Some(v), NOW).await.unwrap(), "lost: the version read is gone");
    // The rules then read again and find no entry: a fresh one.
    let (_, o) = d.register(reg(10_001, 1, 1, 6), NOW).await.unwrap();
    assert_eq!(o, Outcome::Created);
}

/// Live tests: empty and delete the test's bucket, so runs do not use up the cluster's volumes
/// (SeaweedFS gives every bucket its own). Fails the test if it cannot.
async fn drop_live(st: &S3DirectoryStore) {
    st.s3.drop_bucket().await.expect("empty and delete the test bucket");
}

// ---- fake gateway (always run) -----------------------------------------------------------------

#[tokio::test]
async fn fake_put_on_a_deleted_record_is_a_lost_swap() {
    let fake = FakeS3::start().await;
    check_put_on_a_deleted_record_is_a_lost_swap(s3_at(&fake.endpoint, "gone").await).await;
}

#[tokio::test]
async fn fake_register_create_retry_newer_older() {
    let fake = FakeS3::start().await;
    check_register_epochs(s3_at(&fake.endpoint, "epochs").await).await;
}

#[tokio::test]
async fn fake_stale_report_is_ignored() {
    let fake = FakeS3::start().await;
    check_stale_report_ignored(s3_at(&fake.endpoint, "stale").await).await;
}

#[tokio::test]
async fn fake_query_skips_expired_marks_suspects_last_limits_after_sort() {
    let fake = FakeS3::start().await;
    check_query_rules(s3_at(&fake.endpoint, "query").await).await;
}

#[tokio::test]
async fn fake_zone_move_and_offer_change() {
    let fake = FakeS3::start().await;
    check_zone_move_and_offer_change(s3_at(&fake.endpoint, "move").await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fake_register_racing_report_suspect_loses_no_update() {
    let fake = FakeS3::start().await;
    check_register_races_report(s3_at(&fake.endpoint, "race").await, 200).await;
}

#[tokio::test]
async fn fake_restart_reads_the_same_directory() {
    let fake = FakeS3::start().await;
    check_restart(&fake.endpoint, "restart").await;
}

#[tokio::test]
async fn fake_old_etag_never_matches_after_a_b_a() {
    let fake = FakeS3::start().await;
    check_aba(s3_at(&fake.endpoint, "aba").await).await;

    // The risk is real: the fake's ETags are content hashes (as in SeaweedFS), so writing the
    // same bytes back, without a write_id, gives the old ETag again.
    let raw = S3Store::connect(&cfg(&fake.endpoint, "aba"), Vec::new()).await.unwrap();
    let a = ZoneRec { x: 1, y: 1 };
    let Put::Done(e1) = raw.put("raw/x", &a, Cond::IfAbsent).await.unwrap() else {
        panic!("create")
    };
    let Put::Done(e2) = raw.put("raw/x", &ZoneRec { x: 2, y: 2 }, Cond::IfMatch(&e1)).await.unwrap()
    else {
        panic!("change")
    };
    let Put::Done(e3) = raw.put("raw/x", &a, Cond::IfMatch(&e2)).await.unwrap() else {
        panic!("change back")
    };
    assert_eq!(e1, e3, "identical bytes, identical ETag: an If-Match on e1 would match again");
}

/// `registered_at_ms` comes from the rules' clock (`now_ms`, which tests control): set when an
/// epoch is first stored, kept by a suspect mark (same epoch), reset by a newer epoch. Checked
/// on a store whose cache is warm (it wrote the record) and on a second store with a cold cache.
#[tokio::test]
async fn fake_registered_at_follows_the_rules_clock() {
    let fake = FakeS3::start().await;
    let (st, other) = (s3_at(&fake.endpoint, "regat").await, s3_at(&fake.endpoint, "regat").await);
    let stored = |s: Arc<S3DirectoryStore>| async move {
        s.s3.get::<DirectoryRecord>(&directory_key(10_001)).await.unwrap().unwrap().0.registered_at_ms
    };
    let d = rules(st.clone());
    d.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    d.register(reg(10_002, 1, 1, 5), NOW).await.unwrap();
    assert_eq!(stored(st.clone()).await, NOW, "first stored at the rules' now_ms");
    // A suspect mark through the OTHER node (cold cache): same epoch, so kept.
    rules(other.clone()).report_suspect(&report(10_002, 10_001, 5), NOW + 5).await.unwrap();
    assert_eq!(stored(st.clone()).await, NOW, "kept by a same-epoch write");
    // A newer epoch through the first node (its cache is now stale: it re-reads).
    d.register(reg(10_001, 2, 2, 6), NOW + 10).await.unwrap();
    assert_eq!(stored(st.clone()).await, NOW + 10, "reset by a newer epoch");
}

/// Notes on S3 (P3 owns the rules; this is the storage): one note per note_id, an ack leaves a
/// tombstone, expired notes are deleted from the bucket.
#[tokio::test]
async fn fake_notes_are_create_if_absent_and_acks_are_tombstones() {
    let fake = FakeS3::start().await;
    let st = s3_at(&fake.endpoint, "notes").await;
    let d = rules(st.clone());
    let note = |id: &str| pb::LeaveNoteRequest {
        request_id: format!("q-{id}"),
        note: Some(pb::Note {
            note_id: id.into(),
            to: 10_001,
            from: 10_002,
            kind: pb::NoteKind::NeedResource as i32,
            resource_id: 7,
            lease_id: String::new(),
            urgency: 5,
            created_at_ms: 0,
            expires_at_ms: 0,
            ..Default::default()
        }),
    };
    assert_eq!(d.leave_note(note("n1"), NOW).await.unwrap(), Outcome::NoteAdded);
    assert_eq!(d.leave_note(note("n1"), NOW + 1).await.unwrap(), Outcome::NoteDuplicate);
    assert_eq!(d.leave_note(note("n/2"), NOW + 2).await.unwrap(), Outcome::NoteAdded);
    let (r, _) = d.register(reg(10_001, 1, 1, 1), NOW + 3).await.unwrap();
    let got: Vec<&str> = r.notes.iter().map(|n| n.note_id.as_str()).collect();
    assert_eq!(got, vec!["n1", "n/2"]);
    let ack = pb::AckNotesRequest {
        request_id: "a".into(),
        client_id: 10_001,
        note_ids: vec!["n1".into()],
    };
    d.ack_notes(&ack).await.unwrap();
    assert_eq!(d.leave_note(note("n1"), NOW + 4).await.unwrap(), Outcome::NoteDuplicate, "tombstone");
    let (r, _) = d.register(reg(10_001, 1, 1, 2), NOW + 5).await.unwrap();
    let got: Vec<&str> = r.notes.iter().map(|n| n.note_id.as_str()).collect();
    assert_eq!(got, vec!["n/2"]);
    // Past their lifetime both are deleted from the bucket.
    d.register(reg(10_001, 1, 1, 3), NOW + 200_000).await.unwrap();
    assert!(st.notes_for(10_001).await.unwrap().is_empty());
}

// ---- P1's in-memory stand-in: the same checks, the same answers --------------------------------

#[tokio::test]
async fn memory_register_create_retry_newer_older() {
    check_register_epochs(Arc::new(MemoryDirectoryStore::new())).await;
}

#[tokio::test]
async fn memory_stale_report_is_ignored() {
    check_stale_report_ignored(Arc::new(MemoryDirectoryStore::new())).await;
}

#[tokio::test]
async fn memory_query_skips_expired_marks_suspects_last_limits_after_sort() {
    check_query_rules(Arc::new(MemoryDirectoryStore::new())).await;
}

#[tokio::test]
async fn memory_zone_move_and_offer_change() {
    check_zone_move_and_offer_change(Arc::new(MemoryDirectoryStore::new())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_register_racing_report_suspect_loses_no_update() {
    check_register_races_report(Arc::new(MemoryDirectoryStore::new()), 200).await;
}

// ---- live SeaweedFS (ignored: they need the Docker cluster) -------------------------------------
// RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_directory -- --ignored --test-threads=1
// One at a time: the first write to a new bucket waits while SeaweedFS creates its volumes, and
// several new buckets at once can pass the 2.5 s request timeout.

#[tokio::test]
#[ignore]
async fn live_register_create_retry_newer_older() {
    let st = live_at("epochs").await;
    check_register_epochs(st.clone()).await;
    drop_live(&st).await;
}

#[tokio::test]
#[ignore]
async fn live_stale_report_is_ignored() {
    let st = live_at("stale").await;
    check_stale_report_ignored(st.clone()).await;
    drop_live(&st).await;
}

#[tokio::test]
#[ignore]
async fn live_query_skips_expired_marks_suspects_last_limits_after_sort() {
    let st = live_at("query").await;
    check_query_rules(st.clone()).await;
    drop_live(&st).await;
}

#[tokio::test]
#[ignore]
async fn live_zone_move_and_offer_change() {
    let st = live_at("move").await;
    check_zone_move_and_offer_change(st.clone()).await;
    drop_live(&st).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn live_register_racing_report_suspect_loses_no_update() {
    let st = live_at("race").await;
    check_register_races_report(st.clone(), 50).await;
    drop_live(&st).await;
}

#[tokio::test]
#[ignore]
async fn live_restart_reads_the_same_directory() {
    let (ep, bucket) = (live_endpoint(), live_bucket("restart"));
    S3Store::warm_up_live(&cfg(&ep, &bucket)).await;
    check_restart(&ep, &bucket).await;
    drop_live(&*s3_at(&ep, &bucket).await).await;
}

#[tokio::test]
#[ignore]
async fn live_old_etag_never_matches_after_a_b_a() {
    let st = live_at("aba").await;
    check_aba(st.clone()).await;
    drop_live(&st).await;
}

#[tokio::test]
#[ignore]
async fn live_put_on_a_deleted_record_is_a_lost_swap() {
    let st = live_at("gone").await;
    check_put_on_a_deleted_record_is_a_lost_swap(st.clone()).await;
    drop_live(&st).await;
}
