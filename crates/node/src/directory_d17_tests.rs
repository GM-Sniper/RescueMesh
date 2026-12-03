//! P4, D-17..D-19 rule tests: P1's rules on the memory-first store, several nodes in one
//! process, the fake gateway as the storage. Times are passed in (`now`), so expiry is exact.
//! The live versions (3 node binaries, SeaweedFS 4.56, P1's real client) are in
//! crates/client/tests/directory_d17_live.rs.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::{DirectoryConfig, SharedStateConfig, StateBackend};
use common::{ClientId, pb};

use crate::directory::{DirectoryRules, DirectoryStore, Outcome};
use crate::fake_s3::FakeS3;
use crate::memory_first::{MemoryFirstStore, SyncItem, Times};
use crate::s3_directory::S3DirectoryStore;
use crate::s3_store::S3Store;

const NOW: u64 = 1_764_513_600_000;
const LEASE: u64 = 30_000;

struct Node {
    store: Arc<MemoryFirstStore>,
    rules: DirectoryRules,
}

fn node_with(store: MemoryFirstStore) -> Node {
    let store = Arc::new(store);
    Node { rules: DirectoryRules::new(store.clone(), DirectoryConfig::default()), store }
}

fn node() -> Node {
    node_with(MemoryFirstStore::new())
}

async fn backup(fake: &FakeS3, bucket: &str) -> Arc<S3DirectoryStore> {
    let cfg = SharedStateConfig {
        backend: StateBackend::S3,
        endpoint: fake.endpoint.clone(),
        bucket: bucket.into(),
        request_timeout_ms: 500,
        lease_ms: 2_000,
        ..SharedStateConfig::default()
    };
    Arc::new(S3DirectoryStore::new(Arc::new(S3Store::connect(&cfg, Vec::new()).await.unwrap())))
}

fn reg(id: ClientId, x: u32, y: u32, epoch: u64) -> pb::RegisterRequest {
    pb::RegisterRequest {
        request_id: format!("r-{id}-{epoch}"),
        client_id: id,
        role: "hospital".into(),
        zone: Some(pb::Zone { x, y }),
        endpoint: format!("127.0.0.1:{}", 40_000 + id % 10_000),
        offers: vec![],
        epoch,
    }
}

fn hb(id: ClientId, epoch: u64, seq: u64) -> pb::PresenceHeartbeat {
    pb::PresenceHeartbeat { client_id: id, epoch, seq }
}

fn dereg(id: ClientId, epoch: u64) -> pb::DeregisterRequest {
    pb::DeregisterRequest { request_id: format!("d-{id}-{epoch}"), client_id: id, epoch }
}

fn in_zone(x: u32, y: u32) -> pb::QueryRequest {
    pb::QueryRequest { zone: Some(pb::Zone { x, y }), ..Default::default() }
}

fn status(r: (pb::PresenceReply, Outcome)) -> pb::PresenceStatus {
    pb::PresenceStatus::try_from(r.0.status).unwrap()
}

async fn ids(n: &Node, q: pb::QueryRequest, now: u64) -> Vec<(ClientId, u64)> {
    n.rules.query(&q, now).await.unwrap().iter().map(|r| (r.client_id, r.epoch)).collect()
}

/// One anti-entropy exchange between two stores at time `now`, both ways (what a round does,
/// without gRPC: directory_sync_tests.rs covers the wire).
fn sync_pair(a: &MemoryFirstStore, b: &MemoryFirstStore, now: u64) -> (usize, usize) {
    let diff = a.differing(&b.digest().0);
    let ids_a: Vec<ClientId> = a.summaries(&diff).iter().map(|s| s.client_id).collect();
    let ids_b: Vec<ClientId> = b.summaries(&diff).iter().map(|s| s.client_id).collect();
    let to_a = a.apply(b.export(&ids_b, now), now);
    let to_b = b.apply(a.export(&ids_a, now), now);
    (to_a, to_b)
}

// ---- the six spec problems (Contract, "Presence: heartbeat and lease") ------------------------

/// 1. Delayed heartbeats: a late heartbeat for a live entry extends it; an older epoch or a seq
/// not above the last one is ignored; for an expired entry the answer is UNKNOWN.
#[tokio::test]
async fn problem_1_delayed_heartbeats() {
    use pb::PresenceStatus::*;
    let n = node();
    n.rules.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 5, 3), NOW + 20_000).await.unwrap()), Ok);
    assert_eq!(n.store.live(10_001).unwrap().until_ms, NOW + 20_000 + LEASE, "own receipt time + lease");
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 5, 2), NOW + 21_000).await.unwrap()), Ignored, "a late lower seq");
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 5, 3), NOW + 21_000).await.unwrap()), Ignored, "a repeated seq");
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 4, 9), NOW + 21_000).await.unwrap()), Ignored, "an older epoch");
    assert_eq!(n.store.live(10_001).unwrap().until_ms, NOW + 20_000 + LEASE, "nothing moved");
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 5, 4), NOW + 50_001).await.unwrap()), Unknown, "expired by then");
}

/// 2. Expired registrations: skipped by every Query and removed by the node; the owner comes
/// back with a Register (same epoch: re-created, since the entry is gone).
#[tokio::test]
async fn problem_2_expired_registrations() {
    let n = node();
    n.rules.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    assert_eq!(ids(&n, in_zone(1, 1), NOW + LEASE - 1).await, vec![(10_001, 5)]);
    assert_eq!(ids(&n, in_zone(1, 1), NOW + LEASE).await, vec![], "skipped once expired");
    assert_eq!(n.store.sweep(NOW + LEASE), 1, "and removed by the sweep");
    assert_eq!(n.store.digest().1, 0);
    let (r, o) = n.rules.register(reg(10_001, 1, 1, 5), NOW + LEASE + 1).await.unwrap();
    assert_eq!((o, r.stale), (Outcome::Created, false), "back with a Register");
}

/// 3. Duplicate registrations: one entry per client; the highest epoch wins; a retry with the
/// same epoch changes nothing (no backup write); a lower one is STALE with the stored epoch.
#[tokio::test]
async fn problem_3_duplicate_registrations() {
    let fake = FakeS3::start().await;
    let n = node_with(MemoryFirstStore::unready(Some(backup(&fake, "dup").await), Times::default()));
    n.store.set_ready();
    n.rules.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    assert_eq!(n.store.pending_backup(), 1);
    let (r, o) = n.rules.register(reg(10_001, 1, 1, 5), NOW + 1).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::Retry, false, 5));
    assert_eq!(n.store.pending_backup(), 1, "a retry queues no write");
    let (r, o) = n.rules.register(reg(10_001, 2, 2, 4), NOW + 2).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::IgnoredOlder, true, 5));
    n.rules.register(reg(10_001, 2, 2, 6), NOW + 3).await.unwrap();
    assert_eq!(ids(&n, pb::QueryRequest::default(), NOW + 4).await, vec![(10_001, 6)], "one entry, highest epoch");
}

/// 4. Server failure: clients send to all three nodes, so the live ones hold a current copy;
/// a node that was down rebuilds from the storage and a peer, and the next heartbeat fixes any gap.
/// 5. State reconstruction: the rebuilt copy treats each entry as expiring one lease from the
/// reload; a client that is gone disappears after one lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn problems_4_and_5_server_failure_and_state_reconstruction() {
    let fake = FakeS3::start().await;
    let mk = || async { MemoryFirstStore::unready(Some(backup(&fake, "fail").await), Times::default()) };
    let (a, b) = (node_with(mk().await), node_with(mk().await));
    for n in [&a, &b] {
        n.store.set_ready();
        n.store.spawn_background(Duration::from_secs(3600));
    }
    // 50 clients, sent to both nodes (node 3 is down meanwhile).
    for id in 10_000..10_050u32 {
        for n in [&a, &b] {
            n.rules.register(reg(id, id % 5, 0, 1), NOW).await.unwrap();
        }
    }
    let t = Instant::now();
    while a.store.pending_backup() + b.store.pending_backup() > 0 {
        assert!(t.elapsed() < Duration::from_secs(10), "backup not flushed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Two of them moved zone while node 3 was down: only the live nodes have it.
    for n in [&a, &b] {
        n.rules.register(reg(10_001, 4, 4, 2), NOW + 5_000).await.unwrap();
    }
    // Node 3 starts: storage first (may lag the move), then a peer.
    let c = node_with(mk().await);
    let reload = NOW + 6_000;
    assert_eq!(c.store.load_backup(reload).await.unwrap().0, 50);
    sync_pair(&c.store, &a.store, reload);
    c.store.set_ready();
    assert_eq!(c.store.digest().0, a.store.digest().0, "same copy as the live node");
    assert_eq!(ids(&c, in_zone(4, 4), reload).await, vec![(10_001, 2)], "the move it missed");
    // 5: every reloaded entry lasts one lease from the reload unless a heartbeat comes.
    assert_eq!(c.store.live(10_002).unwrap().until_ms, reload + LEASE);
    c.rules.heartbeat(&hb(10_003, 1, 1), reload + 20_000).await.unwrap(); // 10_003 is alive
    c.store.sweep(reload + LEASE);
    let left: Vec<ClientId> = c.rules.query(&pb::QueryRequest::default(), reload + LEASE).await.unwrap().iter().map(|r| r.client_id).collect();
    assert!(left.contains(&10_003) && !left.contains(&10_002), "gone clients disappear after one lease: {left:?}");
}

/// 6. A user moving zones: a Register with a higher epoch and the new zone; Queries use the new
/// zone at once; a heartbeat of the old epoch is ignored.
#[tokio::test]
async fn problem_6_a_user_moving_zones() {
    let n = node();
    n.rules.register(reg(10_001, 1, 1, 5), NOW).await.unwrap();
    n.rules.register(reg(10_001, 3, 4, 6), NOW + 1).await.unwrap();
    assert_eq!(ids(&n, in_zone(1, 1), NOW + 1).await, vec![]);
    assert_eq!(ids(&n, in_zone(3, 4), NOW + 1).await, vec![(10_001, 6)]);
    assert_eq!(status(n.rules.heartbeat(&hb(10_001, 5, 99), NOW + 2).await.unwrap()), pb::PresenceStatus::Ignored);
}

// ---- the storage stopped ----------------------------------------------------------------------

/// With the storage down, Queries and NEW Registrations still work (memory); the backup queue
/// keeps them and flushes when the storage returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_stopped_queries_and_new_registrations_work_and_the_queue_flushes() {
    let fake = FakeS3::start().await;
    let st = backup(&fake, "down").await;
    let n = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    n.store.set_ready();
    n.store.spawn_background(Duration::from_secs(3600));
    n.rules.register(reg(10_001, 1, 1, 1), NOW).await.unwrap();
    let t = Instant::now();
    while n.store.pending_backup() > 0 {
        assert!(t.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fake.set_down(true);
    let t = Instant::now();
    for id in 10_002..10_012u32 {
        let (_, o) = n.rules.register(reg(id, 2, 2, 1), NOW + 1).await.unwrap();
        assert_eq!(o, Outcome::Created);
    }
    let o = n.rules.report_suspect(&pb::ReportSuspectRequest { request_id: "s".into(), reporter: 10_002, target: 10_001, epoch: 1 }, NOW + 2).await.unwrap();
    assert_eq!(o, Outcome::Marked);
    n.rules.deregister(&dereg(10_011, 1), NOW + 3).await.unwrap();
    assert!(t.elapsed() < Duration::from_millis(200), "no call waited on the storage: {:?}", t.elapsed());
    assert_eq!(ids(&n, in_zone(2, 2), NOW + 4).await.len(), 9, "Queries from memory");
    tokio::time::sleep(Duration::from_millis(1_500)).await; // a retry round fails meanwhile
    assert_eq!(n.store.pending_backup(), 11, "queued: 10 registers (one now a delete) + the flag");
    assert!(st.get(10_002).await.is_err(), "the storage is really down");
    fake.set_down(false);
    let t = Instant::now();
    while n.store.pending_backup() > 0 {
        assert!(t.elapsed() < Duration::from_secs(5), "queue not flushed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    eprintln!("queue flushed {:?} after the storage returned", t.elapsed());
    assert!(st.get(10_002).await.unwrap().is_some());
    assert!(st.get(10_011).await.unwrap().is_none(), "the deregistered one was deleted");
    assert!(st.get(10_001).await.unwrap().unwrap().0.suspect.is_some(), "the flag reached the storage");
}

// ---- notes with the storage stopped (P3) ------------------------------------------------------

// FLAG(P4 Yasmina): P3's test, placed in this file to reuse its helpers. It is the notes half of
// the storage-stopped test above (Build Plan, P3: "Test delivery with the storage stopped").

fn leave(id: &str, to: ClientId) -> pb::LeaveNoteRequest {
    pb::LeaveNoteRequest {
        request_id: format!("ln-{id}"),
        note: Some(pb::Note {
            note_id: id.into(),
            to,
            from: 10_002,
            kind: pb::NoteKind::ReturnResource as i32,
            resource_id: 7,
            lease_id: format!("L-{id}"),
            ..Default::default()
        }),
    }
}

fn note_ids(reply: &pb::RegisterReply) -> Vec<String> {
    let mut ids: Vec<String> = reply.notes.iter().map(|n| n.note_id.clone()).collect();
    ids.sort();
    ids
}

/// Notes do not need the storage (Contract decision 6): with it stopped, LeaveNote, delivery in
/// the Register reply and AckNotes all work at once from the node's own copy. When the storage
/// returns the queued writes flush, and a node started from the storage alone delivers only the
/// note that was not handled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_stopped_notes_are_left_delivered_and_acked_and_the_backup_catches_up() {
    let fake = FakeS3::start().await;
    let st = backup(&fake, "notes-down").await;
    let n = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    n.store.set_ready();
    n.store.spawn_background(Duration::from_secs(3600));

    fake.set_down(true);
    let t = Instant::now();
    for id in ["n1", "n2"] {
        assert_eq!(n.rules.leave_note(leave(id, 10_001), NOW).await.unwrap(), Outcome::NoteAdded);
    }
    let (reply, _) = n.rules.register(reg(10_001, 1, 1, 1), NOW + 1).await.unwrap();
    assert_eq!(note_ids(&reply), ["n1", "n2"], "delivered from the node's own copy");
    let ack = pb::AckNotesRequest { request_id: "a-1".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
    n.rules.ack_notes(&ack).await.unwrap();
    let (reply, _) = n.rules.register(reg(10_001, 1, 1, 2), NOW + 2).await.unwrap();
    assert_eq!(note_ids(&reply), ["n2"], "a handled note is not delivered again");
    assert!(t.elapsed() < Duration::from_millis(200), "no call waited on the storage: {:?}", t.elapsed());
    tokio::time::sleep(Duration::from_millis(1_500)).await; // a retry round fails meanwhile
    assert!(st.all_notes().await.is_err(), "the storage is really down");
    assert!(n.store.pending_backup() >= 2, "the note writes wait in the queue");

    fake.set_down(false);
    let t = Instant::now();
    while n.store.pending_backup() > 0 {
        assert!(t.elapsed() < Duration::from_secs(5), "queue not flushed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    eprintln!("note queue flushed {:?} after the storage returned", t.elapsed());
    // n1 was acked before its write reached the storage, so the queue kept only the ack, and an
    // ack for a note the storage never had changes nothing: n1 is never stored, n2 is.
    let stored: Vec<(String, bool)> =
        st.all_notes().await.unwrap().into_iter().map(|(_, s)| (s.note.note_id, s.acked)).collect();
    assert!(stored.contains(&("n2".to_string(), false)), "the unhandled note reached the storage: {stored:?}");
    assert!(!stored.contains(&("n1".to_string(), false)), "the handled one is not stored as pending: {stored:?}");

    // A node started from the storage alone (as after a restart) delivers only n2.
    let fresh = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    fresh.store.load_backup(NOW + 3).await.unwrap();
    fresh.store.set_ready();
    let (reply, _) = fresh.rules.register(reg(10_001, 1, 1, 3), NOW + 4).await.unwrap();
    assert_eq!(note_ids(&reply), ["n2"], "the restarted node delivers only the unhandled note");
}

// ---- a node that missed a zone move -----------------------------------------------------------

/// Node 3 missed the move (epoch 2): the client's next heartbeat (epoch 2) gets UNKNOWN there
/// (D-19a), the client registers again, node 3 is fixed (within one heartbeat, 10 s). With the
/// heartbeats paused, one anti-entropy round fixes it instead.
#[tokio::test]
async fn a_node_that_missed_a_zone_move_heals_by_heartbeat_or_by_anti_entropy() {
    use pb::PresenceStatus::*;
    for path in ["heartbeat", "anti-entropy"] {
        let (a, b, c) = (node(), node(), node());
        for n in [&a, &b, &c] {
            n.rules.register(reg(10_001, 1, 1, 1), NOW).await.unwrap();
        }
        for n in [&a, &b] {
            n.rules.register(reg(10_001, 4, 4, 2), NOW + 1_000).await.unwrap(); // node 3 missed it
        }
        assert_eq!(ids(&c, in_zone(1, 1), NOW + 2_000).await, vec![(10_001, 1)], "node 3 is behind");
        match path {
            "heartbeat" => {
                assert_eq!(status(c.rules.heartbeat(&hb(10_001, 2, 1), NOW + 10_000).await.unwrap()), Unknown);
                // P1's client: UNKNOWN -> the same Register again, to all three.
                for n in [&a, &b, &c] {
                    n.rules.register(reg(10_001, 4, 4, 2), NOW + 10_001).await.unwrap();
                }
            }
            _ => {
                sync_pair(&c.store, &a.store, NOW + 30_000);
            }
        }
        assert_eq!(ids(&c, in_zone(4, 4), NOW + 30_000).await, vec![(10_001, 2)], "{path}");
        assert_eq!(c.store.digest().0, a.store.digest().0, "{path}");
    }
}

// ---- Deregister and a node that missed it -----------------------------------------------------

/// Nodes 1 and 2 got the Deregister, node 3 did not. A late copy of the old Register is STALE on
/// 1 and 2 (tombstone), and anti-entropy removes the entry on node 3 instead of bringing it back
/// on 1 and 2.
#[tokio::test]
async fn deregister_and_a_node_that_missed_it_the_tombstone_stops_resurrection() {
    let (a, b, c) = (node(), node(), node());
    for n in [&a, &b, &c] {
        n.rules.register(reg(10_001, 1, 1, 7), NOW).await.unwrap();
    }
    for n in [&a, &b] {
        assert_eq!(n.rules.deregister(&dereg(10_001, 7), NOW + 1_000).await.unwrap(), Outcome::Deregistered);
    }
    let (r, o) = a.rules.register(reg(10_001, 1, 1, 7), NOW + 2_000).await.unwrap();
    assert_eq!((o, r.stale, r.stored_epoch), (Outcome::IgnoredOlder, true, 7), "a late copy is STALE");
    sync_pair(&a.store, &c.store, NOW + 3_000);
    sync_pair(&b.store, &c.store, NOW + 3_000);
    for n in [&a, &b, &c] {
        assert_eq!(ids(n, pb::QueryRequest::default(), NOW + 3_000).await, vec![], "gone everywhere");
        assert_eq!(n.store.tombstone(10_001, NOW + 3_000), Some(7));
    }
    // After the tombstone's 60 s the client can register with a higher epoch as usual.
    let (_, o) = c.rules.register(reg(10_001, 1, 1, 8), NOW + 4_000).await.unwrap();
    assert_eq!(o, Outcome::Created);
}

// ---- dead-client bouncing ---------------------------------------------------------------------

/// A client dies (no more heartbeats). The three nodes heard its last heartbeat at slightly
/// different times. Anti-entropy rounds between them never revive it past the last node's own
/// expiry (expired items are never sent; a received entry keeps only its remaining lease), so it
/// is gone from all three within one lease of its last heartbeat, and stays gone.
#[tokio::test]
async fn dead_client_disappears_from_all_three_within_one_lease_without_ping_pong() {
    let (a, b, c) = (node(), node(), node());
    for n in [&a, &b, &c] {
        n.rules.register(reg(10_001, 1, 1, 1), NOW).await.unwrap();
    }
    // The last heartbeat reached the nodes at +10.0 s, +10.2 s and +10.4 s; then the client died.
    for (n, at) in [(&a, 10_000), (&b, 10_200), (&c, 10_400)] {
        n.rules.heartbeat(&hb(10_001, 1, 1), NOW + at).await.unwrap();
    }
    let last = NOW + 10_400 + LEASE; // the latest expiry of the three
    let nodes = [&a, &b, &c];
    // Every 100 ms: each node sweeps, and some pair runs an anti-entropy exchange.
    let mut t = NOW + 10_000;
    let mut k = 0;
    while t <= last + 60_000 {
        for n in nodes {
            n.store.sweep(t);
        }
        let (x, y) = [(0, 1), (1, 2), (0, 2)][k % 3];
        sync_pair(&nodes[x].store, &nodes[y].store, t);
        let alive = nodes.iter().filter(|n| n.store.digest().1 > 0).count();
        if t >= last {
            assert_eq!(alive, 0, "still listed on {alive} node(s) at +{} ms", t - NOW);
        }
        t += 100;
        k += 1;
    }
    // And no node took an expired item.
    assert_eq!(a.store.apply(vec![SyncItem::Entry { reg: pb::Registration { client_id: 10_001, epoch: 1, ..Default::default() }, remaining_ms: 0 }], last), 0);
}

// ---- notes acked while the storage is down (P4, pre-lab) ---------------------------------------

fn p4_note(id: &str, to: ClientId) -> pb::LeaveNoteRequest {
    pb::LeaveNoteRequest {
        request_id: format!("p4-ln-{id}"),
        note: Some(pb::Note {
            note_id: id.into(),
            to,
            from: 10_002,
            kind: pb::NoteKind::ReturnResource as i32,
            resource_id: 7,
            lease_id: format!("L-{id}"),
            ..Default::default()
        }),
    }
}

fn p4_delivered(reply: &pb::RegisterReply) -> Vec<String> {
    let mut ids: Vec<String> = reply.notes.iter().map(|n| n.note_id.clone()).collect();
    ids.sort();
    ids
}

async fn p4_flush(n: &Node) {
    let t = Instant::now();
    while n.store.pending_backup() > 0 {
        assert!(t.elapsed() < Duration::from_secs(5), "queue not flushed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A node started from the storage alone, as after a restart.
async fn p4_restarted(st: &Arc<S3DirectoryStore>, now: u64) -> Node {
    let fresh = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    fresh.store.load_backup(now).await.unwrap();
    fresh.store.set_ready();
    fresh
}

/// A note stored before the outage and acked while the storage is down: the queued ack reaches
/// the storage when it returns, so a restarted node does not deliver the note again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_note_acked_while_the_storage_is_down_stays_acked_after_a_restart() {
    let fake = FakeS3::start().await;
    let st = backup(&fake, "ack-down").await;
    let n = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    n.store.set_ready();
    n.store.spawn_background(Duration::from_secs(3600));
    assert_eq!(n.rules.leave_note(p4_note("n1", 10_001), NOW).await.unwrap(), Outcome::NoteAdded);
    p4_flush(&n).await; // n1 is in the storage, not acked

    fake.set_down(true);
    let (reply, _) = n.rules.register(reg(10_001, 1, 1, 1), NOW + 1).await.unwrap();
    assert_eq!(p4_delivered(&reply), ["n1"]);
    let ack = pb::AckNotesRequest { request_id: "p4-a1".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
    n.rules.ack_notes(&ack).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_500)).await; // a retry round fails meanwhile
    assert!(n.store.pending_backup() >= 1, "the ack waits in the queue");

    fake.set_down(false);
    p4_flush(&n).await;
    let fresh = p4_restarted(&st, NOW + 2).await;
    let (reply, _) = fresh.rules.register(reg(10_001, 1, 1, 2), NOW + 3).await.unwrap();
    assert!(p4_delivered(&reply).is_empty(), "the acked note came back after the restart");
}

/// A note left AND acked while the storage is down: the queue holds one op for it. The storage
/// must still learn that the note was handled (an acked record), or a restarted node takes a
/// late LeaveNote retry with the same note_id as new and delivers it a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_note_left_and_acked_while_the_storage_is_down_is_not_delivered_again_after_a_restart() {
    let fake = FakeS3::start().await;
    let st = backup(&fake, "add-ack-down").await;
    let n = node_with(MemoryFirstStore::unready(Some(st.clone()), Times::default()));
    n.store.set_ready();
    n.store.spawn_background(Duration::from_secs(3600));

    fake.set_down(true);
    assert_eq!(n.rules.leave_note(p4_note("n1", 10_001), NOW).await.unwrap(), Outcome::NoteAdded);
    let (reply, _) = n.rules.register(reg(10_001, 1, 1, 1), NOW + 1).await.unwrap();
    assert_eq!(p4_delivered(&reply), ["n1"]);
    let ack = pb::AckNotesRequest { request_id: "p4-a2".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
    n.rules.ack_notes(&ack).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    fake.set_down(false);
    p4_flush(&n).await;
    let stored: Vec<(String, bool)> =
        st.all_notes().await.unwrap().into_iter().map(|(_, s)| (s.note.note_id, s.acked)).collect();
    assert_eq!(stored, [("n1".to_string(), true)], "the storage holds n1 as handled");

    let fresh = p4_restarted(&st, NOW + 2).await;
    let late = fresh.rules.leave_note(p4_note("n1", 10_001), NOW + 3).await.unwrap();
    assert_eq!(late, Outcome::NoteDuplicate, "a late LeaveNote retry is a duplicate");
    let (reply, _) = fresh.rules.register(reg(10_001, 1, 1, 2), NOW + 4).await.unwrap();
    assert!(p4_delivered(&reply).is_empty(), "n1 delivered a second time after the restart");
}
