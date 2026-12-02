//! Tests of `memory_first.rs` (D-17..D-19). Rules-level tests (the six problems, tombstones,
//! the storage stopped) are in `directory_d17_tests.rs`.

use super::*;
use crate::directory::{DirectoryRules, Outcome};
use common::config::DirectoryConfig;

const NOW: u64 = 1_764_513_600_000;

fn reg(id: ClientId, epoch: u64) -> pb::Registration {
    pb::Registration {
        client_id: id,
        role: "hospital".into(),
        zone: Some(pb::Zone { x: 1, y: 1 }),
        endpoint: format!("127.0.0.1:{}", 40_000 + id % 10_000),
        offers: vec![],
        epoch,
        expires_at_ms: 0,
        suspect: None,
    }
}

#[test]
fn bucket_hashes_follow_every_change_and_equal_tables_agree() {
    let a = MemoryFirstStore::new();
    let b = MemoryFirstStore::new();
    {
        let mut t = a.t.lock().unwrap();
        t.set_entry(reg(10_001, 1), None);
        t.set_entry(reg(10_257, 3), None); // same bucket as 10_001
        t.set_tomb(10_002, 5, NOW);
    }
    {
        let mut t = b.t.lock().unwrap();
        t.set_tomb(10_002, 5, NOW + 99); // the remaining time is not in the hash
        t.set_entry(reg(10_257, 3), None);
        t.set_entry(reg(10_001, 1), None);
    }
    assert_eq!(a.digest().0, b.digest().0, "same items, any order, same hashes");
    // Replace and remove: back to the same hashes as a table built directly.
    {
        let mut t = a.t.lock().unwrap();
        t.set_entry(reg(10_001, 2), None);
        t.drop_entry(10_257);
    }
    let c = MemoryFirstStore::new();
    {
        let mut t = c.t.lock().unwrap();
        t.set_entry(reg(10_001, 2), None);
        t.set_tomb(10_002, 5, NOW);
    }
    assert_eq!(a.digest().0, c.digest().0);
    assert_eq!(a.differing(&c.digest().0), Vec::<u32>::new());
    assert_eq!(a.differing(&b.digest().0).len(), 1, "only bucket 10_001 % 256 differs");
}

#[test]
fn apply_keeps_the_higher_item_and_never_takes_an_expired_one() {
    let s = MemoryFirstStore::new();
    let take = |items: Vec<SyncItem>| s.apply(items, NOW);
    assert_eq!(take(vec![SyncItem::Entry { reg: reg(10_001, 5), remaining_ms: 10_000 }]), 1);
    assert_eq!(take(vec![SyncItem::Entry { reg: reg(10_001, 4), remaining_ms: 10_000 }]), 0, "lower epoch");
    let mut flagged = reg(10_001, 5);
    flagged.suspect = Some(pb::Suspect { reporter: 10_009, reported_at_ms: NOW, reported_epoch: 5 });
    assert_eq!(take(vec![SyncItem::Entry { reg: flagged, remaining_ms: 10_000 }]), 1, "flag beats plain");
    assert_eq!(take(vec![SyncItem::Tomb { client_id: 10_001, epoch: 5, remaining_ms: 5_000 }]), 1, "tombstone beats flag");
    assert_eq!(take(vec![SyncItem::Entry { reg: reg(10_001, 5), remaining_ms: 10_000 }]), 0, "the tombstone stops it");
    assert_eq!(take(vec![SyncItem::Entry { reg: reg(10_001, 6), remaining_ms: 0 }]), 0, "expired: never taken");
    assert_eq!(take(vec![SyncItem::Entry { reg: reg(10_001, 6), remaining_ms: 7_000 }]), 1, "newer epoch beats the tombstone");
    assert_eq!(s.live(10_001).unwrap(), Live { epoch: 6, seq: 0, until_ms: NOW + 7_000 }, "own clock + remaining");
    assert_eq!(s.tombstone(10_001, NOW), None);
}

#[tokio::test]
async fn export_sends_remaining_leases_and_skips_expired_entries() {
    let s = MemoryFirstStore::new();
    s.put(reg(10_001, 1), None, NOW).await.unwrap(); // lease 30 s from NOW
    s.put(reg(10_002, 1), None, NOW - 40_000).await.unwrap(); // expired by NOW
    s.remove(10_003, 9, NOW).await.unwrap(); // tombstone 60 s
    let out = s.export(&[10_001, 10_002, 10_003], NOW + 1_000);
    assert_eq!(out, vec![
        SyncItem::Entry { reg: reg(10_001, 1), remaining_ms: 29_000 },
        SyncItem::Tomb { client_id: 10_003, epoch: 9, remaining_ms: 59_000 },
    ]);
}

#[tokio::test]
async fn the_sweep_removes_expired_entries_and_old_tombstones() {
    let s = MemoryFirstStore::new();
    s.put(reg(10_001, 1), None, NOW).await.unwrap();
    s.put(reg(10_002, 1), None, NOW).await.unwrap();
    s.set_live(10_002, Live { epoch: 1, seq: 3, until_ms: NOW + 90_000 }); // heartbeats kept it
    s.remove(10_003, 2, NOW).await.unwrap();
    assert_eq!(s.sweep(NOW + 30_001), 1, "10_001 expired");
    assert_eq!(s.digest().1, 1);
    assert_eq!(s.tombstone(10_003, NOW + 30_001), Some(2));
    s.sweep(NOW + 60_001);
    assert_eq!(s.digest().2, 0, "tombstone dropped after 60 s");
}

#[tokio::test]
async fn not_ready_answers_unavailable() {
    let s = Arc::new(MemoryFirstStore::unready(None, Times::default()));
    let d = DirectoryRules::new(s.clone(), DirectoryConfig::default());
    let q = pb::QueryRequest::default();
    assert!(matches!(d.query(&q, NOW).await, Err(DirectoryError::Unavailable(_))));
    s.set_ready();
    assert_eq!(d.query(&q, NOW).await.unwrap(), vec![]);
    let _ = Outcome::Created;
}
