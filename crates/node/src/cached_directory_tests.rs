//! Tests of `cached_directory.rs` (D-16), on the fake S3 gateway. Every "node" is its own
//! `S3Store` + `S3DirectoryStore` + `CachedDirectoryStore` on one shared bucket, as in the cluster.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::{DirectoryConfig, SharedStateConfig, StateBackend};
use common::{ClientId, pb};

use super::CachedDirectoryStore;
use crate::directory::{DirectoryError, DirectoryRules, DirectoryStore};
use crate::fake_s3::FakeS3;
use crate::s3_directory::S3DirectoryStore;
use crate::s3_store::S3Store;

const NOW: u64 = 1_764_513_600_000;
const TYPES: [pb::ResourceType; 4] = [
    pb::ResourceType::Ambulance,
    pb::ResourceType::FireTruck,
    pb::ResourceType::RescueTeam,
    pb::ResourceType::SupplyTruck,
];

async fn plain(fake: &FakeS3, bucket: &str) -> Arc<S3DirectoryStore> {
    let cfg = SharedStateConfig {
        backend: StateBackend::S3,
        endpoint: fake.endpoint.clone(),
        bucket: bucket.into(),
        lease_ms: 10_000,
        request_timeout_ms: 2_500,
        directory_repair_ms: 10_000,
    };
    let s3 = S3Store::connect(&cfg, Vec::new()).await.expect("fake gateway");
    Arc::new(S3DirectoryStore::new(Arc::new(s3)))
}

async fn node(fake: &FakeS3, bucket: &str) -> Arc<CachedDirectoryStore> {
    Arc::new(CachedDirectoryStore::new(plain(fake, bucket).await))
}

fn rules(st: Arc<dyn DirectoryStore>) -> DirectoryRules {
    DirectoryRules::new(st, DirectoryConfig::default())
}

/// xorshift64*: deterministic, no extra dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn reg(id: ClientId, x: u32, y: u32, epoch: u64, types: &[pb::ResourceType]) -> pb::RegisterRequest {
    pb::RegisterRequest {
        request_id: format!("r-{id}-{epoch}"),
        client_id: id,
        role: "hospital".into(),
        zone: Some(pb::Zone { x, y }),
        endpoint: format!("127.0.0.1:{}", 50_000 + id % 10_000),
        offers: types
            .iter()
            .enumerate()
            .map(|(i, t)| pb::Offer {
                resource_id: u64::from(id) * 10 + i as u64,
                owner: id,
                resource_type: *t as i32,
                quantity: 1,
                available: true,
                location: Some(pb::Zone { x, y }),
                lease_ms: 10_000,
            })
            .collect(),
        epoch,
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

fn q(zone: Option<(u32, u32)>, capability: i32, limit: u32) -> pb::QueryRequest {
    pb::QueryRequest {
        zone: zone.map(|(x, y)| pb::Zone { x, y }),
        capability,
        online_only: false,
        limit,
    }
}

/// Every query shape: any zone and each zone, x any capability and each type, x no limit and 3.
fn all_queries() -> Vec<pb::QueryRequest> {
    let zones = std::iter::once(None).chain((0..5).flat_map(|x| (0..5).map(move |y| Some((x, y)))));
    let mut out = Vec::new();
    for z in zones {
        for c in std::iter::once(0).chain(TYPES.iter().map(|t| *t as i32)) {
            for limit in [0, 3] {
                out.push(q(z, c, limit));
            }
        }
    }
    out
}

/// D-16: Query answers Unavailable until the first load, then from the cache. A restarted node
/// (a new cache on the same bucket) loads everything that is stored.
#[tokio::test]
async fn restart_loads_the_cache_before_serving_queries() {
    let fake = FakeS3::start().await;
    let writer = rules(node(&fake, "restart").await);
    // The writer's own cache is never loaded: its Queries would fail, its writes still land.
    for id in 10_001..10_031u32 {
        writer.register(reg(id, id % 5, id % 3, 1, &[TYPES[id as usize % 4]]), NOW).await.unwrap();
    }
    let restarted = node(&fake, "restart").await;
    assert!(!restarted.is_loaded());
    let err = rules(restarted.clone()).query(&q(None, 0, 0), NOW).await.unwrap_err();
    assert!(matches!(err, DirectoryError::Unavailable(_)), "{err:?}");
    assert_eq!(restarted.load().await.unwrap(), 30);
    let from_cache = rules(restarted.clone()).query(&q(None, 0, 0), NOW).await.unwrap();
    let from_store = rules(plain(&fake, "restart").await).query(&q(None, 0, 0), NOW).await.unwrap();
    assert_eq!(from_cache.len(), 30);
    assert_eq!(from_cache, from_store);
    assert_eq!(restarted.corrections(), 0, "the first load is not a correction");
}

/// D-16: a node that missed a Register (the client reached only the other two) answers without
/// it at first, and with it within one repair interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_missed_a_register_is_corrected_within_one_repair_interval() {
    let fake = FakeS3::start().await;
    let every = Duration::from_millis(300);
    let (n1, n2, n3) = (node(&fake, "missed").await, node(&fake, "missed").await, node(&fake, "missed").await);
    for n in [&n1, &n2, &n3] {
        n.spawn(every);
    }
    let t = Instant::now();
    while !(n1.is_loaded() && n2.is_loaded() && n3.is_loaded()) {
        assert!(t.elapsed() < Duration::from_secs(5), "first load");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let r = reg(10_001, 2, 3, 7, &[pb::ResourceType::Ambulance]);
    rules(n1.clone()).register(r.clone(), NOW).await.unwrap();
    rules(n2.clone()).register(r, NOW).await.unwrap(); // a retry there: no write, cache untouched
    let written = Instant::now();
    let ambulance_23 = q(Some((2, 3)), pb::ResourceType::Ambulance as i32, 0);
    for n in [&n1, &n2] {
        assert_eq!(rules((*n).clone()).query(&ambulance_23, NOW).await.unwrap().len(), 1, "seen at once by a node that wrote or read it");
    }
    let n3_rules = rules(n3.clone());
    loop {
        if n3_rules.query(&ambulance_23, NOW).await.unwrap().len() == 1 {
            break;
        }
        // One interval, plus a scan of one record on the fake (a few ms), plus scheduling slack.
        assert!(written.elapsed() < every + Duration::from_millis(200), "node 3 still without it after {:?}", written.elapsed());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    eprintln!("node 3 corrected after {:?} (interval {every:?})", written.elapsed());
    assert!(n3.corrections() >= 1);
}

/// D-16: a lost version-checked put sets the cache to what the store holds now.
#[tokio::test]
async fn a_lost_put_takes_the_stored_record() {
    let fake = FakeS3::start().await;
    let n1 = node(&fake, "lost").await;
    n1.load().await.unwrap();
    let other = plain(&fake, "lost").await;
    rules(n1.clone()).register(reg(10_001, 1, 1, 1, &[]), NOW).await.unwrap();
    let (cur, old_version) = n1.get(10_001).await.unwrap().unwrap();
    // Another node moves the client meanwhile.
    rules(other.clone()).register(reg(10_001, 4, 4, 2, &[]), NOW).await.unwrap();
    // n1 now tries a swap with the old version: lost, and its cache takes the stored (4,4) entry.
    let mut flagged = cur.clone();
    flagged.suspect = Some(pb::Suspect { reporter: 10_002, reported_at_ms: NOW, reported_epoch: 1 });
    assert!(!n1.put(flagged, Some(old_version), NOW).await.unwrap());
    let listed = n1.list().await.unwrap();
    assert_eq!((listed[0].epoch, listed[0].zone), (2, Some(pb::Zone { x: 4, y: 4 })));
}

/// D-16: after random Register / zone-move / ReportSuspect calls, each sent to a random subset
/// of the 3 nodes (some concurrently, so some swaps are lost), every node's cache equals the
/// store after one repair pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_ops_on_3_nodes_every_cache_matches_the_store_after_one_repair() {
    let fake = FakeS3::start().await;
    let nodes = [node(&fake, "random").await, node(&fake, "random").await, node(&fake, "random").await];
    for n in &nodes {
        n.load().await.unwrap();
    }
    let store = plain(&fake, "random").await;
    let mut rng = Rng(0x5EED_1234_ABCD_0001);
    let mut epochs = std::collections::HashMap::<ClientId, u64>::new();
    let mut ops = 0;
    for _round in 0..80 {
        let id = 10_001 + rng.below(15) as ClientId;
        let kind = rng.below(3);
        let e = epochs.entry(id).or_insert(0);
        let req_reg = match kind {
            0 | 1 => {
                // 0: register (or re-register at a new epoch) in a random zone = also a zone move.
                *e += 1;
                let t = TYPES[rng.below(4) as usize];
                Some(reg(id, rng.below(5) as u32, rng.below(5) as u32, *e, &[t]))
            }
            _ => None,
        };
        let epoch_seen = if rng.below(2) == 0 { 0 } else { *e };
        let reporter = 10_100 + rng.below(5) as ClientId;
        // Which nodes the client reached: a random non-empty subset.
        let mask = 1 + rng.below(7);
        let mut calls = Vec::new();
        for (i, n) in nodes.iter().enumerate() {
            if mask & (1 << i) == 0 {
                continue;
            }
            let d = rules(n.clone());
            let r = req_reg.clone();
            let s = report(reporter, id, epoch_seen);
            calls.push(tokio::spawn(async move {
                match r {
                    Some(r) => d.register(r, NOW).await.map(|_| ()),
                    None => d.report_suspect(&s, NOW).await.map(|_| ()),
                }
            }));
        }
        for c in calls {
            c.await.unwrap().expect("directory call");
            ops += 1;
        }
    }
    let truth = store.list().await.unwrap();
    assert!(!truth.is_empty());
    let mut differed = 0;
    for n in &nodes {
        if n.list().await.unwrap() != truth {
            differed += 1;
        }
    }
    let mut fixed = 0;
    for (i, n) in nodes.iter().enumerate() {
        fixed += n.repair().await.unwrap();
        assert_eq!(n.list().await.unwrap(), truth, "node {} after one repair pass", i + 1);
    }
    eprintln!("{ops} calls; {differed} of 3 caches differed before the repair; {fixed} corrections");
    assert!(differed > 0, "the test should leave at least one node behind");
}

/// D-16: Query answers from the cache are identical to the old scan path's on the same data
/// (expired entries, suspects, zones, capabilities, limits).
#[tokio::test]
async fn query_from_the_cache_is_identical_to_the_scan() {
    let fake = FakeS3::start().await;
    let cached = node(&fake, "same").await;
    cached.load().await.unwrap();
    let d = rules(cached.clone());
    let mut rng = Rng(42);
    for id in 10_001..10_081u32 {
        let types: Vec<_> = (0..1 + rng.below(3)).map(|_| TYPES[rng.below(4) as usize]).collect();
        // Spread the write times, so some entries are expired at the later query times.
        let at = NOW - rng.below(3) * 20 * 60 * 1_000;
        d.register(reg(id, rng.below(5) as u32, rng.below(5) as u32, 1, &types), at).await.unwrap();
    }
    for target in (10_001..10_081u32).step_by(7) {
        d.report_suspect(&report(10_200, target, 0), NOW).await.unwrap();
    }
    let scan = rules(plain(&fake, "same").await);
    let mut compared = 0;
    for now in [NOW, NOW + 5 * 60 * 1_000, NOW + 25 * 60 * 1_000] {
        for req in all_queries() {
            assert_eq!(d.query(&req, now).await.unwrap(), scan.query(&req, now).await.unwrap(), "{req:?} at {now}");
            compared += 1;
        }
    }
    eprintln!("{compared} queries identical");
}
