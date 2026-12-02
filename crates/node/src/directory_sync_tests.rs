//! Tests of `directory_sync.rs` (D-19): real gRPC between in-process nodes, memory-first stores
//! without a backup.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::DirectoryConfig;
use common::{ClientId, NodeId, pb};

use super::*;
use crate::directory::{DirectoryRules, DirectoryStore};
use crate::memory_first::MemoryFirstStore;

/// A node: its store, rules and the DirectorySync service on a free port.
pub(crate) struct TestNode {
    pub id: NodeId,
    pub addr: String,
    pub store: Arc<MemoryFirstStore>,
    pub rules: Arc<DirectoryRules>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for TestNode {
    fn drop(&mut self) {
        self.server.abort();
    }
}

pub(crate) async fn start_node(id: NodeId, store: Arc<MemoryFirstStore>) -> TestNode {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let svc = pb::directory_sync_server::DirectorySyncServer::new(SyncService::new(store.clone(), id));
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener))
            .await
            .unwrap();
    });
    let rules = Arc::new(DirectoryRules::new(store.clone(), DirectoryConfig::default()));
    TestNode { id, addr, store, rules, server }
}

pub(crate) fn syncer(me: &TestNode, others: &[&TestNode]) -> Syncer {
    let peers: Vec<(NodeId, String)> = others.iter().map(|n| (n.id, n.addr.clone())).collect();
    Syncer::new(me.store.clone(), me.id, &peers).unwrap()
}

fn reg(id: ClientId, x: u32, epoch: u64) -> pb::RegisterRequest {
    pb::RegisterRequest {
        request_id: format!("r-{id}-{epoch}"),
        client_id: id,
        role: "hospital".into(),
        zone: Some(pb::Zone { x, y: 0 }),
        endpoint: format!("127.0.0.1:{}", 40_000 + id % 10_000),
        offers: vec![],
        epoch,
    }
}

fn now() -> u64 {
    crate::directory_service::now_ms()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_round_each_way_makes_two_copies_equal() {
    let a = start_node(1, Arc::new(MemoryFirstStore::new())).await;
    let b = start_node(2, Arc::new(MemoryFirstStore::new())).await;
    // a: 300 clients; b: 150 of them at a higher epoch (a zone move a missed), 50 that a lacks,
    // and a Deregister of one client that a still holds.
    for id in 10_000..10_300u32 {
        a.rules.register(reg(id, 1, 1), now()).await.unwrap();
    }
    for id in 10_000..10_150u32 {
        b.rules.register(reg(id, 3, 2), now()).await.unwrap();
    }
    for id in 10_300..10_350u32 {
        b.rules.register(reg(id, 2, 1), now()).await.unwrap();
    }
    b.rules.deregister(&pb::DeregisterRequest { request_id: "d".into(), client_id: 10_299, epoch: 1 }, now()).await.unwrap();
    assert_ne!(a.store.digest().0, b.store.digest().0);
    let s = syncer(&a, &[&b]).round(2).await.unwrap();
    eprintln!("{s:?}");
    assert_eq!(a.store.digest().0, b.store.digest().0, "equal after one round started by a");
    assert_eq!((s.pulled, s.pushed), (150 + 50 + 1, 150 - 1), "a took b's higher items, b took a's");
    let q = |n: &TestNode| {
        let r = n.rules.clone();
        async move { r.query(&pb::QueryRequest::default(), now()).await.unwrap() }
    };
    let (qa, qb) = (q(&a).await, q(&b).await);
    assert_eq!(qa.iter().map(|r| (r.client_id, r.epoch)).collect::<Vec<_>>(),
               qb.iter().map(|r| (r.client_id, r.epoch)).collect::<Vec<_>>());
    assert_eq!(qa.len(), 349, "350 clients, one deregistered");
    assert!(qa.iter().filter(|r| r.client_id < 10_150).all(|r| r.epoch == 2 && r.zone == Some(pb::Zone { x: 3, y: 0 })));
    // A second round finds nothing to do.
    let s = syncer(&a, &[&b]).round(2).await.unwrap();
    assert_eq!((s.buckets_differing, s.pulled, s.pushed), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_takes_the_first_peer_that_answers_and_gives_up_after_2_s() {
    let a = start_node(1, Arc::new(MemoryFirstStore::new())).await;
    let b = start_node(2, Arc::new(MemoryFirstStore::new())).await;
    for id in 10_000..10_020u32 {
        b.rules.register(reg(id, 1, 1), now()).await.unwrap();
    }
    // Peer 3 is an address nobody listens on.
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string();
    let peers = vec![(2, b.addr.clone()), (3, dead.clone())];
    let s = Syncer::new(a.store.clone(), 1, &peers).unwrap().startup().await.expect("peer 2 answers");
    assert_eq!((s.peer, s.pulled), (2, 20));
    // No live peer at all: None, after at most about 2 s.
    let lonely = Arc::new(MemoryFirstStore::new());
    let t = Instant::now();
    assert!(Syncer::new(lonely, 1, &[(3, dead)]).unwrap().startup().await.is_none());
    assert!(t.elapsed() < Duration::from_millis(2_500), "{:?}", t.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_still_rebuilding_does_not_take_part() {
    let a = start_node(1, Arc::new(MemoryFirstStore::new())).await;
    let b = start_node(2, Arc::new(MemoryFirstStore::unready(None, Default::default()))).await;
    assert!(syncer(&a, &[&b]).round(2).await.is_err());
    b.store.set_ready();
    assert!(syncer(&a, &[&b]).round(2).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_digest_call_shows_equal_copies() {
    let a = start_node(1, Arc::new(MemoryFirstStore::new())).await;
    let b = start_node(2, Arc::new(MemoryFirstStore::new())).await;
    for n in [&a, &b] {
        n.rules.register(reg(10_001, 1, 1), now()).await.unwrap();
    }
    let digest = |addr: String| async move {
        let mut c = pb::directory_sync_client::DirectorySyncClient::connect(format!("http://{addr}")).await.unwrap();
        c.digest(pb::DigestRequest {}).await.unwrap().into_inner()
    };
    let (da, db) = (digest(a.addr.clone()).await, digest(b.addr.clone()).await);
    assert_eq!((da.node_id, db.node_id), (1, 2));
    assert_eq!((da.digest, da.entries, da.ready), (db.digest, 1, true));
    assert_eq!(da.bucket_hashes.len(), 256);
    let _ = a.store.list().await;
}
