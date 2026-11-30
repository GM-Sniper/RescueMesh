//! D-08 evidence tests: 3 nodes in one process, real gRPC between them, the in-process fake
//! S3 gateway (`fake_s3.rs`) as the store. No Docker, no SeaweedFS.
//! Results: docs/p4-peer-sync.md. Run with `--nocapture` to see the timings.

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use common::NodeId;
use common::config::{ClusterConfig, SharedStateConfig, StateBackend};
use common::pb;
use common::pb::peer_sync_client::PeerSyncClient;
use common::shared_state::{CommitOutcome, SharedState};

use super::*;
use crate::fake_s3::FakeS3;
use crate::s3_race_tests::{incident, plan, store};
use crate::s3_store::S3Store;

const BUCKET: &str = "peersync";
/// Long: no claim may be taken over during these tests.
const LEASE_MS: u64 = 10_000;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct TestNode {
    raw: Arc<S3Store>,
    sync: Option<Arc<PeerSync>>,
    store: Option<Arc<dyn SharedState>>,
    /// What this node's PeerSync server answers with. `None` = down (calls hang).
    slot: Arc<RwLock<Option<Arc<PeerSync>>>>,
    addr: String,
}

struct Cluster {
    fake: FakeS3,
    cfg: ClusterConfig,
    nodes: Vec<TestNode>,
}

impl Cluster {
    /// `n` nodes (ids 1..=n), servers listening, every node down.
    async fn new(n: u32, resources: u64) -> Cluster {
        let fake = FakeS3::start().await;
        let ports: Vec<u16> = (0..n).map(|_| free_port()).collect();
        let mut text = String::new();
        for (i, p) in ports.iter().enumerate() {
            text.push_str(&format!("[[nodes]]\nid = {}\naddr = \"127.0.0.1:{p}\"\n", i + 1));
        }
        text.push_str("[timing]\nconnect_timeout_ms = 300\n");
        let mut cfg = ClusterConfig::parse(&text).unwrap();
        cfg.shared_state = SharedStateConfig {
            backend: StateBackend::S3,
            endpoint: fake.endpoint.clone(),
            bucket: BUCKET.into(),
            lease_ms: LEASE_MS,
            request_timeout_ms: 2_500,
        };
        let mut nodes = Vec::new();
        for p in ports {
            let slot = Arc::new(RwLock::new(None));
            let addr = format!("127.0.0.1:{p}");
            let server = PeerSyncService::new(slot.clone()).into_server();
            let listen = addr.parse().unwrap();
            tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(server)
                    .serve(listen)
                    .await
                    .unwrap()
            });
            while tokio::net::TcpStream::connect(&addr).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            nodes.push(TestNode {
                raw: store(&fake, BUCKET, LEASE_MS, resources).await,
                sync: None,
                store: None,
                slot,
                addr,
            });
        }
        Cluster { fake, cfg, nodes }
    }

    fn node(&self, id: NodeId) -> &TestNode {
        &self.nodes[id as usize - 1]
    }

    /// Starts `id` with an empty copy (a fresh process: new incarnation) and serves it.
    async fn up(&mut self, id: NodeId, naive: bool) -> Arc<PeerSync> {
        let sync = PeerSync::start_with(id, &self.cfg, self.fake.client.clone(), naive).await.unwrap();
        let n = &mut self.nodes[id as usize - 1];
        n.store = Some(sync.wrap(n.raw.clone()));
        n.sync = Some(sync.clone());
        *n.slot.write().unwrap() = Some(sync.clone());
        sync
    }

    /// Kills `id`: its copy is gone, calls to it hang.
    fn down(&mut self, id: NodeId) {
        let n = &mut self.nodes[id as usize - 1];
        *n.slot.write().unwrap() = None;
        n.sync = None;
        n.store = None;
    }

    /// `id` stops answering but keeps its copy (partitioned or muted).
    fn pause(&self, id: NodeId) {
        *self.node(id).slot.write().unwrap() = None;
    }

    fn resume(&self, id: NodeId) {
        *self.node(id).slot.write().unwrap() = self.node(id).sync.clone();
    }

    fn sync(&self, id: NodeId) -> &Arc<PeerSync> {
        self.node(id).sync.as_ref().unwrap()
    }

    fn store(&self, id: NodeId) -> &Arc<dyn SharedState> {
        self.node(id).store.as_ref().unwrap()
    }

    /// Waits until every node in `ids` holds `want` records and all hashes are equal.
    async fn converge(&self, ids: &[NodeId], want: usize, within: Duration) -> bool {
        let end = Instant::now() + within;
        loop {
            let views: Vec<(String, usize)> = ids.iter().map(|&i| self.sync(i).copy_hash()).collect();
            if views.iter().all(|v| v.1 == want && v.0 == views[0].0) {
                return true;
            }
            if Instant::now() > end {
                eprintln!("not converged: {views:?}");
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for(&self, id: NodeId, want: usize, within: Duration) {
        let end = Instant::now() + within;
        while self.sync(id).copy_hash().1 < want {
            assert!(Instant::now() < end, "node {id} never reached {want} records");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Commits plan `name` for incident `inc` on resource `r` through node `id`.
async fn commit(c: &Cluster, id: NodeId, name: &str, inc: u64, r: u64) {
    let out = c.store(id).commit(name, incident(inc), plan(inc, &[r])).await;
    assert_eq!(out, CommitOutcome::Committed, "{name}");
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

// ---- 1. Rejoin after ~2,000 commits ------------------------------------------------------

/// Two lanes (node 1 on resources 1-5, node 2 on 6-10), each `n` times: commit a plan, then
/// resolve it, so 4n records in all (plans and resolutions).
async fn two_lanes(c: &Cluster, n: u64) {
    let lane = |id: NodeId, first: u64| {
        let s = c.store(id).clone();
        async move {
            for i in 0..n {
                let inc = id as u64 * 1_000_000 + i + 1;
                let out = s.commit(&format!("p{id}-{i}"), incident(inc), plan(inc, &[first + i % 5])).await;
                assert_eq!(out, CommitOutcome::Committed);
                s.resolve(&format!("r{id}-{i}"), inc).await.unwrap();
            }
        }
    };
    tokio::join!(lane(1, 1), lane(2, 6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoin_after_2000_commits_matches_the_peers() {
    let mut c = Cluster::new(3, 10).await;
    c.up(1, false).await;
    c.up(2, false).await;
    let started = Instant::now();
    two_lanes(&c, 500).await; // node 3 is down for all of it
    let wrote = started.elapsed();
    assert!(c.converge(&[1, 2], 2_000, Duration::from_secs(20)).await);

    // Peer path, three times (each a fresh process: empty copy, new incarnation).
    let mut peer_ms = Vec::new();
    for _ in 0..3 {
        c.down(3);
        let s3 = c.up(3, false).await;
        let out = s3.rejoin_sync().await;
        assert!(matches!(out.source, RejoinSource::Peer(_)), "{out:?}");
        assert_eq!(out.records, 2_000);
        assert!(c.converge(&[1, 2, 3], 2_000, Duration::from_secs(10)).await);
        assert_eq!(c.sync(3).keys(), c.sync(1).keys(), "holds exactly what the peers hold");
        peer_ms.push(ms(out.took));
    }

    // Store path: the load alone, three times...
    let mut load_ms = Vec::new();
    for _ in 0..3 {
        let t = Instant::now();
        let bodies = c.sync(3).load_from_store().await.unwrap();
        load_ms.push(ms(t.elapsed()));
        assert_eq!(bodies.len(), 2_000);
    }
    // ...and the whole fallback rejoin: no peer answers, 2 s wait, then the load.
    c.pause(1);
    c.pause(2);
    c.down(3);
    let s3 = c.up(3, false).await;
    let out = s3.rejoin_sync().await;
    assert_eq!(out.source, RejoinSource::Store);
    assert_eq!(out.records, 2_000);
    assert_eq!(s3.store_loaded_keys(), c.sync(1).keys(), "the store holds the same 2,000");
    c.resume(1);
    c.resume(2);
    for p in [1, 2] {
        assert_eq!(c.sync(p).conflicts(), 0);
    }

    eprintln!(
        "REJOIN 2000: wrote in {:.0} ms | peer sync ms {:?} | store load ms {:?} | store fallback rejoin {:.0} ms",
        ms(wrote),
        peer_ms.iter().map(|x| x.round()).collect::<Vec<_>>(),
        load_ms.iter().map(|x| x.round()).collect::<Vec<_>>(),
        ms(out.took)
    );
}

// ---- 2. Gap repair ------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_push_is_detected_as_a_gap_and_filled() {
    let mut c = Cluster::new(3, 30).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    c.sync(1).set_drop_push(Some(Box::new(|peer, n| peer == 2 && n.seq == 11)));
    for i in 1..=20 {
        commit(&c, 1, &format!("g{i}"), i, i).await;
    }
    assert!(c.converge(&[1, 2, 3], 20, Duration::from_secs(10)).await);
    let s2 = &c.sync(2).stats;
    assert!(s2.gap_requests.load(Ordering::Relaxed) >= 1, "node 2 saw the gap");
    assert!(s2.gaps_filled.load(Ordering::Relaxed) >= 1, "and filled it");
    assert_eq!(c.sync(3).stats.gap_requests.load(Ordering::Relaxed), 0, "node 3 lost nothing");
    eprintln!(
        "GAP: node 2 gap_requests={} gaps_filled={}; hashes {:?}",
        s2.gap_requests.load(Ordering::Relaxed),
        s2.gaps_filled.load(Ordering::Relaxed),
        (1..=3).map(|i| c.sync(i).copy_hash()).collect::<Vec<_>>()
    );
}

/// A lost LAST push shows no gap (nothing comes after it); anti-entropy repairs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_last_push_is_repaired_by_anti_entropy() {
    let mut c = Cluster::new(3, 30).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    c.sync(1).set_drop_push(Some(Box::new(|peer, n| peer == 2 && n.seq == 20)));
    for i in 1..=20 {
        commit(&c, 1, &format!("t{i}"), i, i).await;
    }
    c.wait_for(3, 20, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(c.sync(2).copy_hash().1, 19, "node 2 misses the last one");
    c.sync(2).spawn_anti_entropy(Duration::from_millis(200));
    assert!(c.converge(&[1, 2, 3], 20, Duration::from_secs(5)).await);
    assert_eq!(c.sync(2).stats.gap_requests.load(Ordering::Relaxed), 0);
}

// ---- 3. Incarnations ----------------------------------------------------------------------

/// Node 1 pushes record 101 to A (node 2) only, then restarts while only B (node 3)
/// answers, and commits 50 more. Then A comes back and rejoins.
async fn incarnation_scenario(naive: bool) -> Cluster {
    let mut c = Cluster::new(3, 160).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    for i in 1..=100 {
        commit(&c, 1, &format!("q{i}"), i, i).await;
    }
    assert!(c.converge(&[1, 2, 3], 100, Duration::from_secs(10)).await);

    c.sync(1).set_drop_push(Some(Box::new(|peer, _| peer == 3)));
    commit(&c, 1, "q101", 101, 101).await;
    c.wait_for(2, 101, Duration::from_secs(5)).await;
    assert_eq!(c.sync(3).copy_hash().1, 100);

    c.pause(2); // A goes away holding record 101
    c.down(1);
    let s1 = c.up(1, naive).await;
    let out = s1.rejoin_sync().await;
    assert_eq!(out.source, RejoinSource::Peer(3), "only B answers");
    assert_eq!(out.records, 100);
    assert_eq!(s1.incarnation(), if naive { 1 } else { 2 });

    for i in 102..=151 {
        commit(&c, 1, &format!("q{i}"), i, i).await;
    }
    c.wait_for(3, 150, Duration::from_secs(5)).await;

    c.resume(2); // A is back and rejoins, as after a mute
    let out = c.sync(2).rejoin_sync().await;
    assert!(matches!(out.source, RejoinSource::Peer(_)));
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incarnations_let_copies_converge_after_a_restart() {
    let c = incarnation_scenario(false).await;
    assert!(c.converge(&[1, 2, 3], 151, Duration::from_secs(10)).await);
    for id in 1..=3 {
        assert!(c.sync(id).keys().contains(&"requests/q101".to_string()), "node {id} has 101");
        assert_eq!(c.sync(id).conflicts(), 0);
    }
    eprintln!(
        "INCARNATION: converged, hashes {:?}",
        (1..=3).map(|i| c.sync(i).copy_hash()).collect::<Vec<_>>()
    );
}

/// The same run with naive numbering (no incarnation, continue from the peers' seq): the
/// restarted node gives its first new record number 101 again, and the copies never agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn naive_renumbering_diverges() {
    let c = incarnation_scenario(true).await;
    tokio::time::sleep(Duration::from_secs(2)).await; // ample time to converge, if it could
    let (a, b) = (c.sync(2).keys(), c.sync(3).keys());
    assert!(a.contains(&"requests/q101".to_string()));
    assert!(!a.contains(&"requests/q102".to_string()), "A thinks it already has number 101");
    assert!(!b.contains(&"requests/q101".to_string()), "B never gets the old 101");
    assert_ne!(c.sync(2).copy_hash().0, c.sync(3).copy_hash().0);
    eprintln!(
        "NAIVE: diverged, hashes {:?}",
        (1..=3).map(|i| c.sync(i).copy_hash()).collect::<Vec<_>>()
    );
}

// ---- 4. Commit landed, push never sent ----------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_never_pushed_is_still_found_through_the_store() {
    let mut c = Cluster::new(3, 10).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    commit(&c, 1, "warm", 1, 1).await;
    assert!(c.converge(&[1, 2, 3], 1, Duration::from_secs(5)).await);

    // Node 1's commit reaches the store, then node 1 dies before pushing.
    let edge = plan(77, &[2]);
    let out = c.node(1).raw.commit("edge", incident(77), edge.clone()).await;
    assert_eq!(out, CommitOutcome::Committed);
    c.down(1);

    for id in [2, 3] {
        assert_eq!(c.sync(id).lookup_plan("edge"), None, "not in node {id}'s copy");
        assert_eq!(
            c.store(id).lookup_request("edge").await.unwrap(),
            Some(edge.clone()),
            "node {id} answers through the store"
        );
    }
    // The restarted node too, after a peer rejoin that cannot know about it.
    let s1 = c.up(1, false).await;
    assert!(matches!(s1.rejoin_sync().await.source, RejoinSource::Peer(_)));
    assert_eq!(s1.lookup_plan("edge"), None);
    assert_eq!(c.store(1).lookup_request("edge").await.unwrap(), Some(edge));
    assert!(c.converge(&[1, 2, 3], 1, Duration::from_secs(5)).await);

    // The debug call the lab uses: SyncSince(only_listed, nothing) = just the hash.
    for id in 1..=3 {
        let mut client = PeerSyncClient::connect(format!("http://{}", c.node(id).addr)).await.unwrap();
        let reply = client
            .sync_since(pb::SyncSinceRequest {
                from_node: 0,
                have: vec![],
                only_listed: true,
                max_records: 0,
            })
            .await
            .unwrap()
            .into_inner();
        assert!(reply.records.is_empty());
        assert_eq!((reply.copy_hash, reply.copy_records as usize), c.sync(id).copy_hash());
    }
}

// ---- 5. Readiness: store fallback ---------------------------------------------------------

/// Peers configured, none answers: the copy comes from the store after the 2 s wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_peer_answers_so_the_store_is_used_after_2_s() {
    let mut c = Cluster::new(3, 10).await;
    let s1 = c.up(1, false).await;
    commit(&c, 1, "solo", 1, 1).await;
    c.down(1);
    let s1b = c.up(1, false).await;
    assert_eq!(s1b.incarnation(), s1.incarnation() + 1, "next free incarnation");
    let out = s1b.rejoin_sync().await;
    assert_eq!(out.source, RejoinSource::Store);
    assert_eq!(out.records, 1);
    assert!(out.took >= REJOIN_PEER_WAIT && out.took < REJOIN_PEER_WAIT + Duration::from_secs(2), "{out:?}");
    assert_eq!(s1b.lookup_plan("solo"), Some(plan(1, &[1])));
}

/// A node that starts alone becomes ready through the rejoin rule (hook b) via the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_started_alone_becomes_ready_through_the_store_fallback() {
    let mut c = Cluster::new(1, 10).await;
    let raw = c.node(1).raw.clone();
    assert_eq!(raw.commit("before", incident(5), plan(5, &[3])).await, CommitOutcome::Committed);
    let sync = c.up(1, false).await;

    let peers = crate::peers::Peers::new(&c.cfg, 1).unwrap();
    let state = Arc::new(NodeState::new(1, c.cfg.clone(), peers).with_store(sync.wrap(raw)));
    sync.attach(&state);
    state.set_ready(false);
    crate::rejoin::rejoin(&state, "startup").await;

    assert!(state.is_ready());
    let out = sync.last_rejoin().unwrap();
    assert_eq!(out.source, RejoinSource::Store);
    assert_eq!(out.records, 1);
    assert_eq!(state.store.lookup_request("before").await.unwrap(), Some(plan(5, &[3])));
}
