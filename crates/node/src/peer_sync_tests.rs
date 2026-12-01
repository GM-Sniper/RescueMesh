//! D-08 evidence tests: 3 nodes in one process, real gRPC between them, the in-process fake
//! S3 gateway (`fake_s3.rs`) as the store. No Docker, no SeaweedFS.
//! Results: docs/p4-peer-sync.md. Run with `--nocapture` to see the timings.

use std::collections::BTreeSet;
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
            ..Default::default() // the directory fields (P4, Phase 2)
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

    /// Starts `id` with an empty copy (a fresh process: new incarnation), not yet served and
    /// STARTING (its rejoin has not run).
    async fn start(&mut self, id: NodeId, naive: bool) -> Arc<PeerSync> {
        let sync = PeerSync::start_with(id, &self.cfg, self.fake.client.clone(), naive).await.unwrap();
        let n = &mut self.nodes[id as usize - 1];
        n.store = Some(sync.wrap(n.raw.clone()));
        n.sync = Some(sync.clone());
        sync
    }

    /// `start`, served, and READY, as if its startup rejoin had found an empty bucket.
    async fn up(&mut self, id: NodeId, naive: bool) -> Arc<PeerSync> {
        let sync = self.start(id, naive).await;
        sync.mark_ready();
        self.resume(id);
        sync
    }

    /// `start` and served, still STARTING: a booting node about to run its rejoin.
    async fn boot(&mut self, id: NodeId) -> Arc<PeerSync> {
        let sync = self.start(id, false).await;
        self.resume(id);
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
    assert_eq!(s3.keys(), c.sync(1).keys(), "the store holds the same 2,000");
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
                floors: vec![],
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

// ---- 6. D-08c: records loaded from the store sync like any other ---------------------------

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// Every key the store holds, as the copies key them.
async fn store_keys(c: &Cluster, via: NodeId) -> Vec<String> {
    let keys: BTreeSet<String> = c.sync(via).load_from_store().await.unwrap().iter().map(Body::key).collect();
    keys.into_iter().collect()
}

/// Records moved between the nodes so far (sent in replies and push-backs, and applied).
fn traffic(c: &Cluster, ids: &[NodeId]) -> u64 {
    ids.iter()
        .map(|&i| {
            let s = &c.sync(i).stats;
            s.served.load(Ordering::Relaxed) + s.received.load(Ordering::Relaxed)
        })
        .sum()
}

/// Waits until no record moves for a whole second.
async fn quiet(c: &Cluster, ids: &[NodeId], within: Duration) -> bool {
    let end = Instant::now() + within;
    loop {
        let before = traffic(c, ids);
        tokio::time::sleep(Duration::from_secs(1)).await;
        if traffic(c, ids) == before {
            return true;
        }
        if Instant::now() > end {
            return false;
        }
    }
}

/// (a) Every node dies; the store keeps everything. Sequential boots: node 1 finds no ready
/// peer and loads from the store, numbering the records as its own; nodes 2 and 3 then sync
/// from it like after any rejoin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_restart_sequential_boots_sync_from_the_first_loader() {
    let mut c = Cluster::new(3, 10).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    two_lanes(&c, 50).await; // 200 records
    assert!(c.converge(&[1, 2, 3], 200, secs(10)).await);
    let before = c.sync(1).copy_hash();
    for id in 1..=3 {
        c.down(id);
    }

    let s1 = c.boot(1).await;
    let out1 = s1.rejoin_sync().await;
    assert_eq!(out1.source, RejoinSource::Store);
    assert_eq!(out1.records, 200);
    assert_eq!(s1.vector_lines(), 1, "one stream: node 1's new incarnation, 1..200");
    let s2 = c.boot(2).await;
    let out2 = s2.rejoin_sync().await;
    assert_eq!(out2.source, RejoinSource::Peer(1));
    let s3 = c.boot(3).await;
    let out3 = s3.rejoin_sync().await;
    assert!(matches!(out3.source, RejoinSource::Peer(_)), "{out3:?}");

    assert!(c.converge(&[1, 2, 3], 200, secs(10)).await, "every node holds every record");
    // The store's version of each record equals the one the commit path numbered: same hash.
    assert_eq!(c.sync(1).copy_hash(), before);
    let stored = store_keys(&c, 1).await;
    for id in 1..=3 {
        assert_eq!(c.sync(id).keys(), stored, "node {id}");
        assert_eq!(c.sync(id).conflicts(), 0);
        assert_eq!(c.sync(id).duplicates(), 0, "one loader, so one number per record");
        assert!(c.sync(id).lookup_plan("p1-0").is_some(), "answered from the copy");
    }
    eprintln!(
        "FULL RESTART: node 1 loaded {} in {:.0} ms; node 2 from node 1 in {:.0} ms; node 3 from {:?} in {:.0} ms; hashes {:?}",
        out1.records,
        ms(out1.took),
        ms(out2.took),
        out3.source,
        ms(out3.took),
        (1..=3).map(|i| c.sync(i).copy_hash()).collect::<Vec<_>>()
    );
}

/// (b) Nodes 1 and 2 restart at the same moment and cannot hear each other or node 3, so both
/// load from the store: two loaders. Node 3 stayed up with the copies it got from the commits.
/// Afterwards each node stores every record once, the copies match, and the exchange goes
/// quiet: every second number is recorded, so nothing is resent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_loaders_store_nothing_twice_and_go_quiet() {
    let mut c = Cluster::new(3, 10).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    two_lanes(&c, 50).await; // 200 records
    assert!(c.converge(&[1, 2, 3], 200, secs(10)).await);

    c.pause(3); // keeps its copy, answers nobody
    c.down(1);
    c.down(2);
    let s1 = c.start(1, false).await; // not served: 1 and 2 cannot hear each other
    let s2 = c.start(2, false).await;
    let (o1, o2) = tokio::join!(s1.rejoin_sync(), s2.rejoin_sync());
    assert_eq!((o1.source, o1.records), (RejoinSource::Store, 200));
    assert_eq!((o2.source, o2.records), (RejoinSource::Store, 200));

    for id in 1..=3 {
        c.resume(id);
        c.sync(id).spawn_anti_entropy(Duration::from_millis(100));
    }
    assert!(c.converge(&[1, 2, 3], 200, secs(10)).await);
    assert!(quiet(&c, &[1, 2, 3], secs(15)).await, "the exchange never went quiet");
    let before = traffic(&c, &[1, 2, 3]);
    tokio::time::sleep(secs(2)).await; // about 20 more anti-entropy rounds per node
    assert_eq!(traffic(&c, &[1, 2, 3]), before, "nothing resent");

    let stored = store_keys(&c, 3).await;
    for id in 1..=3 {
        let s = c.sync(id);
        assert_eq!(s.keys(), stored, "node {id} holds every record");
        assert_eq!(s.distinct_bodies(), 200, "node {id} stores each record once");
        assert!(s.duplicates() >= 200, "node {id} recorded the second numbers");
        assert_eq!(s.conflicts(), 0, "store version = commit version");
        assert_eq!(s.stats.gap_requests.load(Ordering::Relaxed), 0);
    }
    eprintln!(
        "TWO LOADERS: duplicates (numbers recorded, not stored) {:?}; stored bodies {:?}; hashes {:?}",
        (1..=3).map(|i| c.sync(i).duplicates()).collect::<Vec<_>>(),
        (1..=3).map(|i| c.sync(i).distinct_bodies()).collect::<Vec<_>>(),
        (1..=3).map(|i| c.sync(i).copy_hash()).collect::<Vec<_>>()
    );
}

/// (b) A real simultaneous boot of all three: the lowest id loads, the others wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_boot_lowest_id_loads_and_the_others_wait() {
    let mut c = Cluster::new(3, 10).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    two_lanes(&c, 25).await; // 100 records
    assert!(c.converge(&[1, 2, 3], 100, secs(10)).await);
    for id in 1..=3 {
        c.down(id);
    }
    let s1 = c.boot(1).await;
    let s2 = c.boot(2).await;
    let s3 = c.boot(3).await;
    let (o1, o2, o3) = tokio::join!(s1.rejoin_sync(), s2.rejoin_sync(), s3.rejoin_sync());
    assert_eq!(o1.source, RejoinSource::Store);
    assert!(matches!(o2.source, RejoinSource::Peer(_)), "{o2:?}");
    assert!(matches!(o3.source, RejoinSource::Peer(_)), "{o3:?}");
    assert!(c.converge(&[1, 2, 3], 100, secs(10)).await);
    for id in 1..=3 {
        assert_eq!(c.sync(id).duplicates(), 0, "only node 1 loaded");
    }
    eprintln!(
        "SIMULTANEOUS: node 1 {:?} {:.0} ms, node 2 {:?} {:.0} ms, node 3 {:?} {:.0} ms",
        o1.source,
        ms(o1.took),
        o2.source,
        ms(o2.took),
        o3.source,
        ms(o3.took)
    );
}

/// Every node exchanges with every other once (pull, then push back).
async fn exchange_all(c: &Cluster, ids: &[NodeId]) {
    for &a in ids {
        for &b in ids {
            if a != b {
                c.sync(a).sync_with(b).await.unwrap();
            }
        }
    }
}

/// (c) Node 1 restarts, so its first stream is closed. Once every node's vector (heard after
/// that) shows it whole, it leaves every vector; its records stay, and a node restarted later
/// still receives them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_streams_retire_and_the_vector_shrinks() {
    let mut c = Cluster::new(3, 30).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    for i in 1..=10 {
        commit(&c, 1, &format!("c{i}"), i, i).await;
    }
    assert!(c.converge(&[1, 2, 3], 10, secs(10)).await);
    c.down(1);
    let s1 = c.up(1, false).await; // incarnation 2: stream (1, 1) is closed
    assert!(matches!(s1.rejoin_sync().await.source, RejoinSource::Peer(_)));
    for i in 11..=15 {
        commit(&c, 1, &format!("c{i}"), i, i).await;
    }
    assert!(c.converge(&[1, 2, 3], 15, secs(10)).await);
    let before: Vec<usize> = (1..=3).map(|i| c.sync(i).vector_lines()).collect();
    assert_eq!(before, vec![2, 2, 2], "streams (1, 1) and (1, 2)");

    for _ in 0..3 {
        exchange_all(&c, &[1, 2, 3]).await;
    }
    let after: Vec<usize> = (1..=3).map(|i| c.sync(i).vector_lines()).collect();
    assert_eq!(after, vec![1, 1, 1], "only the open stream is left");
    for id in 1..=3 {
        assert_eq!(c.sync(id).floors().get(&1), Some(&2), "node {id}");
    }
    assert!(c.converge(&[1, 2, 3], 15, secs(5)).await, "the records stay");

    // A node restarted now has no floor: it still gets the retired stream's records.
    c.down(3);
    let s3 = c.up(3, false).await;
    let out = s3.rejoin_sync().await;
    assert!(matches!(out.source, RejoinSource::Peer(_)));
    assert_eq!(out.records, 15);
    assert!(c.converge(&[1, 2, 3], 15, secs(5)).await);
    for _ in 0..3 {
        exchange_all(&c, &[1, 2, 3]).await;
    }
    assert_eq!(s3.vector_lines(), 1, "and retires it in turn");
    eprintln!(
        "RETIRE: vector lines before {before:?}, after {after:?}; floors {:?}; restarted node 3 got {} records",
        c.sync(2).floors(),
        out.records
    );
}

/// The safety net's other branch: two different versions of one key are a conflict, and the
/// key is queued for a re-read from the store.
#[test]
fn two_versions_of_one_key_are_a_conflict_and_reread() {
    let mut copy = Copy::default();
    let body = |plan_res: u64| Body::Plan {
        request_id: "x".into(),
        incident: incident(1),
        plan: plan(1, &[plan_res]),
    };
    let rec = |origin, body| Numbered {
        origin,
        incarnation: 1,
        seq: 1,
        body: Arc::new(body),
    };
    assert!(copy.apply(&rec(1, body(1))));
    assert!(copy.apply(&rec(2, body(1))), "a second number for the same record is recorded");
    assert_eq!((copy.duplicates, copy.conflicts), (1, 0));
    assert!(copy.apply(&rec(3, body(2))));
    assert_eq!(copy.conflicts, 1);
    assert_eq!(copy.reread, vec!["requests/x".to_string()]);
    assert_eq!(copy.vector().len(), 3, "every number is in the vector");
}

/// The lower-id node hangs in its boot: it answers, but stays STARTING (its rejoin never
/// runs). The higher node waits at most 5 s for it, then loads from the store itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lower_node_hung_in_startup_delays_the_others_at_most_5_s() {
    let mut c = Cluster::new(3, 30).await;
    for id in 1..=3 {
        c.up(id, false).await;
    }
    for i in 1..=20 {
        commit(&c, 2, &format!("h{i}"), i, i).await;
    }
    assert!(c.converge(&[1, 2, 3], 20, secs(10)).await);
    for id in 1..=3 {
        c.down(id);
    }
    let hung = c.boot(1).await; // served, STARTING forever
    let s2 = c.boot(2).await; // node 3 stays down: its calls hang
    let t = Instant::now();
    let out = s2.rejoin_sync().await;
    let took = t.elapsed();
    assert_eq!((out.source, out.records), (RejoinSource::Store, 20));
    assert!(took >= STARTING_WAIT && took < secs(7), "ready after {took:?}");
    assert_eq!(hung.copy_state(), pb::CopyState::Starting, "node 1 is still hung");
    assert_eq!(s2.copy_state(), pb::CopyState::Ready);
    eprintln!("HUNG LOWER NODE: node 2 loaded {} from the store, ready after {:.0} ms", out.records, ms(took));
}
