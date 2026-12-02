//! P4, D-17..D-19 live tests: 3 real `node` binaries (memory-first directory, `backend = "s3"`)
//! on a live SeaweedFS 4.56 (deploy/seaweedfs-docker, one gateway per node), and P1's real
//! client code (`presence.rs`: Register, heartbeats every 10 s, Deregister, Query to all nodes).
//!
//!   cargo build --release -p node
//!   RESCUEMESH_S3_GATEWAYS=http://127.0.0.1:8331,http://127.0.0.1:8332,http://127.0.0.1:8333 \
//!     cargo test --release -p client --test directory_d17_live -- --ignored --test-threads=1 --nocapture
//!
//! `storage_stopped_*` hard-kills the three SeaweedFS containers (`docker kill`) and starts them
//! again (SEAWEED_CONTAINERS overrides the names). Every test empties and reuses one bucket
//! (`d17live`); a new bucket per run would use up the cluster's volumes.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use client::peer::FaultSwitch;
use client::presence::{Presence, StandInNoteHandler};
use common::config::{ClientIdentity, DirectoryConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
use common::pb;

const BUCKET: &str = "d17live";

fn node_bin() -> PathBuf {
    if let Ok(p) = std::env::var("NODE_BIN") {
        return p.into();
    }
    let exe = if cfg!(windows) { "node.exe" } else { "node" };
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/release").join(exe)
}

fn gateways() -> Vec<String> {
    let g: Vec<String> = std::env::var("RESCUEMESH_S3_GATEWAYS")
        .expect("RESCUEMESH_S3_GATEWAYS=http://..:8331,http://..:8332,http://..:8333")
        .split(',')
        .map(str::to_string)
        .collect();
    assert_eq!(g.len(), 3, "one gateway per node");
    g
}

/// One plain HTTP/1.0 call: (status, body).
fn http(host: &str, method: &str, path: &str) -> (String, String) {
    let Ok(mut s) = TcpStream::connect(host) else { return ("down".into(), String::new()) };
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    if write!(s, "{method} {path} HTTP/1.0\r\nHost: {host}\r\nContent-Length: 0\r\n\r\n").is_err() {
        return ("down".into(), String::new());
    }
    let mut reply = String::new();
    let _ = s.read_to_string(&mut reply);
    let status = reply.split_whitespace().nth(1).unwrap_or("").to_string();
    let body = reply.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

fn host(gateway: &str) -> String {
    gateway.trim_start_matches("http://").trim_end_matches('/').to_string()
}

/// Empties the bucket, then deletes it (SeaweedFS refuses a non-empty bucket: 409).
fn drop_bucket(gateway: &str) {
    let h = host(gateway);
    let t = Instant::now();
    loop {
        let (status, body) = http(&h, "GET", &format!("/{BUCKET}?list-type=2&max-keys=1000"));
        if status == "404" {
            return;
        }
        let keys: Vec<&str> = body.split("<Key>").skip(1).filter_map(|k| k.split("</Key>").next()).collect();
        if keys.is_empty() {
            break;
        }
        for k in keys {
            http(&h, "DELETE", &format!("/{BUCKET}/{k}"));
        }
    }
    loop {
        let (status, _) = http(&h, "DELETE", &format!("/{BUCKET}"));
        match status.as_str() {
            "204" | "200" | "404" => return,
            "409" if t.elapsed() < Duration::from_secs(60) => std::thread::sleep(Duration::from_millis(500)),
            s => panic!("DELETE /{BUCKET}: {s}"),
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

struct Cluster {
    dir: PathBuf,
    addrs: Vec<String>,
    children: Vec<Option<Child>>,
}

impl Cluster {
    fn start(tag: &str) -> Cluster {
        let gws = gateways();
        drop_bucket(&gws[0]);
        let dir = PathBuf::from(format!("D:/Temp/storage-scratch/d17/live-{tag}-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
        let nodes: String =
            addrs.iter().enumerate().map(|(i, a)| format!("[[nodes]]\nid = {}\naddr = \"{a}\"\n\n", i + 1)).collect();
        for (i, gw) in gws.iter().enumerate() {
            let cfg = format!("{nodes}[shared_state]\nbackend = \"s3\"\nendpoint = \"{gw}\"\nbucket = \"{BUCKET}\"\n");
            std::fs::write(dir.join(format!("node{}.toml", i + 1)), cfg).unwrap();
        }
        let mut c = Cluster { dir, addrs, children: vec![None, None, None] };
        for id in 1..=3 {
            c.spawn(id);
        }
        c
    }

    fn spawn(&mut self, id: usize) {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.dir.join(format!("node{id}.log"))).unwrap();
        let child = Command::new(node_bin())
            .args(["--id", &id.to_string(), "--config"])
            .arg(self.dir.join(format!("node{id}.toml")))
            .current_dir(&self.dir)
            .env("RUST_LOG", "info")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap_or_else(|e| panic!("cannot start {}: {e}", node_bin().display()));
        self.children[id - 1] = Some(child);
    }

    /// TerminateProcess / SIGKILL: nothing shuts down cleanly.
    fn kill(&mut self, id: usize) {
        if let Some(mut c) = self.children[id - 1].take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn nodes(&self) -> Vec<(u32, &str)> {
        self.addrs.iter().enumerate().map(|(i, a)| ((i + 1) as u32, a.as_str())).collect()
    }

    async fn digest(&self, id: usize) -> Option<pb::DigestReply> {
        let url = format!("http://{}", self.addrs[id - 1]);
        let mut c = tokio::time::timeout(Duration::from_secs(1), pb::directory_sync_client::DirectorySyncClient::connect(url))
            .await
            .ok()?
            .ok()?;
        tokio::time::timeout(Duration::from_secs(1), c.digest(pb::DigestRequest {})).await.ok()?.ok().map(|r| r.into_inner())
    }

    /// Until all three answer `ready` and their digests are equal (and `check` holds for them).
    async fn wait_agree(&self, limit: Duration, check: impl Fn(&pb::DigestReply) -> bool) -> Duration {
        let t = Instant::now();
        loop {
            let mut ds = Vec::new();
            for id in 1..=3 {
                ds.push(self.digest(id).await);
            }
            if ds.iter().all(|d| d.as_ref().is_some_and(|d| d.ready && check(d)))
                && ds.windows(2).all(|w| w[0].as_ref().unwrap().digest == w[1].as_ref().unwrap().digest)
            {
                return t.elapsed();
            }
            assert!(t.elapsed() < limit, "digests do not agree after {limit:?}: {:?}",
                    ds.iter().map(|d| d.as_ref().map(|d| (d.node_id, d.ready, d.entries, d.tombstones, d.digest))).collect::<Vec<_>>());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Mutes node `id` for `ms` (P3/P5's fault injection: the node goes silent, then wakes).
    async fn mute(&self, id: usize, ms: u64) {
        let url = format!("http://{}", self.addrs[id - 1]);
        let mut c = pb::node_client::NodeClient::connect(url).await.unwrap();
        let ack = c
            .inject_fault(pb::FaultCommand { fault_id: format!("mute-{}", now_ms()), target_node: id as u32, duration_ms: ms, issuer_node: 0, term: 0 })
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted, "mute refused");
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for id in 1..=3 {
            self.kill(id);
        }
    }
}

/// P1's client with this test's settings: resends to silent nodes are pushed far out (2 min),
/// so a node that missed a call is repaired only by the path under test.
fn cfg() -> DirectoryConfig {
    DirectoryConfig { retry_gap_ms: 120_000, retry_gap_max_ms: 120_000, ..DirectoryConfig::default() }
}

fn client(nodes: &[(u32, &str)], id: u32, zone: Zone) -> Arc<Presence> {
    let identity = ClientIdentity::new(id, "hospital", zone, &format!("127.0.0.1:{}", 30_000 + id % 10_000)).unwrap();
    let p = Presence::new(identity, nodes, cfg(), Arc::new(FaultSwitch::new()), Arc::new(StandInNoteHandler)).unwrap();
    p.set_offers(vec![pb::Offer {
        resource_id: u64::from(id) * 10,
        owner: id,
        resource_type: pb::ResourceType::Ambulance as i32,
        quantity: 1,
        available: true,
        location: Some(zone_to_pb(zone)),
        lease_ms: 10_000,
    }]);
    p
}

/// What node `id` alone answers for a zone: (client_id, epoch).
async fn on_node(c: &Cluster, id: usize, zone: Zone) -> Vec<(u32, u64)> {
    let only = [(id as u32, c.addrs[id - 1].as_str())];
    let probe = Presence::new(
        ClientIdentity::new(99_999, "probe", Zone::new(0, 0), "127.0.0.1:1").unwrap(),
        &only, DirectoryConfig::default(), Arc::new(FaultSwitch::new()), Arc::new(StandInNoteHandler),
    )
    .unwrap();
    match probe.query(pb::QueryRequest { zone: Some(zone_to_pb(zone)), ..Default::default() }).await {
        Ok(f) => f.registrations.iter().map(|r| (r.client_id, r.epoch)).collect(),
        Err(_) => vec![],
    }
}

async fn start_and_wait(tag: &str) -> Cluster {
    let c = Cluster::start(tag);
    c.wait_agree(Duration::from_secs(60), |_| true).await;
    eprintln!("cluster up, logs in {}", c.dir.display());
    c
}

/// Restart: a node killed hard and started again rebuilds from the storage + a peer. Measured:
/// from the restart to all three digests equal, with 300 clients heartbeating. 3 runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs 3 live S3 gateways and target/release/node"]
async fn restart_rebuilds_and_all_three_digests_match() {
    let mut c = start_and_wait("restart").await;
    let nodes = c.nodes();
    let mut clients = Vec::new();
    for k in 0..300u32 {
        let p = client(&nodes, 10_000 + k, Zone::new((k % 5) as u8, ((k / 5) % 5) as u8));
        p.register_until_ok().await.unwrap();
        clients.push(p);
    }
    let beats: Vec<_> = clients.iter().map(|p| p.spawn_heartbeats()).collect();
    c.wait_agree(Duration::from_secs(30), |d| d.entries == 300).await;
    tokio::time::sleep(Duration::from_secs(3)).await; // let the backups flush
    let mut times = Vec::new();
    for run in 1..=3 {
        let victim = [3, 1, 2][run - 1];
        c.kill(victim);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let t = Instant::now();
        c.spawn(victim);
        c.wait_agree(Duration::from_secs(60), |d| d.entries == 300).await;
        let took = t.elapsed();
        eprintln!("run {run}: node {victim} restarted; all 3 digests equal (300 entries) after {took:?}");
        times.push(took);
    }
    for b in beats {
        b.abort();
    }
    eprintln!("RESULT restart_to_digests_equal_ms {:?}", times.iter().map(|t| t.as_millis()).collect::<Vec<_>>());
}

fn containers() -> Vec<String> {
    std::env::var("SEAWEED_CONTAINERS")
        .unwrap_or_else(|_| "rescuemesh-seaweed-pc1-1,rescuemesh-seaweed-pc2-1,rescuemesh-seaweed-pc3-1".into())
        .split(',')
        .map(str::to_string)
        .collect()
}

fn docker(args: &[&str]) {
    let out = Command::new("docker").args(args).output().expect("docker");
    assert!(out.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&out.stderr));
}

/// The storage stopped (docker kill of all three SeaweedFS PCs): Queries and NEW Registrations
/// still work from memory; the queued backup is written once the storage returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs 3 live S3 gateways, target/release/node, and docker (kills the SeaweedFS containers)"]
async fn storage_stopped_queries_and_new_registrations_work_then_the_backup_flushes() {
    let c = start_and_wait("storage").await;
    let nodes = c.nodes();
    let old = client(&nodes, 10_001, Zone::new(1, 1));
    old.register_until_ok().await.unwrap();
    let names = containers();
    let mut args = vec!["kill"];
    args.extend(names.iter().map(String::as_str));
    docker(&args);
    let killed = Instant::now();
    eprintln!("SeaweedFS killed");
    // New registrations: answered from memory.
    let mut took = Vec::new();
    for k in 0..20u32 {
        let p = client(&nodes, 10_100 + k, Zone::new(2, 2));
        let t = Instant::now();
        p.register().await.expect("register with the storage down");
        took.push(t.elapsed().as_millis());
    }
    let found = on_node(&c, 2, Zone::new(2, 2)).await;
    assert_eq!(found.len(), 20, "Query from memory with the storage down");
    assert_eq!(on_node(&c, 1, Zone::new(1, 1)).await, vec![(10_001, old.epoch())]);
    eprintln!("RESULT storage_down register_ms {took:?}");
    let mut args = vec!["start"];
    args.extend(names.iter().map(String::as_str));
    docker(&args);
    let started = Instant::now();
    // The backup: directory/10100..10119 appear in the storage.
    let gw = host(&gateways()[0]);
    let t = Instant::now();
    loop {
        let all = (10_100..10_120u32).all(|id| http(&gw, "GET", &format!("/{BUCKET}/directory/{id}")).0 == "200");
        if all {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(180), "backup not flushed 180 s after the storage restart");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    eprintln!("RESULT storage_down_for_ms {} flushed_ms_after_start {}", (started - killed).as_millis(), started.elapsed().as_millis());
}

/// A node that missed a zone move (muted while the move was sent): healed by the client's next
/// heartbeat (UNKNOWN -> Register again; <= 10 s), or, with heartbeats paused, by anti-entropy
/// (<= 30 s plus one round).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs 3 live S3 gateways and target/release/node"]
async fn missed_zone_move_heals_by_heartbeat_and_by_anti_entropy() {
    for path in ["heartbeat", "anti-entropy"] {
        let c = start_and_wait(&format!("move-{path}")).await;
        let nodes = c.nodes();
        let p = client(&nodes, 10_001, Zone::new(1, 1));
        p.register_until_ok().await.unwrap();
        let beats = (path == "heartbeat").then(|| p.spawn_heartbeats());
        c.mute(3, 3_000).await;
        let moved = p.move_to(Zone::new(4, 4)).await.expect("move (nodes 1, 2)");
        tokio::time::sleep(Duration::from_millis(3_500)).await; // node 3 awake again, still behind
        let behind = on_node(&c, 3, Zone::new(4, 4)).await;
        let t = Instant::now();
        loop {
            if on_node(&c, 3, Zone::new(4, 4)).await == vec![(10_001, moved.epoch)] {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(45), "{path}: node 3 still behind after 45 s");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let healed = t.elapsed();
        assert!(on_node(&c, 3, Zone::new(1, 1)).await.is_empty());
        eprintln!("RESULT missed_move path={path} node3_before={behind:?} healed_after_unmute_ms={}", healed.as_millis() + 500);
        if let Some(b) = beats {
            b.abort();
        }
    }
}

/// Deregister that node 3 missed: anti-entropy carries the tombstone to node 3 instead of the
/// entry coming back on 1 and 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs 3 live S3 gateways and target/release/node"]
async fn deregister_missed_by_one_node_does_not_come_back() {
    let c = start_and_wait("dereg").await;
    let nodes = c.nodes();
    let p = client(&nodes, 10_001, Zone::new(1, 1));
    p.register_until_ok().await.unwrap();
    c.mute(3, 3_000).await;
    p.deregister().await.expect("deregister (nodes 1, 2)");
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    assert_eq!(on_node(&c, 3, Zone::new(1, 1)).await.len(), 1, "node 3 missed it");
    let t = Instant::now();
    loop {
        let all_gone = futures_all_empty(&c).await;
        if all_gone {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(45), "still listed after 45 s");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("RESULT deregister_missed gone_everywhere_after_ms {}", t.elapsed().as_millis() + 500);
    // And it stays gone through more anti-entropy rounds.
    tokio::time::sleep(Duration::from_secs(35)).await;
    assert!(futures_all_empty(&c).await, "came back");
}

async fn futures_all_empty(c: &Cluster) -> bool {
    for id in 1..=3 {
        if !on_node(c, id, Zone::new(1, 1)).await.is_empty() {
            return false;
        }
    }
    true
}

/// Dead-client bouncing: a client is killed (its tasks stop: no heartbeat, no Deregister). It
/// disappears from all three nodes within one lease (+ the sweep) and does not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs 3 live S3 gateways and target/release/node"]
async fn dead_client_disappears_from_all_three_within_one_lease() {
    let c = start_and_wait("dead").await;
    let nodes = c.nodes();
    let p = client(&nodes, 10_001, Zone::new(1, 1));
    p.register_until_ok().await.unwrap();
    let beats = p.spawn_heartbeats();
    tokio::time::sleep(Duration::from_secs(12)).await; // at least one heartbeat round
    beats.abort(); // the client dies here
    drop(p);
    let died = Instant::now();
    loop {
        if futures_all_empty(&c).await {
            break;
        }
        assert!(died.elapsed() < Duration::from_secs(45), "still listed 45 s after the client died");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let gone = died.elapsed();
    tokio::time::sleep(Duration::from_secs(35)).await; // through at least one anti-entropy round
    assert!(futures_all_empty(&c).await, "came back (ping-pong)");
    eprintln!("RESULT dead_client gone_from_all_3_after_ms {} (lease 30000 from the last heartbeat, which was up to 10 s before the kill)", gone.as_millis());
}
