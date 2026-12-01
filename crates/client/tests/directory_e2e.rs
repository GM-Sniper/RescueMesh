//! P4: the first end-to-end directory test. 3 real `node` binaries with `backend = "s3"` on a live
//! SeaweedFS (one gateway per node), and P1's real client code (`presence.rs`), no fakes.
//!
//! Needs the gateways and a release build of the node:
//!   cargo build --release -p node
//!   RESCUEMESH_S3_GATEWAYS=http://127.0.0.1:8331,http://127.0.0.1:8332,http://127.0.0.1:8333 \
//!     cargo test --release -p client --test directory_e2e -- --ignored --nocapture
//! (deploy/seaweedfs-docker gives exactly these gateways.) NODE_BIN overrides the node binary.
//! Every run empties and reuses one bucket (`e2e`, or RESCUEMESH_E2E_BUCKET): it deletes every key, then the bucket,
//! first. A new bucket per run is not an option: SeaweedFS gives every bucket its own volumes and
//! runs out after a handful (docs/lab-bringup.md, "Between runs").
//!
//! 1. H (hospital, zone (2,3)) registers with an ambulance offer.
//! 2. F (fire station) queries "ambulance in (2,3)" and finds H with H's endpoint.
//! 3. One node is killed (hard); F's query gets the same answer from the others.
//! 4. H moves to (4,4) (higher epoch); F's query on (2,3) no longer returns it.
//! 5. F reports H silent at H's current epoch: H is a suspect, sorted after G (another
//!    ambulance in (4,4)). H registers again and the flag clears.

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

const H: u32 = 10_001;
const F: u32 = 10_002;
const G: u32 = 10_003;
const H_ENDPOINT: &str = "127.0.0.1:47001";

fn node_bin() -> PathBuf {
    if let Ok(p) = std::env::var("NODE_BIN") {
        return p.into();
    }
    let exe = if cfg!(windows) { "node.exe" } else { "node" };
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/release").join(exe)
}

/// One plain HTTP/1.0 call (no chunked replies, the connection closes): (status, body).
fn http(host: &str, method: &str, path: &str) -> (String, String) {
    let mut s = TcpStream::connect(host).expect("gateway");
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    write!(s, "{method} {path} HTTP/1.0\r\nHost: {host}\r\nContent-Length: 0\r\n\r\n").unwrap();
    let mut reply = String::new();
    let _ = s.read_to_string(&mut reply);
    let status = reply.split_whitespace().nth(1).unwrap_or("").to_string();
    let body = reply.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

/// Empties the bucket (list, delete every key, until the listing is empty), then deletes it.
/// SeaweedFS refuses to delete a bucket with objects in it (409), and answers 409 for a while
/// after it was emptied (its folders go later): retried for up to 60 s. Absent is fine.
fn drop_bucket(gateway: &str, bucket: &str) {
    let host = gateway.trim_start_matches("http://").trim_end_matches('/');
    let t = Instant::now();
    loop {
        let (status, body) = http(host, "GET", &format!("/{bucket}?list-type=2&max-keys=1000"));
        if status == "404" {
            return; // no bucket
        }
        let keys: Vec<&str> = body.split("<Key>").skip(1).filter_map(|k| k.split("</Key>").next()).collect();
        if keys.is_empty() {
            break;
        }
        for k in keys {
            let (st, _) = http(host, "DELETE", &format!("/{bucket}/{k}"));
            assert!(matches!(st.as_str(), "204" | "200" | "404"), "DELETE {k}: {st}");
        }
    }
    loop {
        let (status, body) = http(host, "DELETE", &format!("/{bucket}"));
        match status.as_str() {
            "204" | "200" | "404" => return,
            "409" if t.elapsed() < Duration::from_secs(60) => std::thread::sleep(Duration::from_millis(500)),
            _ => panic!("DELETE /{bucket}: {status} {}", &body[..body.len().min(300)]),
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct Cluster {
    dir: PathBuf,
    addrs: Vec<String>,
    children: Vec<Option<Child>>,
}

impl Cluster {
    fn start(gateways: &[String]) -> Cluster {
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let bucket = std::env::var("RESCUEMESH_E2E_BUCKET").unwrap_or_else(|_| "e2e".into());
        drop_bucket(&gateways[0], &bucket);
        let dir = std::env::temp_dir().join(format!("rm-dir-e2e-{ts}"));
        std::fs::create_dir_all(&dir).unwrap();
        let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
        let nodes: String = addrs
            .iter()
            .enumerate()
            .map(|(i, a)| format!("[[nodes]]\nid = {}\naddr = \"{a}\"\n\n", i + 1))
            .collect();
        for (i, gw) in gateways.iter().enumerate() {
            let cfg = format!(
                "{nodes}[shared_state]\nbackend = \"s3\"\nendpoint = \"{gw}\"\nbucket = \"{bucket}\"\n"
            );
            std::fs::write(dir.join(format!("node{}.toml", i + 1)), cfg).unwrap();
        }
        let mut c = Cluster { dir, addrs, children: vec![None, None, None] };
        for id in 1..=3 {
            c.spawn(id);
        }
        c
    }

    fn spawn(&mut self, id: usize) {
        let log = std::fs::File::create(self.dir.join(format!("node{id}.log"))).unwrap();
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

    /// SIGKILL / TerminateProcess: nothing shuts down cleanly.
    fn kill(&mut self, id: usize) {
        if let Some(mut c) = self.children[id - 1].take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn nodes(&self) -> Vec<(u32, &str)> {
        self.addrs.iter().enumerate().map(|(i, a)| ((i + 1) as u32, a.as_str())).collect()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for id in 1..=3 {
            self.kill(id);
        }
    }
}

fn presence(c: &Cluster, id: u32, role: &str, zone: Zone, endpoint: &str) -> Arc<Presence> {
    let identity = ClientIdentity::new(id, role, zone, endpoint).unwrap();
    Presence::new(identity, &c.nodes(), DirectoryConfig::default(), Arc::new(FaultSwitch::new()),
                  Arc::new(StandInNoteHandler))
        .unwrap()
}

fn ambulance(owner: u32, zone: Zone) -> pb::Offer {
    pb::Offer {
        resource_id: u64::from(owner) * 10,
        owner,
        resource_type: pb::ResourceType::Ambulance as i32,
        quantity: 1,
        available: true,
        location: Some(zone_to_pb(zone)),
        lease_ms: 10_000,
    }
}

fn ambulance_in(zone: Zone) -> pb::QueryRequest {
    pb::QueryRequest {
        zone: Some(zone_to_pb(zone)),
        capability: pb::ResourceType::Ambulance as i32,
        ..Default::default()
    }
}

/// (client_id, endpoint, epoch, zone, suspected) of each entry, in the reply's order.
type Row = (u32, String, u64, (u32, u32), bool);
fn rows(regs: &[pb::Registration]) -> Vec<Row> {
    regs.iter()
        .map(|r| {
            let z = r.zone.unwrap_or_default();
            (r.client_id, r.endpoint.clone(), r.epoch, (z.x, z.y), r.suspect.is_some())
        })
        .collect()
}

async fn query(f: &Presence, q: pb::QueryRequest) -> Vec<Row> {
    let found = f.query(q).await.expect("query");
    eprintln!("    query answered by node {} in {:?}", found.answered_by, found.took);
    rows(&found.registrations)
}

/// Polls a query until `ok` holds (a background call such as ReportSuspect lands shortly after).
async fn eventually(f: &Presence, q: pb::QueryRequest, what: &str, ok: impl Fn(&[Row]) -> bool) -> Vec<Row> {
    let t = Instant::now();
    loop {
        let r = rows(&f.query(q.clone()).await.expect("query").registrations);
        if ok(&r) {
            eprintln!("    {what}: after {:?}", t.elapsed());
            return r;
        }
        assert!(t.elapsed() < Duration::from_secs(15), "{what}: still {r:?} after 15 s");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs 3 live S3 gateways (RESCUEMESH_S3_GATEWAYS) and target/release/node"]
async fn directory_end_to_end_on_seaweedfs() {
    let gateways: Vec<String> = std::env::var("RESCUEMESH_S3_GATEWAYS")
        .expect("RESCUEMESH_S3_GATEWAYS=http://..:8331,http://..:8332,http://..:8333")
        .split(',')
        .map(str::to_string)
        .collect();
    assert_eq!(gateways.len(), 3, "one gateway per node");
    let mut cluster = Cluster::start(&gateways);
    eprintln!("nodes {:?}, logs in {}", cluster.addrs, cluster.dir.display());

    // Wait until EVERY node answers a Query on its own. Waiting for one Register is not enough:
    // a node that starts later is first unreachable, and the client's lazy channel to it then
    // backs off for longer than the 1 s call timeout, so step 3 (one node killed) would find no
    // live answer in time.
    let t = Instant::now();
    for (id, addr) in cluster.nodes() {
        let one = Presence::new(
            ClientIdentity::new(F, "fire station", Zone::new(0, 0), "127.0.0.1:47002").unwrap(),
            &[(id, addr)], DirectoryConfig::default(), Arc::new(FaultSwitch::new()), Arc::new(StandInNoteHandler),
        )
        .unwrap();
        while let Err(e) = one.query(pb::QueryRequest::default()).await {
            assert!(t.elapsed() < Duration::from_secs(30), "node {id} not answering after 30 s: {e}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    eprintln!("0. all 3 nodes answer, after {:?}", t.elapsed());

    let (z23, z44) = (Zone::new(2, 3), Zone::new(4, 4));
    let h = presence(&cluster, H, "hospital", z23, H_ENDPOINT);
    let f = presence(&cluster, F, "fire station", Zone::new(0, 0), "127.0.0.1:47002");
    let g = presence(&cluster, G, "hospital", z44, "127.0.0.1:47003");

    // 1. H registers (retried while a node is still busy creating the bucket).
    let t = Instant::now();
    h.set_offers(vec![ambulance(H, z23)]);
    let reg = loop {
        match h.register().await {
            Ok(r) => break r,
            Err(e) if t.elapsed() < Duration::from_secs(30) => {
                eprintln!("    waiting for the nodes: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("H could not register in 30 s: {e}"),
        }
    };
    eprintln!("1. H registered in (2,3), epoch {}, first OK from node {}", reg.epoch, reg.answered_by);

    // 2. F finds H, with H's endpoint, through the Query and through the endpoint lookup.
    let before = query(&f, ambulance_in(z23)).await;
    assert_eq!(before, vec![(H, H_ENDPOINT.to_string(), reg.epoch, (2, 3), false)]);
    assert_eq!(f.endpoint_of(H).await.as_deref(), Some(H_ENDPOINT));
    eprintln!("2. F found H at {H_ENDPOINT}");

    // 3. One node dies hard: the same answer from the other two (several times, so different
    //    nodes answer first).
    cluster.kill(2);
    for _ in 0..5 {
        assert_eq!(query(&f, ambulance_in(z23)).await, before, "answer changed with node 2 down");
    }
    eprintln!("3. node 2 killed: 5 queries, same answer");
    cluster.spawn(2);

    // 4. H moves to (4,4) with a higher epoch.
    h.set_offers(vec![ambulance(H, z44)]);
    let moved = h.move_to(z44).await.expect("move");
    assert!(moved.epoch > reg.epoch);
    assert_eq!(query(&f, ambulance_in(z23)).await, vec![], "H still listed in (2,3)");
    let in44 = query(&f, ambulance_in(z44)).await;
    assert_eq!(in44, vec![(H, H_ENDPOINT.to_string(), moved.epoch, (4, 4), false)]);
    eprintln!("4. H moved to (4,4), epoch {}: gone from (2,3)", moved.epoch);

    // 5. G is a second ambulance in (4,4). Without a suspect the order is by client_id: H, G.
    g.set_offers(vec![ambulance(G, z44)]);
    let g_reg = g.register().await.expect("G registers");
    let both = query(&f, ambulance_in(z44)).await;
    assert_eq!(both.iter().map(|r| r.0).collect::<Vec<_>>(), vec![H, G]);
    f.report_suspect_at(H, h.epoch());
    let flagged = eventually(&f, ambulance_in(z44), "H flagged", |r| r.iter().any(|x| x.0 == H && x.4)).await;
    assert_eq!(flagged.iter().map(|r| (r.0, r.4)).collect::<Vec<_>>(), vec![(G, false), (H, true)],
               "the suspect is sorted last");
    let found = f.query(ambulance_in(z44)).await.unwrap();
    let s = found.registrations.iter().find(|r| r.client_id == H).unwrap().suspect.unwrap();
    assert_eq!((s.reporter, s.reported_epoch), (F, moved.epoch));
    eprintln!("5. F reported H at epoch {}: H suspected, sorted after G (epoch {})", moved.epoch, g_reg.epoch);
    let again = h.register().await.expect("H registers again");
    let cleared = eventually(&f, ambulance_in(z44), "flag cleared", |r| r.iter().all(|x| !x.4)).await;
    assert_eq!(cleared.iter().map(|r| r.0).collect::<Vec<_>>(), vec![H, G]);
    assert_eq!(cleared[0].2, again.epoch);
    eprintln!("   H registered again (epoch {}): flag cleared, order H, G", again.epoch);
}
