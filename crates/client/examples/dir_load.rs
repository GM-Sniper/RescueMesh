//! P4, D7 follow-up (not committed): Query latency and SeaweedFS request rate with N clients
//! querying concurrently while they keep re-registering. 3 real `node` binaries (backend "s3"),
//! N real `Presence` clients (P1's code: every Query and Register goes to all 3 nodes, the first
//! answer wins).
//!
//!   dir_load --clients 300 --mode open   --secs 120 --reg-every-s 30 --out x.json
//!   dir_load --clients 300 --mode closed --secs 120 --reg-every-s 30 --out y.json
//! open:   each client sends 1 Query/s on a fixed schedule whatever the replies do; P1's default
//!         1 s per-node call timeout.
//! closed: each client sends its next Query 1 s after the previous one was sent, or at once when
//!         the reply came later than that; per-node call timeout 35 s. A Query still open when the
//!         measurement ends counts as unanswered.
//! Gateway metrics (SeaweedFS_s3_request_total) are read from --metrics before and after.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use client::peer::FaultSwitch;
use client::presence::{Presence, StandInNoteHandler};
use common::config::{ClientIdentity, DirectoryConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
use common::pb;

const FIRST_ID: u32 = 10_000;
const TYPES: [pb::ResourceType; 4] = [
    pb::ResourceType::Ambulance,
    pb::ResourceType::FireTruck,
    pb::ResourceType::RescueTeam,
    pb::ResourceType::SupplyTruck,
];

struct Args {
    clients: u32,
    mode: String, // open | closed
    secs: u64,
    reg_every_s: u64, // 0 = no re-registration
    total_qps: f64,   // > 0: all clients together send this many Queries/s (open loop)
    heartbeats: bool, // P1's presence heartbeat loop on every client (every 10 s, D-18)
    gateways: Vec<String>,
    metrics: Vec<String>,
    bucket: String,
    keep_bucket: bool,
    out: String,
    node_bin: String,
}

impl Args {
    fn parse() -> Args {
        let mut a = Args {
            clients: 0,
            mode: String::new(),
            secs: 120,
            reg_every_s: 30,
            total_qps: 0.0,
            heartbeats: false,
            gateways: "http://127.0.0.1:8331,http://127.0.0.1:8332,http://127.0.0.1:8333".split(',').map(str::to_string).collect(),
            metrics: "127.0.0.1:9341,127.0.0.1:9342,127.0.0.1:9343".split(',').map(str::to_string).collect(),
            bucket: "dirload".into(),
            keep_bucket: false,
            out: String::new(),
            node_bin: "target/release/node.exe".into(),
        };
        let v: Vec<String> = std::env::args().skip(1).collect();
        let mut i = 0;
        while i < v.len() {
            let val = || v.get(i + 1).cloned().unwrap_or_default();
            match v[i].as_str() {
                "--clients" => a.clients = val().parse().unwrap(),
                "--mode" => a.mode = val(),
                "--secs" => a.secs = val().parse().unwrap(),
                "--reg-every-s" => a.reg_every_s = val().parse().unwrap(),
                "--total-qps" => a.total_qps = val().parse().unwrap(),
                "--heartbeats" => { a.heartbeats = true; i += 1; continue; }
                "--bucket" => a.bucket = val(),
                "--out" => a.out = val(),
                "--node-bin" => a.node_bin = val(),
                "--keep-bucket" => { a.keep_bucket = true; i += 1; continue; }
                x => panic!("unknown argument {x}"),
            }
            i += 2;
        }
        assert!(a.clients > 0 && !a.out.is_empty(), "--clients N --mode open|closed --out FILE");
        a
    }
}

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

fn http(host: &str, method: &str, path: &str) -> (String, String) {
    let mut s = TcpStream::connect(host).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    write!(s, "{method} {path} HTTP/1.0\r\nHost: {host}\r\nContent-Length: 0\r\n\r\n").unwrap();
    let mut reply = String::new();
    let _ = s.read_to_string(&mut reply);
    let status = reply.split_whitespace().nth(1).unwrap_or("").to_string();
    let body = reply.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

fn drop_bucket(gateway: &str, bucket: &str) {
    let host = gateway.trim_start_matches("http://").trim_end_matches('/');
    let t = Instant::now();
    loop {
        let (status, body) = http(host, "GET", &format!("/{bucket}?list-type=2&max-keys=1000"));
        if status == "404" {
            return;
        }
        let keys: Vec<String> =
            body.split("<Key>").skip(1).filter_map(|k| k.split("</Key>").next()).map(str::to_string).collect();
        if keys.is_empty() {
            break;
        }
        for k in keys {
            http(host, "DELETE", &format!("/{bucket}/{k}"));
        }
    }
    loop {
        let (status, _) = http(host, "DELETE", &format!("/{bucket}"));
        match status.as_str() {
            "204" | "200" | "404" => return,
            "409" if t.elapsed() < Duration::from_secs(60) => std::thread::sleep(Duration::from_millis(500)),
            s => panic!("DELETE /{bucket}: {s}"),
        }
    }
}

/// Sum of SeaweedFS_s3_request_total per (type, code) over all gateways.
fn s3_counters(metrics: &[String]) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for host in metrics {
        let (_, body) = http(host, "GET", "/metrics");
        for line in body.lines().filter(|l| l.starts_with("SeaweedFS_s3_request_total{")) {
            let label = |name: &str| {
                line.split(&format!("{name}=\"")).nth(1).and_then(|s| s.split('"').next()).unwrap_or("").to_string()
            };
            let v: f64 = line.rsplit(' ').next().unwrap().parse().unwrap_or(0.0);
            *out.entry(format!("{} {}", label("type"), label("code"))).or_insert(0.0) += v;
        }
    }
    out
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct Nodes(Vec<Child>);
impl Drop for Nodes {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    sorted[((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1]
}

#[derive(Default)]
struct Stats {
    q_ok: Vec<f64>,   // ms
    q_err: Vec<String>,
    r_ok: Vec<f64>,
    r_err: Vec<String>,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let a = Args::parse();
    let open = match a.mode.as_str() {
        "open" => true,
        "closed" => false,
        m => panic!("--mode open|closed, not {m}"),
    };
    let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let dir = PathBuf::from(format!("D:/Temp/storage-scratch/d7b/run-{ts}-{}-{}", a.clients, a.mode));
    std::fs::create_dir_all(&dir).unwrap();
    if !a.keep_bucket {
        drop_bucket(&a.gateways[0], &a.bucket);
    }

    // 3 nodes, node i on gateway i.
    let addrs: Vec<String> = (0..3).map(|_| format!("127.0.0.1:{}", free_port())).collect();
    let nodes_toml: String =
        addrs.iter().enumerate().map(|(i, ad)| format!("[[nodes]]\nid = {}\naddr = \"{ad}\"\n\n", i + 1)).collect();
    let mut children = Nodes(vec![]);
    for (i, gw) in a.gateways.iter().enumerate() {
        let cfg = dir.join(format!("node{}.toml", i + 1));
        std::fs::write(&cfg, format!("{nodes_toml}[shared_state]\nbackend = \"s3\"\nendpoint = \"{gw}\"\nbucket = \"{}\"\n", a.bucket)).unwrap();
        let log = std::fs::File::create(dir.join(format!("node{}.log", i + 1))).unwrap();
        children.0.push(
            Command::new(&a.node_bin)
                .args(["--id", &(i + 1).to_string(), "--config"])
                .arg(&cfg)
                .current_dir(&dir)
                .env("RUST_LOG", "warn")
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .expect("node binary"),
        );
    }
    let node_list: Vec<(u32, &str)> = addrs.iter().enumerate().map(|(i, ad)| ((i + 1) as u32, ad.as_str())).collect();

    let mut cfg = DirectoryConfig::default();
    if !open {
        cfg.call_timeout_ms = 35_000;
    }

    // Every node answers on its own before anything else (see directory_e2e.rs, step 0).
    let t = Instant::now();
    for (id, ad) in &node_list {
        let one = Presence::new(
            ClientIdentity::new(99_999, "probe", Zone::new(0, 0), "127.0.0.1:1").unwrap(),
            &[(*id, *ad)], DirectoryConfig::default(), Arc::new(FaultSwitch::new()), Arc::new(StandInNoteHandler),
        )
        .unwrap();
        while one.query(pb::QueryRequest::default()).await.is_err() {
            assert!(t.elapsed() < Duration::from_secs(60), "node {id} not answering");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    eprintln!("nodes up in {:?}, logs in {}", t.elapsed(), dir.display());

    // N clients, spread over the 25 zones, 1-3 offers each in their own zone.
    let mut clients = Vec::new();
    for k in 0..a.clients {
        let id = FIRST_ID + k;
        let zone = Zone::new((k % 5) as u8, ((k / 5) % 5) as u8);
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ u64::from(id));
        let offers: Vec<pb::Offer> = (0..1 + rng.below(3))
            .map(|j| pb::Offer {
                resource_id: u64::from(id) * 10 + j,
                owner: id,
                resource_type: TYPES[rng.below(4) as usize] as i32,
                quantity: 1,
                available: true,
                location: Some(zone_to_pb(zone)),
                lease_ms: 10_000,
            })
            .collect();
        let p = Presence::new(
            ClientIdentity::new(id, "hospital", zone, &format!("127.0.0.1:{}", 20_000 + k)).unwrap(),
            &node_list, cfg.clone(), Arc::new(FaultSwitch::new()), Arc::new(StandInNoteHandler),
        )
        .unwrap();
        p.set_offers(offers);
        clients.push(p);
    }
    let t = Instant::now();
    for chunk in clients.chunks(50) {
        let regs: Vec<_> = chunk.iter().map(|p| { let p = p.clone(); tokio::spawn(async move { p.register_until_ok().await }) }).collect();
        for r in regs {
            r.await.unwrap().expect("initial register");
        }
    }
    eprintln!("{} clients registered in {:?}", a.clients, t.elapsed());
    tokio::time::sleep(Duration::from_secs(5)).await; // let background resends settle

    // D-18: P1's heartbeat loop (every 10 s to all three nodes), started before the measurement.
    let beats: Vec<_> = if a.heartbeats { clients.iter().map(|p| p.spawn_heartbeats()).collect() } else { Vec::new() };
    let stats = Arc::new(Mutex::new(Stats::default()));
    let sent = Arc::new(AtomicU64::new(0));
    let regs_sent = Arc::new(AtomicU64::new(0));
    let before = s3_counters(&a.metrics);
    let start = tokio::time::Instant::now();
    let end = start + Duration::from_secs(a.secs);
    let mut tasks = Vec::new();
    for (k, p) in clients.iter().enumerate() {
        let mut rng = Rng(0xA5A5_5A5A_1234_5678 ^ (k as u64 + 1));
        // Each client's Query period: 1 s, or N / total_qps s when a total rate is given.
        let period = if a.total_qps > 0.0 { Duration::from_secs_f64(f64::from(a.clients) / a.total_qps) } else { Duration::from_secs(1) };
        let phase = Duration::from_micros(rng.below(period.as_micros() as u64));
        let reg_phase = Duration::from_millis(rng.below(a.reg_every_s.max(1) * 1000));
        // Queries.
        {
            let (p, stats, sent) = (p.clone(), stats.clone(), sent.clone());
            let mut rng = Rng(rng.next() | 1);
            tasks.push(tokio::spawn(async move {
                let mut next = start + phase;
                let mut inflight = Vec::new();
                while next < end {
                    tokio::time::sleep_until(next).await;
                    let z = Zone::new(rng.below(5) as u8, rng.below(5) as u8);
                    let q = pb::QueryRequest {
                        zone: Some(zone_to_pb(z)),
                        capability: if rng.below(2) == 0 { 0 } else { TYPES[rng.below(4) as usize] as i32 },
                        ..Default::default()
                    };
                    sent.fetch_add(1, Ordering::Relaxed);
                    let (p2, stats2) = (p.clone(), stats.clone());
                    let one = async move {
                        let t = Instant::now();
                        let r = tokio::time::timeout_at(end, p2.query(q)).await;
                        let ms = t.elapsed().as_secs_f64() * 1e3;
                        let mut s = stats2.lock().unwrap();
                        match r {
                            Ok(Ok(_)) => s.q_ok.push(ms),
                            Ok(Err(e)) => s.q_err.push(format!("{e}")),
                            Err(_) => s.q_err.push("unanswered at the end".into()),
                        }
                    };
                    if open {
                        inflight.push(tokio::spawn(one));
                        next += period;
                    } else {
                        let sent_at = tokio::time::Instant::now();
                        one.await;
                        next = (sent_at + period).max(tokio::time::Instant::now());
                    }
                }
                for t in inflight {
                    let _ = t.await;
                }
            }));
        }
        // Re-registrations (new epoch each), every reg_every_s.
        if a.reg_every_s > 0 {
            let (p, stats, regs_sent) = (p.clone(), stats.clone(), regs_sent.clone());
            let every = Duration::from_secs(a.reg_every_s);
            tasks.push(tokio::spawn(async move {
                let mut next = start + reg_phase;
                while next < end {
                    tokio::time::sleep_until(next).await;
                    next += every;
                    regs_sent.fetch_add(1, Ordering::Relaxed);
                    let t = Instant::now();
                    let r = tokio::time::timeout_at(end, p.register()).await;
                    let ms = t.elapsed().as_secs_f64() * 1e3;
                    let mut s = stats.lock().unwrap();
                    match r {
                        Ok(Ok(_)) => s.r_ok.push(ms),
                        Ok(Err(e)) => s.r_err.push(format!("{e}")),
                        Err(_) => s.r_err.push("unanswered at the end".into()),
                    }
                }
            }));
        }
    }
    tokio::time::sleep_until(end).await;
    let after = s3_counters(&a.metrics);
    for t in tasks {
        let _ = t.await;
    }
    for b in beats {
        b.abort();
    }
    let secs = a.secs as f64;

    let s = stats.lock().unwrap();
    let mut q = s.q_ok.clone();
    q.sort_by(f64::total_cmp);
    let mut r = s.r_ok.clone();
    r.sort_by(f64::total_cmp);
    let count_errs = |v: &[String]| {
        let mut m: BTreeMap<String, usize> = BTreeMap::new();
        for e in v {
            let key: String = e.chars().take(120).collect();
            *m.entry(key).or_default() += 1;
        }
        m
    };
    let mut delta = BTreeMap::new();
    for (k, v) in &after {
        let d = v - before.get(k).copied().unwrap_or(0.0);
        if d > 0.0 {
            delta.insert(k.clone(), d);
        }
    }
    let by_type = |t: &str| delta.iter().filter(|(k, _)| k.starts_with(&format!("{t} "))).map(|(_, v)| v).sum::<f64>();
    let total: f64 = delta.values().sum();
    let n_sent = sent.load(Ordering::Relaxed);
    let computed_query_rps = n_sent as f64 / secs * 3.0 * (1.0 + f64::from(a.clients));
    let f = |x: f64| if x.is_finite() { format!("{x:.1}") } else { "null".into() };
    let errs = |m: BTreeMap<String, usize>| {
        let v: Vec<String> = m.iter().map(|(k, n)| format!("{:?}: {n}", k)).collect();
        format!("{{{}}}", v.join(", "))
    };
    let pcts = |v: &[f64]| format!("{{\"p50\": {}, \"p95\": {}, \"p99\": {}, \"max\": {}}}",
        f(pct(v, 0.50)), f(pct(v, 0.95)), f(pct(v, 0.99)), f(v.last().copied().unwrap_or(f64::NAN)));
    let d: Vec<String> = delta.iter().map(|(k, v)| format!("{k:?}: {v}")).collect();
    let text = format!(
        "{{
  \"clients\": {}, \"mode\": {:?}, \"secs\": {}, \"reg_every_s\": {}, \"total_qps\": {}, \"heartbeats\": {},
  \"queries_sent\": {n_sent}, \"queries_ok\": {}, \"achieved_ok_qps\": {},
  \"query_errors\": {},
  \"query_ms\": {},
  \"registrations_sent\": {}, \"registrations_ok\": {},
  \"registration_errors\": {},
  \"register_ms\": {},
  \"s3_measured_rps\": {{\"total\": {}, \"GET\": {}, \"LIST\": {}, \"PUT\": {}, \"other\": {}}},
  \"s3_delta_by_type_code\": {{{}}},
  \"s3_computed_query_rps_if_all_run\": {},
  \"node_logs\": {:?}
}}",
        a.clients, a.mode, a.secs, a.reg_every_s, a.total_qps, a.heartbeats, q.len(), f(q.len() as f64 / secs),
        errs(count_errs(&s.q_err)), pcts(&q),
        regs_sent.load(Ordering::Relaxed), r.len(), errs(count_errs(&s.r_err)), pcts(&r),
        f(total / secs), f(by_type("GET") / secs), f(by_type("LIST") / secs), f(by_type("PUT") / secs),
        f((total - by_type("GET") - by_type("LIST") - by_type("PUT")) / secs),
        d.join(", "), f(computed_query_rps), dir.display().to_string(),
    );
    println!("{text}");
    std::fs::write(&a.out, text).unwrap();
}
