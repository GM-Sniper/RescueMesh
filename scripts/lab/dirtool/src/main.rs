//! dirtool: the lab's directory driver (docs/lab-runbook.md, Storage-stopped and Rebuild tests).
//!
//!   dirtool --nodes 1=10.0.0.1:50051,2=10.0.0.2:50051,3=10.0.0.3:50051 [--call-timeout-ms 1000]
//!
//! Reads one JSON request per line on stdin and writes one JSON answer per line on stdout, with the
//! request's "id". Requests run concurrently, so answers can come back out of order.
//!
//!   {"id":1,"op":"hello"}
//!   {"id":2,"op":"register","ids":[700000,700001]}   fake clients: P1's Presence client each, so
//!        Register goes to all 3 nodes (done at the first OK, silent nodes get it again in the
//!        background), then a presence heartbeat every 10 s, re-Register on UNKNOWN, as a real client
//!   {"id":3,"op":"deregister","ids":[700000]}        Presence::deregister (clean exit), heartbeats stop
//!   {"id":4,"op":"query","node":2}                   Query (all zones, no limit) to ONE node;
//!        "brief":true answers only the count (load tests)
//!   {"id":5,"op":"digest","node":2}                  that node's directory digest (see below)
//!        A failed query or digest says "reachable": true when the node itself answered (e.g.
//!        Unavailable while it rebuilds), false when it could not be reached.
//!   {"id":6,"op":"hb_stats"}                         heartbeat answers per node since the start
//!   {"id":7,"op":"quit"}
//!
//! Digest: with the `d23` feature, the node's own DirectorySync.Digest (D-23); if that is not built
//! in, or the node answers Unimplemented, "query": FNV-1a 64 over that node's Query answer sorted by
//! client_id, each entry as (client_id u32 LE, epoch u64 LE, suspect u8). The answer says which.
//! Only digests of the same source are compared.
//!
//! Fake client k: role "lab-test", zone (k mod 5, (k / 5) mod 5), endpoint 192.0.2.1:(20000 + k mod
//! 40000) (TEST-NET-1: never dialled by the nodes), one offer (resource_id k*10, type by k mod 4,
//! quantity 1, available, lease 10 s).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use client::peer::FaultSwitch;
use client::presence::{Presence, StandInNoteHandler};
use common::config::{ClientIdentity, DirectoryConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
use common::pb::{self, directory_client::DirectoryClient};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tonic::transport::{Channel, Endpoint};

const TYPES: [pb::ResourceType; 4] = [
    pb::ResourceType::Ambulance,
    pb::ResourceType::FireTruck,
    pb::ResourceType::RescueTeam,
    pb::ResourceType::SupplyTruck,
];

struct Fake {
    presence: Arc<Presence>,
    heartbeats: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct HbNode {
    ok: u64,
    unknown: u64,
    other: u64,
}

struct Tool {
    nodes: Vec<(u32, String)>,
    cfg: DirectoryConfig,
    faults: Arc<FaultSwitch>,
    fakes: Mutex<BTreeMap<u32, Fake>>,
    direct: BTreeMap<u32, Channel>,
    hb: Mutex<BTreeMap<u32, HbNode>>,
    hb_rounds: Mutex<(u64, u64)>, // (rounds, rounds that registered again)
    started: Instant,
}

fn now_ms(t: &Tool) -> u64 {
    t.started.elapsed().as_millis() as u64
}

impl Tool {
    fn fake(&self, id: u32) -> Result<Arc<Presence>, String> {
        let mut fakes = self.fakes.lock().unwrap();
        if let Some(f) = fakes.get(&id) {
            return Ok(f.presence.clone());
        }
        let zone = Zone::new((id % 5) as u8, ((id / 5) % 5) as u8);
        let identity = ClientIdentity {
            client_id: id,
            role: "lab-test".into(),
            zone,
            listen_addr: format!("192.0.2.1:{}", 20_000 + id % 40_000),
        };
        let nodes: Vec<(u32, &str)> = self.nodes.iter().map(|(n, a)| (*n, a.as_str())).collect();
        let p = Presence::new(identity, &nodes, self.cfg, self.faults.clone(), Arc::new(StandInNoteHandler))
            .map_err(|e| e.to_string())?;
        p.set_offers(vec![pb::Offer {
            resource_id: u64::from(id) * 10,
            owner: id,
            resource_type: TYPES[(id % 4) as usize] as i32,
            quantity: 1,
            available: true,
            location: Some(zone_to_pb(zone)),
            lease_ms: 10_000,
        }]);
        fakes.insert(id, Fake { presence: p.clone(), heartbeats: None });
        Ok(p)
    }

    fn start_heartbeats(self: &Arc<Self>, id: u32) {
        let mut fakes = self.fakes.lock().unwrap();
        let Some(f) = fakes.get_mut(&id) else { return };
        if f.heartbeats.is_some() {
            return;
        }
        let p = f.presence.clone();
        let me = self.clone();
        let every = Duration::from_millis(self.cfg.heartbeat_interval_ms);
        f.heartbeats = Some(tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.tick().await; // immediate; the Register just did that job
            loop {
                tick.tick().await;
                let round = p.heartbeat_once().await;
                let mut hb = me.hb.lock().unwrap();
                for n in &round.ok {
                    hb.entry(*n).or_default().ok += 1;
                }
                for n in &round.unknown {
                    hb.entry(*n).or_default().unknown += 1;
                }
                for n in &round.other {
                    hb.entry(*n).or_default().other += 1;
                }
                drop(hb);
                let mut r = me.hb_rounds.lock().unwrap();
                r.0 += 1;
                r.1 += u64::from(round.registered_again);
            }
        }));
    }

    async fn register(self: &Arc<Self>, ids: Vec<u32>) -> Value {
        let sem = Arc::new(Semaphore::new(64));
        let mut set = JoinSet::new();
        for id in ids {
            let me = self.clone();
            let sem = sem.clone();
            set.spawn(async move {
                let _permit = sem.acquire().await;
                let t = Instant::now();
                let p = match me.fake(id) {
                    Ok(p) => p,
                    Err(e) => return json!({"id": id, "ok": false, "error": e}),
                };
                match p.register().await {
                    Ok(r) => {
                        me.start_heartbeats(id);
                        json!({"id": id, "ok": true, "ms": t.elapsed().as_secs_f64() * 1000.0,
                               "epoch": r.epoch, "answered_by": r.answered_by})
                    }
                    Err(e) => json!({"id": id, "ok": false, "ms": t.elapsed().as_secs_f64() * 1000.0,
                                     "error": e.to_string()}),
                }
            });
        }
        let mut out = Vec::new();
        while let Some(r) = set.join_next().await {
            out.push(r.unwrap_or_else(|e| json!({"ok": false, "error": e.to_string()})));
        }
        let failed = out.iter().filter(|r| r["ok"] != true).count();
        json!({"ok": failed == 0, "failed": failed, "results": out})
    }

    async fn deregister(self: &Arc<Self>, ids: Vec<u32>) -> Value {
        let mut set = JoinSet::new();
        for id in ids {
            let p = {
                let mut fakes = self.fakes.lock().unwrap();
                match fakes.get_mut(&id) {
                    Some(f) => {
                        if let Some(h) = f.heartbeats.take() {
                            h.abort();
                        }
                        Some(f.presence.clone())
                    }
                    None => None,
                }
            };
            set.spawn(async move {
                let Some(p) = p else { return json!({"id": id, "ok": false, "error": "not registered by this tool"}) };
                let t = Instant::now();
                match p.deregister().await {
                    Ok(()) => json!({"id": id, "ok": true, "ms": t.elapsed().as_secs_f64() * 1000.0}),
                    Err(e) => json!({"id": id, "ok": false, "ms": t.elapsed().as_secs_f64() * 1000.0,
                                     "error": e.to_string()}),
                }
            });
        }
        let mut out = Vec::new();
        while let Some(r) = set.join_next().await {
            out.push(r.unwrap_or_else(|e| json!({"ok": false, "error": e.to_string()})));
        }
        let failed = out.iter().filter(|r| r["ok"] != true).count();
        json!({"ok": failed == 0, "failed": failed, "results": out})
    }

    fn channel(&self, node: u32) -> Result<Channel, String> {
        self.direct.get(&node).cloned().ok_or_else(|| format!("unknown node {node}"))
    }

    /// Query (everything) to one node: (client_id, epoch, suspect) sorted by client_id.
    async fn query_node(&self, node: u32) -> Result<Vec<(u32, u64, bool)>, String> {
        let mut c = DirectoryClient::new(self.channel(node)?);
        let mut req = tonic::Request::new(pb::QueryRequest::default());
        req.set_timeout(Duration::from_millis(self.cfg.call_timeout_ms.max(1000) * 3));
        let reply = c.query(req).await.map_err(|s| format!("{:?}: {}", s.code(), s.message()))?;
        let mut v: Vec<(u32, u64, bool)> = reply
            .into_inner()
            .registrations
            .into_iter()
            .map(|r| (r.client_id, r.epoch, r.suspect.is_some()))
            .collect();
        v.sort_unstable();
        Ok(v)
    }

    /// `brief`: only the count, not the entries (load tests: keeps the tool's own work small).
    async fn query(&self, node: u32, brief: bool) -> Value {
        let t = Instant::now();
        match self.query_node(node).await {
            Ok(v) if brief => json!({"ok": true, "node": node, "ms": t.elapsed().as_secs_f64() * 1000.0,
                                     "count": v.len()}),
            Ok(v) => json!({"ok": true, "node": node, "ms": t.elapsed().as_secs_f64() * 1000.0,
                            "count": v.len(),
                            "registrations": v.iter().map(|(c, e, s)| json!([c, e, s])).collect::<Vec<_>>()}),
            Err(e) => json!({"ok": false, "node": node, "ms": t.elapsed().as_secs_f64() * 1000.0,
                             "reachable": reachable(&e), "error": e}),
        }
    }

    async fn digest(&self, node: u32) -> Value {
        let t = Instant::now();
        #[cfg(feature = "d23")]
        {
            match self.node_digest(node).await {
                Ok(Some(d)) => {
                    return json!({"ok": true, "node": node, "source": "node",
                                  "digest": format!("{:016x}", d.digest), "ready": d.ready,
                                  "count": d.entries, "tombstones": d.tombstones,
                                  "ms": t.elapsed().as_secs_f64() * 1000.0});
                }
                Ok(None) => {} // Unimplemented on this node: fall back to the Query digest
                Err(e) => {
                    return json!({"ok": false, "node": node, "source": "node", "reachable": reachable(&e),
                                  "error": e, "ms": t.elapsed().as_secs_f64() * 1000.0});
                }
            }
        }
        match self.query_node(node).await {
            Ok(v) => json!({"ok": true, "node": node, "source": "query", "digest": format!("{:016x}", query_digest(&v)),
                            "count": v.len(), "ms": t.elapsed().as_secs_f64() * 1000.0}),
            Err(e) => json!({"ok": false, "node": node, "source": "query", "reachable": reachable(&e),
                             "error": e, "ms": t.elapsed().as_secs_f64() * 1000.0}),
        }
    }

    /// The node's own digest: DirectorySync.Digest (the debug call for the lab; on p4/directory
    /// since commit 5a15fd2). `ready` is false while the node is still rebuilding.
    #[cfg(feature = "d23")]
    async fn node_digest(&self, node: u32) -> Result<Option<pb::DigestReply>, String> {
        let mut c = pb::directory_sync_client::DirectorySyncClient::new(self.channel(node)?);
        let mut req = tonic::Request::new(pb::DigestRequest::default());
        req.set_timeout(Duration::from_millis(self.cfg.call_timeout_ms.max(1000) * 3));
        match c.digest(req).await {
            Ok(r) => Ok(Some(r.into_inner())),
            Err(s) if s.code() == tonic::Code::Unimplemented => Ok(None),
            Err(s) => Err(format!("{:?}: {}", s.code(), s.message())),
        }
    }

    fn hb_stats(&self) -> Value {
        let hb = self.hb.lock().unwrap();
        let (rounds, again) = *self.hb_rounds.lock().unwrap();
        let per: serde_json::Map<String, Value> = hb
            .iter()
            .map(|(n, s)| (n.to_string(), json!({"ok": s.ok, "unknown": s.unknown, "other": s.other})))
            .collect();
        let live = self.fakes.lock().unwrap().values().filter(|f| f.heartbeats.is_some()).count();
        json!({"ok": true, "rounds": rounds, "registered_again": again, "per_node": per,
               "heartbeating_clients": live, "t_ms": now_ms(self)})
    }
}

/// Did the error come from the node itself (it is up, e.g. Unavailable while rebuilding), rather
/// than from failing to reach it (connection refused, timeout)?
fn reachable(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    !(e.contains("connect") || e.contains("transport") || e.contains("timeout") || e.contains("timed out")
        || e.contains("deadline") || e.contains("refused") || e.contains("broken pipe"))
}

/// FNV-1a 64 over the sorted (client_id, epoch, suspect) entries.
fn query_digest(v: &[(u32, u64, bool)]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |b: u8| {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    };
    for (c, e, s) in v {
        c.to_le_bytes().into_iter().for_each(&mut eat);
        e.to_le_bytes().into_iter().for_each(&mut eat);
        eat(u8::from(*s));
    }
    h
}

fn ids_of(req: &Value) -> Vec<u32> {
    req["ids"].as_array().map(|a| a.iter().filter_map(|x| x.as_u64()).map(|x| x as u32).collect()).unwrap_or_default()
}

fn parse_args() -> Result<(Vec<(u32, String)>, u64), String> {
    let mut nodes = None;
    let mut timeout = 1000u64;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--nodes" => nodes = args.next(),
            "--call-timeout-ms" => {
                timeout = args.next().and_then(|v| v.parse().ok()).ok_or("--call-timeout-ms needs a number")?
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    let nodes = nodes.ok_or("usage: dirtool --nodes 1=ip:port,2=ip:port,3=ip:port [--call-timeout-ms 1000]")?;
    let mut out = Vec::new();
    for part in nodes.split(',').filter(|s| !s.is_empty()) {
        let (id, addr) = part.split_once('=').ok_or(format!("bad node {part}: want id=ip:port"))?;
        out.push((id.parse().map_err(|_| format!("bad node id {id}"))?, addr.to_string()));
    }
    Ok((out, timeout))
}

#[tokio::main]
async fn main() {
    let (nodes, call_timeout_ms) = match parse_args() {
        Ok(x) => x,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let cfg = DirectoryConfig { call_timeout_ms, ..DirectoryConfig::default() };
    let mut direct = BTreeMap::new();
    for (id, addr) in &nodes {
        let ep = Endpoint::from_shared(format!("http://{addr}"))
            .expect("node address")
            .connect_timeout(Duration::from_millis(call_timeout_ms));
        direct.insert(*id, ep.connect_lazy());
    }
    let tool = Arc::new(Tool {
        nodes,
        cfg,
        faults: Arc::new(FaultSwitch::new()),
        fakes: Mutex::new(BTreeMap::new()),
        direct,
        hb: Mutex::new(BTreeMap::new()),
        hb_rounds: Mutex::new((0, 0)),
        started: Instant::now(),
    });

    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        let mut out = tokio::io::stdout();
        while let Some(v) = rx.recv().await {
            let quit = v["op"] == "quit";
            let mut line = v.to_string();
            line.push('\n');
            if out.write_all(line.as_bytes()).await.is_err() || out.flush().await.is_err() || quit {
                break;
            }
        }
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let _ = tx.send(json!({"ok": false, "error": format!("bad json: {e}")}));
                continue;
            }
        };
        let id = req["id"].clone();
        let op = req["op"].as_str().unwrap_or("").to_string();
        if op == "quit" {
            let _ = tx.send(json!({"id": id, "op": "quit", "ok": true}));
            break;
        }
        let tool = tool.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            let node = req["node"].as_u64().unwrap_or(0) as u32;
            let mut ans = match op.as_str() {
                "hello" => json!({"ok": true, "nodes": tool.nodes.iter().map(|(n, a)| json!([n, a])).collect::<Vec<_>>(),
                                  "digest_rpc_built_in": cfg!(feature = "d23"),
                                  "heartbeat_interval_ms": tool.cfg.heartbeat_interval_ms,
                                  "call_timeout_ms": tool.cfg.call_timeout_ms}),
                "register" => tool.register(ids_of(&req)).await,
                "deregister" => tool.deregister(ids_of(&req)).await,
                "query" => tool.query(node, req["brief"] == true).await,
                "digest" => tool.digest(node).await,
                "hb_stats" => tool.hb_stats(),
                other => json!({"ok": false, "error": format!("unknown op {other}")}),
            };
            ans["id"] = id;
            let _ = tx.send(ans);
        });
    }
    drop(tx);
    let _ = writer.await;
    std::process::exit(0);
}
