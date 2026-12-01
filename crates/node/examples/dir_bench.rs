//! P4, D7/D8: directory load tool (an example, so it is not in the main build path).
//!
//!   register  register N synthetic clients (ids 10000..), spread evenly over the 25 zones, each
//!             with 1-3 random offers in its own zone. Sent to every --nodes address (the client
//!             multicasts Register; the same epoch on the 2nd and 3rd node is a retry, no write).
//!   query     --queries Q random Queries per kind against one node, measuring latency:
//!             kind "zone" (a random zone) and "zone+cap" (a random zone and capability).
//!             Prints p50/p95/p99/max per kind, and writes them as JSON with --out.
//!   snapshot  a fixed set of Queries (every zone, every zone x capability, and "everything")
//!             against each --nodes address: prints one hash of all replies per node, so two
//!             snapshots (or two nodes) can be compared. Writes the replies' hash with --out.
//!
//! cargo run --release -p node --example dir_bench -- register --nodes 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053
//! cargo run --release -p node --example dir_bench -- query --nodes 127.0.0.1:50051 --queries 1000
//! cargo run --release -p node --example dir_bench -- snapshot --nodes 127.0.0.1:50051,127.0.0.1:50052

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use common::pb;
use common::pb::directory_client::DirectoryClient;
use tonic::transport::Channel;

const GRID: u32 = 5; // 25 zones, (0,0)..(4,4)
const FIRST_CLIENT_ID: u32 = 10_000;
const TYPES: [pb::ResourceType; 4] = [
    pb::ResourceType::Ambulance,
    pb::ResourceType::FireTruck,
    pb::ResourceType::RescueTeam,
    pb::ResourceType::SupplyTruck,
];

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Register {
        #[arg(long, value_delimiter = ',')]
        nodes: Vec<String>,
        #[arg(long, default_value_t = 300)]
        count: u32,
        #[arg(long, default_value_t = 1)]
        seed: u64,
    },
    Query {
        #[arg(long, value_delimiter = ',')]
        nodes: Vec<String>,
        #[arg(long, default_value_t = 1000)]
        queries: usize,
        #[arg(long, default_value_t = 7)]
        seed: u64,
        #[arg(long)]
        out: Option<String>,
    },
    Snapshot {
        #[arg(long, value_delimiter = ',')]
        nodes: Vec<String>,
        #[arg(long)]
        out: Option<String>,
    },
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

async fn connect(addr: &str) -> anyhow::Result<DirectoryClient<Channel>> {
    let ch = Channel::from_shared(format!("http://{addr}"))?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(10))
        .connect()
        .await?;
    Ok(DirectoryClient::new(ch))
}

fn zone(i: u32) -> pb::Zone {
    pb::Zone { x: i % GRID, y: (i / GRID) % GRID }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Args::parse().cmd {
        Cmd::Register { nodes, count, seed } => register(&nodes, count, seed).await,
        Cmd::Query { nodes, queries, seed, out } => query(&nodes[0], queries, seed, out).await,
        Cmd::Snapshot { nodes, out } => snapshot(&nodes, out).await,
    }
}

async fn register(nodes: &[String], count: u32, seed: u64) -> anyhow::Result<()> {
    let mut rng = Rng(seed.max(1));
    let epoch = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    let mut clients = Vec::new();
    for n in nodes {
        clients.push(connect(n).await?);
    }
    let t = Instant::now();
    let (mut ok, mut failed) = (0, 0);
    for i in 0..count {
        let id = FIRST_CLIENT_ID + i;
        let z = zone(i); // round robin: 12 clients per zone for 300
        let n_offers = 1 + rng.below(3);
        let offers = (0..n_offers)
            .map(|k| pb::Offer {
                resource_id: u64::from(id) * 10 + k,
                owner: id,
                resource_type: TYPES[rng.below(4) as usize] as i32,
                quantity: 1 + rng.below(5) as u32,
                available: true,
                location: Some(z),
                lease_ms: 10_000,
            })
            .collect();
        let req = pb::RegisterRequest {
            request_id: format!("dir-bench-{id}-{epoch}"),
            client_id: id,
            role: "bench".into(),
            zone: Some(z),
            endpoint: format!("127.0.0.1:{}", 40_000 + i),
            offers,
            epoch,
        };
        let mut any = false;
        for c in clients.iter_mut() {
            match c.register(req.clone()).await {
                Ok(_) => any = true,
                Err(e) => eprintln!("client {id}: {e}"),
            }
        }
        if any { ok += 1 } else { failed += 1 }
    }
    println!(
        "registered {ok} of {count} clients (failed {failed}) through {} node(s) in {:.1} s",
        nodes.len(),
        t.elapsed().as_secs_f64()
    );
    Ok(())
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    let i = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[i.clamp(1, sorted.len()) - 1]
}

async fn query(node: &str, queries: usize, seed: u64, out: Option<String>) -> anyhow::Result<()> {
    let mut c = connect(node).await?;
    let mut rng = Rng(seed.max(1));
    // warm-up: connections and the gateway's caches
    for _ in 0..20 {
        c.query(pb::QueryRequest { zone: Some(zone(0)), capability: 0, online_only: false, limit: 0, client_id: 0 }).await?;
    }
    let mut report = serde_json::Map::new();
    for kind in ["zone", "zone+cap"] {
        let mut lat = Vec::with_capacity(queries);
        let mut found = 0usize;
        for _ in 0..queries {
            let z = zone(rng.below(25) as u32);
            let cap = if kind == "zone" { 0 } else { TYPES[rng.below(4) as usize] as i32 };
            let t = Instant::now();
            let r = c
                .query(pb::QueryRequest { zone: Some(z), capability: cap, online_only: false, limit: 0, client_id: 0 })
                .await?;
            lat.push(t.elapsed().as_secs_f64() * 1000.0);
            found += r.into_inner().registrations.len();
        }
        lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let (p50, p95, p99, max) = (pct(&lat, 50.0), pct(&lat, 95.0), pct(&lat, 99.0), lat[lat.len() - 1]);
        println!(
            "{kind:9} {queries} queries: p50 {p50:.1} ms  p95 {p95:.1} ms  p99 {p99:.1} ms  max {max:.1} ms  (avg {:.1} results)",
            found as f64 / queries as f64
        );
        report.insert(
            kind.into(),
            serde_json::json!({"queries": queries, "p50_ms": p50, "p95_ms": p95, "p99_ms": p99, "max_ms": max,
                               "avg_results": found as f64 / queries as f64}),
        );
    }
    if let Some(p) = out {
        std::fs::write(p, serde_json::to_string_pretty(&report)?)?;
    }
    Ok(())
}

/// Every zone, every zone x capability, and one Query for everything: 25 + 100 + 1 Queries.
fn fixed_queries() -> Vec<pb::QueryRequest> {
    let mut qs = Vec::new();
    for i in 0..25 {
        qs.push(pb::QueryRequest { zone: Some(zone(i)), capability: 0, online_only: false, limit: 0, client_id: 0 });
        for t in TYPES {
            qs.push(pb::QueryRequest { zone: Some(zone(i)), capability: t as i32, online_only: false, limit: 0, client_id: 0 });
        }
    }
    qs.push(pb::QueryRequest { zone: None, capability: 0, online_only: false, limit: 0, client_id: 0 });
    qs
}

async fn snapshot(nodes: &[String], out: Option<String>) -> anyhow::Result<()> {
    let mut report = serde_json::Map::new();
    for n in nodes {
        let res = async {
            let mut c = connect(n).await?;
            let mut h = DefaultHasher::new();
            let (mut total, mut everything) = (0usize, 0usize);
            for q in fixed_queries() {
                let all = q.zone.is_none();
                let r = c.query(q).await?.into_inner();
                if all {
                    everything = r.registrations.len();
                }
                total += r.registrations.len();
                format!("{r:?}").hash(&mut h); // the whole reply, field by field
            }
            anyhow::Ok((format!("{:016x}", h.finish()), total, everything))
        }
        .await;
        match res {
            Ok((hash, total, everything)) => {
                println!("node {n}: hash {hash}  ({everything} registrations; {total} rows over 126 queries)");
                report.insert(n.clone(), serde_json::json!({"hash": hash, "registrations": everything, "rows": total}));
            }
            Err(e) => {
                println!("node {n}: no answer: {e}");
                report.insert(n.clone(), serde_json::json!({"error": e.to_string()}));
            }
        }
    }
    if let Some(p) = out {
        std::fs::write(p, serde_json::to_string_pretty(&report)?)?;
    }
    Ok(())
}
