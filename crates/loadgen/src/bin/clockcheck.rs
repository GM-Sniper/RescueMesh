//! N8 (Phase 1 feedback, criterion A): measures how far each cloud node's clock is from this
//! machine's, so the report can give the clock offset between the PCs as an error bar instead
//! of assuming the clocks agree.
//!
//!   cargo run --release -p loadgen --bin clockcheck -- --config config/nodes.lab.toml
//!   cargo run --release -p loadgen --bin clockcheck -- --config config/nodes.lab.toml --samples 50 --tag before
//!
//! Run it before and after each lab run (on any PC; on each client PC to place it too).
//!
//! How (Cristian's method, as NTP does it): send a Heartbeat to a node and note this machine's
//! clock when it leaves (t0) and when the reply arrives (t3); the reply carries the node's clock
//! when it answered (T, `HeartbeatReply.node_time_us`). If the reply was written halfway through
//! the round trip, the node's clock minus ours is T - (t0 + t3) / 2. The answer can be wrong by
//! at most half the round trip, so of all samples the one with the shortest round trip is the
//! most precise: its offset is reported, with +- half its round trip as the error bar.
//!
//! Prints one line per node, and the offset between each pair of nodes (the difference of their
//! offsets; the error bars add up). Appends the same to `results/clock-offsets.csv`:
//! `measured_at_us,from_host,tag,node,samples,answered,best_rtt_us,offset_us,error_us,median_offset_us`.
//!
//! A Heartbeat from a client (from_node 0) changes nothing on the node (the failure detector
//! ignores it). A muted or dead node does not answer: it is reported as unreachable.

use std::fs::OpenOptions;
use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use common::config::ClusterConfig;
use common::pb::HeartbeatRequest;
use common::pb::node_client::NodeClient;

#[derive(Parser)]
#[command(about = "N8: measure each cloud node's clock offset from this machine")]
struct Args {
    /// The cluster file: where the nodes are.
    #[arg(long, default_value = "config/nodes.toml")]
    config: String,
    /// Round trips per node.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    samples: u32,
    /// A label for the CSV, e.g. "before" or "after".
    #[arg(long, default_value = "")]
    tag: String,
    /// Where to append the results.
    #[arg(long, default_value = "results/clock-offsets.csv")]
    out: String,
}

/// One node's result.
struct Measured {
    node: u32,
    answered: u32,
    best_rtt_us: i64,
    offset_us: i64,
    median_offset_us: i64,
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros() as i64).unwrap_or(0)
}

/// From samples of (round trip, offset): the offset of the shortest round trip, that round
/// trip, and the median offset (a check: far from the best one = an unsteady network).
fn summarize(samples: &[(i64, i64)]) -> Option<(i64, i64, i64)> {
    let best = samples.iter().min_by_key(|(rtt, _)| *rtt)?;
    let mut offsets: Vec<i64> = samples.iter().map(|(_, o)| *o).collect();
    offsets.sort_unstable();
    Some((best.0, best.1, offsets[offsets.len() / 2]))
}

/// The node's clock minus ours, from one round trip: sent at t0, answered at node time t, back at t3.
fn offset_of(t0: i64, t: i64, t3: i64) -> (i64, i64) {
    (t3 - t0, t - (t0 + t3) / 2)
}

async fn measure(id: u32, addr: &str, samples: u32) -> Measured {
    let mut got = Vec::new();
    if let Ok(endpoint) = tonic::transport::Endpoint::from_shared(format!("http://{addr}")) {
        let endpoint = endpoint.connect_timeout(Duration::from_secs(1)).timeout(Duration::from_secs(1));
        if let Ok(channel) = endpoint.connect().await {
            let mut client = NodeClient::new(channel);
            for seq in 0..samples {
                let t0 = now_us();
                let reply = client.heartbeat(HeartbeatRequest { from_node: 0, seq: seq as u64 }).await;
                let t3 = now_us();
                if let Ok(r) = reply {
                    let r = r.into_inner();
                    if r.node_time_us > 0 {
                        got.push(offset_of(t0, r.node_time_us as i64, t3));
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    let answered = got.len() as u32;
    match summarize(&got) {
        Some((best_rtt_us, offset_us, median_offset_us)) => Measured { node: id, answered, best_rtt_us, offset_us, median_offset_us },
        None => Measured { node: id, answered: 0, best_rtt_us: 0, offset_us: 0, median_offset_us: 0 },
    }
}

/// This machine's name for the `from_host` column. On Linux, from the kernel: `HOSTNAME` is a
/// bash variable that is not exported, so a program started from bash does not see it. Windows
/// exports `COMPUTERNAME`.
fn host_name() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "unknown".into())
}

fn ms(us: i64) -> String {
    format!("{:+.3} ms", us as f64 / 1000.0)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let cfg = ClusterConfig::load(&args.config).with_context(|| format!("reading {}", args.config))?;
    let host = host_name();
    let at = now_us();

    let mut results = Vec::new();
    for n in &cfg.nodes {
        results.push(measure(n.id, &n.addr, args.samples).await);
    }

    println!("clock offsets from {host} ({} round trips per node; node clock minus this machine's):", args.samples);
    for m in &results {
        if m.answered == 0 {
            println!("  node {}: unreachable (muted, down, or wrong address)", m.node);
        } else {
            println!(
                "  node {}: {} +- {:.3} ms  (best round trip {:.3} ms, median offset {}, {}/{} answered)",
                m.node,
                ms(m.offset_us),
                m.best_rtt_us as f64 / 2000.0,
                m.best_rtt_us as f64 / 1000.0,
                ms(m.median_offset_us),
                m.answered,
                args.samples
            );
        }
    }
    let up: Vec<&Measured> = results.iter().filter(|m| m.answered > 0).collect();
    if up.len() > 1 {
        println!("between nodes (A minus B):");
        for (i, a) in up.iter().enumerate() {
            for b in &up[i + 1..] {
                let error = (a.best_rtt_us + b.best_rtt_us) as f64 / 2000.0;
                println!("  node {} - node {}: {} +- {error:.3} ms", a.node, b.node, ms(a.offset_us - b.offset_us));
            }
        }
    }

    if let Some(dir) = std::path::Path::new(&args.out).parent() {
        std::fs::create_dir_all(dir).ok();
    }
    let mut file = OpenOptions::new().create(true).append(true).open(&args.out)?;
    if file.metadata()?.len() == 0 {
        writeln!(file, "measured_at_us,from_host,tag,node,samples,answered,best_rtt_us,offset_us,error_us,median_offset_us")?;
    }
    for m in &results {
        writeln!(
            file,
            "{at},{host},{},{},{},{},{},{},{},{}",
            args.tag,
            m.node,
            args.samples,
            m.answered,
            m.best_rtt_us,
            m.offset_us,
            m.best_rtt_us / 2,
            m.median_offset_us
        )?;
    }
    println!("appended to {}", args.out);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_offset_is_taken_halfway_through_the_round_trip() {
        // Sent at 1000, back at 1400 (a 400 us round trip); the node's clock said 6200 when it
        // answered, which is 5000 ahead of our midpoint (1200).
        assert_eq!(offset_of(1_000, 6_200, 1_400), (400, 5_000));
        // A node behind us.
        assert_eq!(offset_of(1_000, 700, 1_400), (400, -500));
    }

    #[test]
    fn the_shortest_round_trip_gives_the_reported_offset() {
        let samples = [(900, 5_400), (300, 5_010), (600, 4_800)];
        assert_eq!(summarize(&samples), Some((300, 5_010, 5_010)));
        assert_eq!(summarize(&[]), None);
    }
}
