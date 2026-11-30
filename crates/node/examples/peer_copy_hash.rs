//! P4, D-08 debug call: asks every node for the hash of its copy of committed records and
//! says whether the copies match. Lab: run from the repo root on any machine:
//!   cargo run -p node --example peer_copy_hash -- --config config/nodes.lab.toml
//! It sends `SyncSince` with `only_listed = true` and an empty vector, which returns no
//! records, only `copy_hash` and `copy_records` (docs/p4-peer-sync.md).

use std::time::Duration;

use clap::Parser;
use common::config::ClusterConfig;
use common::pb::SyncSinceRequest;
use common::pb::peer_sync_client::PeerSyncClient;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "config/nodes.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let cfg = ClusterConfig::load(&args.config)?;
    let mut hashes = Vec::new();
    for node in &cfg.nodes {
        let ask = async {
            let mut c = PeerSyncClient::connect(format!("http://{}", node.addr)).await?;
            let req = SyncSinceRequest {
                from_node: 0,
                have: vec![],
                only_listed: true,
                max_records: 0,
                floors: vec![],
            };
            anyhow::Ok(c.sync_since(req).await?.into_inner())
        };
        match tokio::time::timeout(Duration::from_secs(2), ask).await {
            Ok(Ok(r)) => {
                let state = common::pb::CopyState::try_from(r.copy_state)
                    .map(|s| s.as_str_name().trim_start_matches("COPY_STATE_").to_string())
                    .unwrap_or_default();
                println!("node {}  records {:>7}  hash {}  {state}", node.id, r.copy_records, r.copy_hash);
                hashes.push(r.copy_hash);
            }
            Ok(Err(e)) => println!("node {}  no answer: {e}", node.id),
            Err(_) => println!("node {}  no answer within 2 s", node.id),
        }
    }
    let all_same = hashes.windows(2).all(|w| w[0] == w[1]);
    println!(
        "{}",
        match (hashes.len(), all_same) {
            (0, _) => "no node answered".to_string(),
            (n, true) => format!("MATCH: {n} of {} copies are identical", cfg.nodes.len()),
            (_, false) => "DIFFER: the copies are not (yet) the same".to_string(),
        }
    );
    Ok(())
}
