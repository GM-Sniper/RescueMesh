//! RescueMesh cloud node. The same program runs on all 3 machines; only --id differs.
//! Run from the repo root:  cargo run -p node -- --id 1 [--config config/nodes.toml]

// P5's module, used through NodeState. Left unedited; some of its helpers
// (e.g. timeout()) are not called by anyone yet.
#[allow(dead_code)]
mod failure_detector;
// Task 6. No caller in Step A: the election and replication use it in Step B.
#[allow(dead_code)]
mod broadcast;
// P3: election rule. No caller yet: the bid exchange is the next step.
#[allow(dead_code)]
mod election;
mod election_log;
mod fault_log;
// P5: automatic fault injector (Step B). Does nothing unless [faults] enabled = true.
mod fault_round;
mod heartbeat;
mod load;
// P6: NODE_METRICS LOG (ONE CSV ROW PER SECOND: QUEUE, CPU, SERVICE TIME, LOAD SCORE).
// NOTE FOR P1 / STEPA/P1: P6 ADDED ONLY THIS `mod` LINE AND THE `node_metrics::spawn` CALL IN STEP 6
// BELOW. NOTHING ELSE IN THIS FILE CHANGED. PLEASE KEEP BOTH LINES WHEN YOU MERGE MAIN INTO STEPA/P1.
mod node_metrics;
mod peers;
// P4 peer-sync hook (D-08): peer copies of committed records (peer_sync.rs).
mod peer_sync;
// P3: rejoin readiness rule after a mute (Step C).
mod rejoin;
// P1: START/END row per Submit, for P6's measurements (Step C).
mod request_log;
mod service;
mod state;
// P4: in-memory implementation of the shared-state interface (common::shared_state).
mod store;
mod mute;
mod gated_store;
mod s3_store;
// One INFO line every 5 s with what the node did (activity.rs).
mod activity;
mod dispatch;
// P4, Fix 4 check: multi-resource commit tests (docs/p4-f4-check.md).
#[cfg(test)]
mod f4_check;
// Tests only: an in-process fake S3 gateway, and D-13's commit-vs-takeover tests on it.
#[cfg(test)]
mod fake_s3;
#[cfg(test)]
mod s3_race_tests;
// Design B (#103): plans naming client-owned resources, on both stores.
#[cfg(test)]
mod owned_tests;
// Design B (#100): Submit and the dispatcher plan over client offers.
#[cfg(test)]
mod client_offers_tests;
// P1, Phase 2: Discovery/Presence directory: the rules and the in-memory store, its gRPC
// service (served next to Node on the same port) and its CSV log.
mod directory;
// P4, Phase 2: the directory on SeaweedFS (D-10), used when [shared_state] backend = "s3".
mod s3_directory;
// P4 (D-17..D-19): the memory-first directory (both backends), its sync and the assignments.
mod memory_first;
mod directory_sync;
mod assignments;
#[allow(dead_code)] // P4 (#97): read by the submit path once #100 lands
mod planner_offers; // P4 (#97): the free client offers for the planner
mod directory_metrics; // P4: sync-round and digest logs for the experiments
#[cfg(test)]
mod directory_d17_tests;
mod directory_log;
mod directory_service;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use common::NodeId;
use common::config::{ClusterConfig, StateBackend};
use common::pb::directory_server::DirectoryServer;
use common::pb::node_server::NodeServer;
use tracing_subscriber::EnvFilter;

use crate::directory::{DirectoryRules, DirectoryStore};
use crate::directory_log::DirectoryLog;
use crate::directory_service::DirectoryService;
use crate::election_log::ElectionLog;
use crate::fault_log::FaultLog;
use crate::peers::Peers;
use crate::request_log::RequestLog;
use crate::service::NodeService;
use crate::state::NodeState;

/// RescueMesh cloud node.
#[derive(Parser)]
struct Args {
    /// This node's ID; must be listed in the config file.
    #[arg(long)]
    id: NodeId,
    /// Path to the cluster config file.
    #[arg(long, default_value = "config/nodes.toml")]
    config: String,
    /// Run name written in every fault-log row; pass loadgen's --run-id to join the files.
    /// Default: run-<unix seconds>, like loadgen.
    #[arg(long)]
    run_id: Option<String>,
    /// Extra planner work on this node only: replaces `[planner] iterations` from the
    /// shared config, to make it a slower machine in load-balancing tests. At the default
    /// sizes one iteration is about 0.32 us of CPU (since P2's #27), so 30000 is about 10 ms
    /// per plan, 900000 about 0.3 s and 9000000 about 3 s.
    #[arg(long)]
    planner_iterations: Option<usize>,
    /// How many resources the system starts with (default 10; 0 = none, so every resource comes
    /// from a client's offer: the final system). Start ALL nodes with the same value. With the S3 backend the first node to write seeds the bucket, so change it only on
    /// an empty bucket (wipe SeaweedFS first).
    #[arg(long)]
    resource_count: Option<usize>,
}

/// `--planner-iterations`: replaces the config's `[planner] iterations` for this node.
/// Refuses 0, like the config check does.
fn apply_planner_iterations(config: &mut ClusterConfig, iterations: Option<usize>) -> anyhow::Result<()> {
    if let Some(n) = iterations {
        anyhow::ensure!(n > 0, "--planner-iterations must be at least 1");
        config.planner.iterations = n;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 1. Read --id and --config (clap prints a usage message if they are wrong).
    let args = Args::parse();

    // 2. Logging: "info" by default; RUST_LOG=debug shows every heartbeat.
    tracing_subscriber::fmt()
        .with_target(false) // shorter lines in the demo console; the message says what it is
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    // 3. Load and check the config (plus this node's own planner load), then find ourselves in it.
    if let Some(n) = args.resource_count {
        store::set_resource_count(n);
    }
    let mut config = ClusterConfig::load(&args.config)?;
    apply_planner_iterations(&mut config, args.planner_iterations)?;
    let me = config
        .node(args.id)
        .with_context(|| format!("node {} is not listed in {}", args.id, args.config))?;
    // The config check already confirmed addr is ip:port; we only need our port.
    let port = me.addr.parse::<SocketAddr>()?.port();
    // 0.0.0.0 = accept connections from other machines, not just this one.
    let listen = SocketAddr::from(([0, 0, 0, 0], port));

    // 4. One lazy connection per peer (dials nothing yet).
    let peers = Peers::new(&config, args.id)?;
    let peer_ids: Vec<NodeId> = peers.ids().collect();

    // 5. Shared state, given to the service and the background tasks, with P5's
    //    fault CSV (appended to across restarts; /logs is git-ignored).
    let run_id = args.run_id.unwrap_or_else(|| {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        format!("run-{secs}")
    });
    let log_path = format!("logs/faults-node{}.csv", args.id);
    let fault_log = FaultLog::open(&log_path, args.id, &run_id)
        .with_context(|| format!("cannot open fault log {log_path}"))?;
    // P3: election CSV, same run_id so P6 can join it with the other logs.
    let election_log_path = format!("logs/elections-node{}.csv", args.id);
    let election_log = ElectionLog::open(&election_log_path, args.id, &run_id)
        .with_context(|| format!("cannot open election log {election_log_path}"))?;
    // P1: request CSV (START/END per Submit), same run_id, for P6's lost-request cases.
    let request_log_path = format!("logs/requests-node{}.csv", args.id);
    let request_log = RequestLog::open(&request_log_path, args.id, &run_id)
        .with_context(|| format!("cannot open request log {request_log_path}"))?;
    // P5, Step C: the shared-state backend. "memory" (default) keeps P4's per-node store;
    // "s3" connects to the SeaweedFS S3 gateway named in [shared_state] (see s3_store.rs).
    let backend = config.shared_state.clone();
    // The directory's storage: P1's in-memory stand-in, or one shared table on SeaweedFS.
    // P4 (D-17): the directory is memory-first on every backend; with s3 the storage is its backup.
    let mut directory_backup: Option<Arc<s3_directory::S3DirectoryStore>> = None;
    let mut assignment_backup: Option<Arc<s3_store::S3Store>> = None; // P4 (D-20)
    let mut node_state = NodeState::new(args.id, config, peers)
        .with_fault_log(fault_log)
        .with_election_log(election_log)
        .with_request_log(request_log);
    let mut peer_sync = None; // P4 peer-sync hook (D-08): only with the S3 backend
    if backend.backend == StateBackend::S3 {
        let s3 = s3_store::S3Store::connect(&backend, store::default_resources())
            .await
            .with_context(|| format!("cannot reach the shared state at {}/{}", backend.endpoint, backend.bucket))?;
        let s3 = Arc::new(s3);
        directory_backup = Some(Arc::new(s3_directory::S3DirectoryStore::new(s3.clone())));
        assignment_backup = Some(s3.clone());
        // Every 5 s: give back resources still claimed by already-resolved incidents, and free
        // claims abandoned by a node that died before committing (the snapshot needs this).
        let sweeper = s3.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                tick.tick().await;
                match sweeper.sweep_claims().await {
                    Ok(0) => {}
                    Ok(n) => activity::add_n(&activity::COUNTERS.swept, n as u64),
                    Err(e) => tracing::debug!(%e, "sweeper: shared state not reachable this round"),
                }
            }
        });
        // P4 peer-sync hook (D-08): commits and resolves go through the copy, which pushes them.
        let sync = peer_sync::PeerSync::start(args.id, &node_state.config).await?;
        node_state = node_state.with_store(sync.wrap(s3));
        peer_sync = Some(sync);
    }
    tracing::info!(backend = ?backend.backend, endpoint = %backend.endpoint, bucket = %backend.bucket, "shared state");
    let state = Arc::new(node_state);
    if let Some(sync) = &peer_sync {
        sync.attach(&state); // P4 peer-sync hook (D-08)
    }

    // 6. Background tasks: CPU sampling for the load score (P3), heartbeats to
    //    each peer, and the detector ticker.
    load::spawn_sampler(state.clone());
    activity::spawn(state.clone(), std::time::Duration::from_secs(5));
    heartbeat::spawn_senders(state.clone());
    heartbeat::spawn_ticker(state.clone());
    fault_round::spawn(state.clone());
    // P1, Phase 1 fix: give queued incidents (no resource was free) a resource once one is.
    dispatch::spawn(state.clone());
    // P3: a (re)started node has missed what happened while it was down, like a muted one,
    // so it bids again only once the rejoin rule passes (rejoin.rs).
    state.set_ready(false);
    let rejoining = state.clone();
    tokio::spawn(async move { rejoin::rejoin(&rejoining, "startup").await });
    // P6 (SEE NOTE AT THE TOP, P1): ONE ROW PER SECOND TO logs/node_metrics-node<ID>.CSV
    node_metrics::spawn(state.clone(), format!("logs/node_metrics-node{}.csv", args.id))
        .context("cannot open the node_metrics log")?;

    // P1, Phase 2: the Discovery/Presence directory. In-memory stand-in: each node keeps its own
    // table, and clients send every state change to all 3 nodes (directory.rs). Same run_id in its
    // CSV, so P6 can join it with the other logs.
    let directory_log_path = format!("logs/directory-node{}.csv", args.id);
    let directory_log = Arc::new(DirectoryLog::open(&directory_log_path, args.id, &run_id)
        .with_context(|| format!("cannot open directory log {directory_log_path}"))?);
    // P4: one row per anti-entropy round, and a digest sample every 5 s (directory_metrics.rs).
    let sync_log_path = format!("logs/directory-sync-node{}.csv", args.id);
    let sync_log = Arc::new(directory_metrics::SyncLog::open(&sync_log_path, args.id, &run_id)
        .with_context(|| format!("cannot open {sync_log_path}"))?);
    let digest_log_path = format!("logs/directory-digest-node{}.csv", args.id);
    let digest_log = Arc::new(directory_metrics::DigestLog::open(&digest_log_path, args.id, &run_id)
        .with_context(|| format!("cannot open {digest_log_path}"))?);
    let times = memory_first::Times {
        lease_ms: state.config.directory.registration_lease_ms,
        tombstone_ms: backend.directory_tombstone_ms,
    };
    let memory_first = Arc::new(memory_first::MemoryFirstStore::unready(directory_backup, times));
    memory_first.spawn_background(std::time::Duration::from_millis(backend.directory_sweep_ms));
    // D-19: the other nodes' directory sync addresses (same port as Node).
    let sync_peers: Vec<(NodeId, String)> = state
        .config
        .nodes
        .iter()
        .filter(|n| n.id != args.id)
        .map(|n| (n.id, n.addr.clone()))
        .collect();
    let syncer = Arc::new(
        directory_sync::Syncer::new(memory_first.clone(), args.id, &sync_peers)?
            .with_mute(state.clone())
            .with_log(sync_log),
    );
    // Phase 2 fixes (docs/phase2-fixes-after-run.md): every 0.5 s (was 5 s), so presence
    // convergence is measured to half a second, not to the sample period.
    directory_metrics::spawn_digest_log(digest_log, memory_first.clone(), std::time::Duration::from_millis(500));
    {
        // D-19: rebuild before answering: the storage copy (one lease from now), then one round
        // with the first peer that answers within 2 s. Until then every directory call answers
        // Unavailable. Then anti-entropy every directory_sync_ms with a random live peer.
        let store = memory_first.clone();
        let syncer = syncer.clone();
        let alive_state = state.clone();
        let every = std::time::Duration::from_millis(backend.directory_sync_ms);
        tokio::spawn(async move {
            let t = std::time::Instant::now();
            match store.load_backup(directory_service::now_ms()).await {
                Ok((regs, notes)) => tracing::info!(regs, notes, "directory: loaded the storage copy"),
                Err(e) => tracing::warn!(?e, "directory: storage not reachable at start; peers only"),
            }
            match syncer.startup().await {
                Some(s) => tracing::info!(peer = s.peer, differing = s.buckets_differing, pulled = s.pulled,
                    pushed = s.pushed, "directory: synced with a peer at start"),
                None => tracing::info!("directory: no peer answered in 2 s; the storage copy alone"),
            }
            store.set_ready();
            tracing::info!(took_ms = t.elapsed().as_millis() as u64, "directory: ready");
            syncer.spawn_periodic(every, move || alive_state.alive_peers());
        });
    }
    let directory_store: Arc<dyn DirectoryStore> = memory_first.clone();
    // P4 (D-20): lease records from the owners. The Assignments reads answer UNAVAILABLE until the
    // storage copy is loaded (retried until it is); the directory does not wait for it.
    let assignment_store = Arc::new(assignments::AssignmentStore::new(assignment_backup));
    assignment_store.spawn_backup();
    assignment_store.spawn_forget(); // Phase 2 fix 1: ended leases leave memory after 10 min
    assignment_store.spawn_load(assignments::LOAD_RETRY_FIRST, assignments::LOAD_RETRY_CAP);
    let directory_rules = DirectoryRules::new(directory_store, state.config.directory);
    let directory = DirectoryService::new(state.clone(), Arc::new(directory_rules))
        .with_log(directory_log.clone())
        .with_assignments(assignment_store.clone()); // P4 (D-29): UpdateAssignment records here
    // P4 (#97): the free client offers for the planner, from both stores above (memory only).
    // The cloud ids are what this node's store holds (loaded or seeded at start, none with no
    // cloud resources), read once here and retried until the store answers; until then the
    // list is empty. Never on the submit path.
    let offers = Arc::new(planner_offers::PlannerOffers::new(memory_first.clone(), assignment_store.clone()));
    let _ = state.planner_offers.set(offers.clone());
    {
        let state = state.clone();
        tokio::spawn(async move {
            let mut pause = assignments::LOAD_RETRY_FIRST;
            loop {
                match state.store.snapshot().await {
                    Ok(s) => {
                        tracing::info!(cloud_resources = s.resources.len(), "planner offers: cloud resource ids known");
                        offers.set_cloud_ids(s.resources.iter().map(|r| r.id));
                        break;
                    }
                    Err(e) => tracing::warn!(%e, "planner offers: store not answering; cloud ids unknown, no offers yet"),
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(assignments::LOAD_RETRY_CAP);
            }
        });
    }

    // 7. Open the doors: serve the Node and Directory services on the same port until Ctrl+C.
    let planner_iterations = state.config.planner.iterations; // in the log, so every run says which node was loaded
    tracing::info!(id = args.id, %listen, peers = ?peer_ids, %run_id, fault_log = %log_path, planner_iterations, "node listening");
    tonic::transport::Server::builder()
        .add_service(NodeServer::new(NodeService::new(state.clone())))
        .add_service(DirectoryServer::new(directory))
        .add_service(common::pb::directory_sync_server::DirectorySyncServer::new(
            directory_sync::SyncService::new(memory_first.clone(), args.id).with_mute(state.clone()),
        ))
        .add_service(common::pb::assignments_server::AssignmentsServer::new(
            assignments::AssignmentService::new(assignment_store).with_mute(state.clone()).with_log(directory_log.clone()),
        ))
        .add_optional_service(peer_sync.as_ref().map(|s| s.server())) // P4 peer-sync hook (D-08)
        .serve(listen)
        .await
        .with_context(|| format!("server on {listen} stopped"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn planner_iterations_flag_replaces_the_config_value() {
        let mut cfg = ClusterConfig::parse(
            "[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n\
             [[nodes]]\nid = 2\naddr = \"127.0.0.1:50052\"\n",
        )
        .unwrap();
        let shared = cfg.planner.iterations;
        apply_planner_iterations(&mut cfg, None).unwrap();
        assert_eq!(cfg.planner.iterations, shared, "no flag: the config's value stays");
        apply_planner_iterations(&mut cfg, Some(30_000)).unwrap();
        assert_eq!(cfg.planner.iterations, 30_000);
        assert!(apply_planner_iterations(&mut cfg, Some(0)).is_err(), "0 is refused");
    }
}
