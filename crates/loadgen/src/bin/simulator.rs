//! Phase 2 client simulator (owner: P6): one process plays many clients at once, so 3 client PCs
//! can run the 300 clients the build plan asks for (Contract decision 5: one process hosting many
//! logical clients, each with its own peer listener).
//!
//!   cargo run --release -p loadgen --bin simulator -- --config config/nodes.toml --clients 100 \
//!       --first-id 10000 --host 127.0.0.1 --base-port 61000 --secs 120 --seed 1 --run-id sim-r1 --pc pc1
//!
//! On the lab's 3 client PCs, give each PC its own `--first-id` (10000, 10100, 10200), its own
//! `--pc` (pc1, pc2, pc3) and its real IP as `--host`; same `--seed` and `--run-id` everywhere.
//!
//! Each simulated client, built only from the team's pieces:
//! 1. a peer listener (P5's `PeerNode`), with dissemination (P6) plugged into `Forward`. Owner
//!    decisions: P1's `TempOwner` (first come, first served, versioned leases, expiry on the
//!    owner's clock) until P2's lease manager replaces it behind the same calls (`SimHandler` is the
//!    one place to change);
//! 2. registration on all three nodes, heartbeats every 10 s, a new Register after every
//!    reconnect, and notes handled first (P1's `Presence`, with P3's `Offline` as note handler);
//!    after every reconnect, P3's reconnect check (each action logged while offline is kept,
//!    dropped or marked IN_RECONCILIATION), with the Renew-based checker of P1's `peer` program;
//! 3. seeded offers: `--owner-share` of the clients own 1 or 2 resources;
//! 4. a seeded workload: about every `--need-every-ms`, a need (random resource type, urgency
//!    1-10). With `--flow incident` (the default, #102) it goes through P1's client workflow
//!    (#101, `client::workflow::run_incident`): Submit the incident to the cloud, take the plan's
//!    recommended owner for each responder and ask it directly, and fall back to a ranked search
//!    of the directory if it refuses; the incident is resolved in the cloud after the mission.
//!    With `--flow direct` (Phase 2 before #101) P1's `acquire` finds the owners and asks them
//!    directly, best first, with no cloud plan. The incident is
//!    also disseminated to its zone (an INCIDENT_SUMMARY): pushed to every client subscribed to
//!    that zone (P5's zone subscriptions; each client subscribes to its own zone at the clients
//!    registered there, again after every reconnect, and unsubscribes at the end), then
//!    forwarded under the hop limit and fan-out. A granted resource is used halfway
//!    through its mission (P3 logs the use as speculative if the client is offline then) and
//!    given back at the end (a release made offline is sent after the reconnect check);
//! 5. seeded churn: about every `--offline-every-ms` (0 = never) the client disconnects or is
//!    killed for 2-20 s, then comes back (P5's fault switch) and registers again (P1).
//!
//! The glue between the pieces (`SimHandler`, `SimInbox`, `SimChecker`, the expiry task, the
//! release sending) is the same as in P1's `crates/client/src/bin/peer.rs`, which keeps it private
//! to that program. FLAG(P1 Ramy): if it moves into the client library, the simulator should use it.
//!
//! Everything random comes from `--seed`, the client ID and a counter, so the same seed gives the
//! same clients, needs and faults (the grading asks for 3 runs under the same conditions).
//!
//! Output, in `<out>/<run_id>/logs/` (columns: docs/p6-phase2-log-format.md):
//!   peer-calls-<pc>.csv     every peer call and every cloud call (P5's and P1's rows)
//!   dissemination-<pc>.csv  every message started or received (P6)
//!   sim-<pc>.csv            one row per need: how getting the resource ended
//!   clients-<pc>.csv        each client's zone (Phase 2 fixes: dissemination coverage)
//!   incidents-<pc>.csv      --flow incident: one row per responder, the same columns as P1's peer program
//!   client-faults-<pc>.csv  every fault the simulator applied
//!   offline-<pc>.csv        P3's offline log: notes, actions while offline, reconnect verdicts
//!   leases-<pc>.csv         every owner decision (client::lease_log): conflicts, the no-double-hold audit
//! and `<out>/<run_id>/sim-meta-<pc>.txt`: the command, seed, git commit and totals.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use clap::Parser;
use client::acquire::{Acquired, Answer, Need, acquire};
use client::cloud_assign::{self, AssignmentSender};
use client::dissemination::{self, Dissemination, DisseminationLog, Peer, PeerSource, WithDissemination};
use client::offline::{LeaseChecker, Offline, OfflineCsv, OfflineSettings, OwnerInbox, OwnerView, ReconnectReport};
use client::lease_log::LeaseLog;
use client::owner::TempOwner;
use client::peer::{CallResult, PeerConfig, PeerHandler, PeerLog, PeerNode, new_message_id};
use client::presence::{DirectoryResolver, Presence};
use client::workflow::{self, IncidentReport, Reported, Via, WorkflowSettings, run_incident};
use client::ClientMiddleware;
use common::config::{ClientIdentity, ClusterConfig};
use common::conversions::zone_to_pb;
use common::domain::{Category, Zone};
use common::pb;
use tokio::sync::watch;

#[derive(Parser, Debug)]
#[command(about = "Phase 2 simulator: many clients in one process, each with its own peer listener")]
struct Args {
    /// Cluster file: the nodes' addresses and the [directory] and [peer] tables.
    #[arg(long, default_value = "config/nodes.toml")]
    config: PathBuf,
    /// Clients in this process.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    clients: u32,
    /// The first client ID; the others follow. 10000 and up (Contract).
    #[arg(long, default_value_t = common::config::FIRST_CLIENT_ID)]
    first_id: u32,
    /// The address other clients use to reach this PC (its LAN IP in the lab).
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Client i listens on base_port + i. Keep the range outside the OS's ports for outgoing
    /// connections, or a listener can find its port taken: Linux uses 32768-60999 (so 61000 is fine
    /// in the lab), Windows 49152-65535 (use e.g. --base-port 40000 on a Windows laptop).
    #[arg(long, default_value_t = 61000)]
    base_port: u16,
    /// How long the workload runs, in seconds (registration and the clean exit come on top).
    #[arg(long, default_value_t = 120)]
    secs: u64,
    /// Same seed = same clients, needs and faults.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Share of clients that own resources (0 to 1).
    #[arg(long, default_value_t = 0.3)]
    owner_share: f64,
    /// Mean time between two needs of one client, in ms (random gaps around it).
    #[arg(long, default_value_t = 10_000)]
    need_every_ms: u64,
    /// Mean time between two faults of one client, in ms. 0 = no faults.
    #[arg(long, default_value_t = 0)]
    offline_every_ms: u64,
    /// Share of faults that are a kill (listener closed, peer state lost); the rest are disconnects.
    #[arg(long, default_value_t = 0.2)]
    kill_share: f64,
    /// Disseminate an incident summary to the zone with every need.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    disseminate: bool,
    /// Dissemination: most hops a message travels from its origin (Contract default 3). For the
    /// hop-limit experiment (2, 3, 4): every PC of one run must use the same value.
    #[arg(long, default_value_t = dissemination::Config::default().hop_limit, value_parser = clap::value_parser!(u32).range(1..))]
    hop_limit: u32,
    /// Dissemination: peers each client passes a new message on to (Contract default 3).
    #[arg(long, default_value_t = dissemination::Config::default().fanout)]
    fanout: usize,
    /// How a need is served: `incident` (#102: Submit to the cloud, ask the plan's recommended
    /// owner, fall back to a search) or `direct` (search the directory and ask the owners, no plan).
    #[arg(long, value_enum, default_value_t = Flow::Incident)]
    flow: Flow,
    /// Name of this machine in the log file names, e.g. pc1.
    #[arg(long, default_value = "pc1")]
    pc: String,
    /// The run's name; the same on every PC and node of one run.
    #[arg(long)]
    run_id: Option<String>,
    /// Results folder.
    #[arg(long, default_value = "results")]
    out: PathBuf,
}

/// How a need is served (`--flow`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum Flow {
    /// P1's client workflow (#101): cloud plan, recommended owner, fallback search.
    Incident,
    /// P1's `acquire` only: search the directory and ask the owners (no cloud plan).
    Direct,
}

impl Flow {
    fn name(self) -> &'static str {
        match self {
            Flow::Incident => "incident",
            Flow::Direct => "direct",
        }
    }
}

/// Totals for the meta file and the summary line.
#[derive(Default)]
struct Totals {
    registered: AtomicU64,
    /// Zone subscriptions accepted at start (one per client and peer it subscribed at).
    subscriptions: AtomicU64,
    needs: AtomicU64,
    granted: AtomicU64,
    none_available: AtomicU64,
    offline: AtomicU64,
    no_directory: AtomicU64,
    /// --flow incident: needs served by cloud resources only (nothing asked of a client owner).
    cloud: AtomicU64,
    /// --flow incident: the cloud kept the incident queued past the wait (no responders).
    queued_too_long: AtomicU64,
    /// --flow incident: the cloud could not be reached; the peers were searched directly.
    cloud_unreachable: AtomicU64,
    faults: AtomicU64,
    delivered: AtomicU64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    if !(0.0..=1.0).contains(&args.owner_share) || !(0.0..=1.0).contains(&args.kill_share) {
        bail!("--owner-share and --kill-share must be between 0 and 1");
    }
    if args.first_id < common::config::FIRST_CLIENT_ID {
        bail!("--first-id must be {} or more (node IDs are 1 to 3)", common::config::FIRST_CLIENT_ID);
    }
    if u32::from(args.base_port) + args.clients > 65_535 {
        bail!("--base-port + --clients goes past port 65535");
    }
    let cluster = ClusterConfig::load(&args.config)?;
    let nodes: Vec<(u32, String)> = cluster.nodes.iter().map(|n| (n.id, n.addr.clone())).collect();
    let cloud_addresses: Vec<String> = nodes.iter().map(|(_, address)| address.clone()).collect();
    let assignment_sender = Arc::new(
        AssignmentSender::new(&cloud_addresses).map_err(|error| anyhow::anyhow!(error.to_string()))?,
    );
    let run_id = args.run_id.clone().unwrap_or_else(|| format!("sim-{}", unix_ms() / 1000));
    let run_dir = args.out.join(&run_id);
    let logs = run_dir.join("logs");
    fs::create_dir_all(&logs)?;

    let peer_log = Arc::new(PeerLog::open(logs.join(format!("peer-calls-{}.csv", args.pc)), &run_id)?);
    let diss_log = Arc::new(DisseminationLog::open(logs.join(format!("dissemination-{}.csv", args.pc)), &run_id)?);
    let sim_log = Arc::new(CsvLog::open(&logs.join(format!("sim-{}.csv", args.pc)), &run_id, SIM_HEADER)?);
    let fault_log = Arc::new(CsvLog::open(&logs.join(format!("client-faults-{}.csv", args.pc)), &run_id, FAULT_HEADER)?);
    // --flow incident: P1's workflow log, and one set of cloud connections shared by every client
    // (cheap to clone; connects on the first Submit).
    let incident_log = match args.flow {
        Flow::Incident => Some(Arc::new(CsvLog::open(&logs.join(format!("incidents-{}.csv", args.pc)), &run_id, INCIDENT_HEADER)?)),
        Flow::Direct => None,
    };
    let node_addrs: Vec<(u32, &str)> = nodes.iter().map(|(n, a)| (*n, a.as_str())).collect();
    let cloud = ClientMiddleware::for_nodes(&node_addrs, workflow::submit_policy())?;
    let offline_csv = Arc::new(OfflineCsv::open(logs.join(format!("offline-{}.csv", args.pc)), &run_id)?); // P3's, shared by every client
    // Every owner decision (grant, refusal, renew, release, expiry, STALE): conflicts and the
    // no-double-hold audit (client::lease_log), shared by every owner of this process.
    let lease_log = Arc::new(LeaseLog::open(logs.join(format!("leases-{}.csv", args.pc)), &run_id)?);
    let totals = Arc::new(Totals::default());
    let (stop_tx, stop_rx) = watch::channel(false);

    println!(
        "{} clients ({}..={}) on {}:{}..; {} nodes; {} s; seed {}; flow {}; run {run_id}",
        args.clients,
        args.first_id,
        args.first_id + args.clients - 1,
        args.host,
        args.base_port,
        nodes.len(),
        args.secs,
        args.seed,
        args.flow.name()
    );

    // 1. Start every client: listener, then registration. All at once; each registers on its own.
    let mut clients = Vec::new();
    for i in 0..args.clients {
        let id = args.first_id + i;
        let c = start_client(&args, &cluster, &nodes, id, i, &peer_log, &diss_log, &offline_csv, &lease_log, &totals)
            .await
            .with_context(|| format!("client {id}"))?;
        clients.push(c);
    }
    let mut registering = tokio::task::JoinSet::new();
    for c in &clients {
        let (presence, totals) = (c.presence.clone(), totals.clone());
        registering.spawn(async move {
            if presence.register_until_ok().await.is_ok() {
                totals.registered.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    while registering.join_next().await.is_some() {}
    println!("registered: {} of {}", totals.registered.load(Ordering::Relaxed), args.clients);

    // Zone subscriptions (P5): every client subscribes to incident updates for its own zone, at
    // the clients registered there, once all are registered (so each finds the others).
    let mut subscribing = tokio::task::JoinSet::new();
    for c in &clients {
        let (c, totals) = (c.clone(), totals.clone());
        subscribing.spawn(async move {
            let n = subscribe_to_own_zone(&c).await;
            totals.subscriptions.fetch_add(n as u64, Ordering::Relaxed);
        });
    }
    while subscribing.join_next().await.is_some() {}
    println!("zone subscriptions: {}", totals.subscriptions.load(Ordering::Relaxed));
    // Phase 2 fixes (docs/phase2-fixes-after-run.md): who is in which zone, so `phase2` can
    // measure dissemination coverage (the share of a zone's other clients a message reached).
    {
        let zones = CsvLog::open(&logs.join(format!("clients-{}.csv", args.pc)), &run_id, CLIENTS_HEADER)?;
        for c in &clients {
            zones.write(&format!("{},{},{}", c.id, c.zone.x, c.zone.y));
        }
    }

    // 2. The workload and the churn, until --secs or Ctrl+C.
    let started = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for c in &clients {
        c.heartbeats.lock().unwrap().replace(c.presence.spawn_heartbeats());
        // After every reconnect: P3's check of what was done offline, then the offline releases.
        let back = c.clone();
        c.presence.spawn_reconnect_watch(move |_| {
            let c = back.clone();
            tokio::spawn(async move { after_reconnect(&c).await });
        });
        spawn_expiry(c.owner.clone(), c.node.clone(), assignment_sender.clone());
        let flow = Serve { cloud: cloud.clone(), incident_log: incident_log.clone() };
        tasks.spawn(workload(c.clone(), args.seed, args.need_every_ms, args.disseminate, flow, stop_rx.clone(), sim_log.clone(), totals.clone()));
        if args.offline_every_ms > 0 {
            tasks.spawn(churn(c.clone(), args.seed, args.offline_every_ms, args.kill_share, stop_rx.clone(), fault_log.clone(), totals.clone()));
        }
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(args.secs)) => {}
        _ = tokio::signal::ctrl_c() => eprintln!("stop requested"),
    }
    let _ = stop_tx.send(true);
    while tasks.join_next().await.is_some() {}
    let ran = started.elapsed();

    // 3. Clean exit: every client deregisters (P1), so it leaves the directory at once.
    let mut leaving = tokio::task::JoinSet::new();
    for c in &clients {
        if let Some(h) = c.heartbeats.lock().unwrap().take() {
            h.abort();
        }
        c.node.reconnect(); // a client still disconnected by the churn could not send its Deregister
        let (presence, node) = (c.presence.clone(), c.node.clone());
        leaving.spawn(async move {
            // A subscription lasts as long as the registration (Contract): unsubscribe, then leave.
            let _ = tokio::time::timeout(Duration::from_secs(5), node.unsubscribe_from_all_zones()).await;
            tokio::time::timeout(Duration::from_secs(5), presence.deregister()).await
        });
    }
    while leaving.join_next().await.is_some() {}
    // Phase 2 fix 2 (docs/phase2-fixes-after-run.md): the lease changes made in the last moment
    // (a mission's release, an expiry) are still waiting in each owner's queue, which the expiry
    // loop empties only every 200 ms. Send them now, so the cloud's record ends where the owner's
    // does; at most 3 s, as a node may be down.
    let mut sending = tokio::task::JoinSet::new();
    for c in &clients {
        for update in c.owner.take_updates() {
            let sender = assignment_sender.clone();
            sending.spawn(async move { sender.push_assignment(update).await });
        }
    }
    let pending = sending.len();
    let _ = tokio::time::timeout(Duration::from_secs(3), async { while sending.join_next().await.is_some() {} }).await;
    if pending > 0 {
        println!("sent {pending} lease update(s) still waiting at exit");
    }
    peer_log.flush();
    lease_log.flush();

    let t = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let summary = format!(
        "ran {:.1} s: {} needs ({} granted by a client owner, {} cloud resources only, {} none available, {} while offline, {} no directory, {} queued too long; cloud unreachable {}), {} faults, {} messages delivered",
        ran.as_secs_f64(),
        t(&totals.needs),
        t(&totals.granted),
        t(&totals.cloud),
        t(&totals.none_available),
        t(&totals.offline),
        t(&totals.no_directory),
        t(&totals.queued_too_long),
        t(&totals.cloud_unreachable),
        t(&totals.faults),
        t(&totals.delivered)
    );
    println!("{summary}");
    let meta = format!(
        "run_id: {run_id}\npc: {}\ncommand: {}\ngit_commit: {}\nstarted_at_ms: {}\nclients: {}\nfirst_id: {}\nseed: {}\nsecs: {}\nowner_share: {}\nneed_every_ms: {}\noffline_every_ms: {}\nkill_share: {}\ndisseminate: {}\nflow: {}\nhop_limit: {}\nfanout: {}\nowner_handler: {}\nregistered: {}\nzone_subscriptions: {}\nneeds: {}\ngranted: {}\nnone_available: {}\nneeds_while_offline: {}\nno_directory: {}\ncloud_only: {}\nqueued_too_long: {}\ncloud_unreachable: {}\nfaults: {}\ndelivered: {}\nran_s: {:.3}\n",
        args.pc,
        std::env::args().collect::<Vec<_>>().join(" "),
        git_commit(),
        unix_ms() - ran.as_millis() as u64,
        args.clients,
        args.first_id,
        args.seed,
        args.secs,
        args.owner_share,
        args.need_every_ms,
        args.offline_every_ms,
        args.kill_share,
        args.disseminate,
        args.flow.name(),
        args.hop_limit,
        args.fanout,
        OWNER_HANDLER,
        t(&totals.registered),
        t(&totals.subscriptions),
        t(&totals.needs),
        t(&totals.granted),
        t(&totals.none_available),
        t(&totals.offline),
        t(&totals.no_directory),
        t(&totals.cloud),
        t(&totals.queued_too_long),
        t(&totals.cloud_unreachable),
        t(&totals.faults),
        t(&totals.delivered),
        ran.as_secs_f64()
    );
    fs::write(run_dir.join(format!("sim-meta-{}.txt", args.pc)), meta)?;
    println!("wrote {}", run_dir.display());
    Ok(())
}

/// Which owner logic the clients run (written to the meta file, so a run says what it measured).
const OWNER_HANDLER: &str = "P1 TempOwner (first come, first served; versioned leases; expiry on the owner's clock) until P2's lease manager replaces it";

/// One simulated client.
#[derive(Clone)]
struct SimClient {
    id: u32,
    zone: Zone,
    node: Arc<PeerNode>,
    presence: Arc<Presence>,
    diss: Arc<Dissemination>,
    owner: Arc<TempOwner>,
    offline: Arc<Offline>,
    checker: Arc<SimChecker>,
    heartbeats: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

// ---- the glue between the pieces, as in P1's crates/client/src/bin/peer.rs ----

/// Answers other clients: owner calls go to the owner (P1's `TempOwner`; FLAG(P2 Laila): your lease
/// manager goes here, and OWNER_HANDLER changes with it), lease pushes to P3's held leases.
/// `Forward` never reaches this: `WithDissemination` sends it to dissemination.
struct SimHandler {
    owner: Arc<TempOwner>,
    offline: OnceLock<Arc<Offline>>,
}

#[tonic::async_trait]
impl PeerHandler for SimHandler {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        self.owner.request(&req, Instant::now())
    }
    async fn renew(&self, req: pb::RenewRequest) -> pb::RenewReply {
        self.owner.renew(&req, Instant::now())
    }
    async fn release(&self, req: pb::ReleaseRequest) -> pb::ReleaseReply {
        self.owner.release(&req, Instant::now())
    }
    async fn on_update(&self, update: pb::Update) {
        if let Some(offline) = self.offline.get() {
            offline.held().on_update(&update);
        }
    }
    async fn forward(&self, _msg: pb::ForwardMessage) {}
}

/// P3's `OwnerInbox`: a NEED_RESOURCE note needs no answer (the requester moved on and will ask
/// again), so only ownership is checked.
struct SimInbox(Arc<TempOwner>);

#[tonic::async_trait]
impl OwnerInbox for SimInbox {
    fn owns(&self, resource_id: u64) -> bool {
        self.0.owns(resource_id)
    }
    async fn need_resource_note(&self, _from: u32, _resource_id: u64) {}
}

/// P3's reconnect check asks each owner about a lease with a Renew of the version this client holds,
/// exactly as P1's `RenewChecker`: GRANTED or REFUSED = the owner still holds it, STALE = gone, no
/// answer = silent. Phase 2 fix 3 (docs/phase2-fixes-after-run.md): the Renew is `check_only`, a
/// read that changes nothing at the owner (before, every check raised the lease's version, and a
/// release racing it was refused as stale). A check that got no answer is resent with the same
/// message_id next time; a granted check's reply (same version, time left) resets the local timer.
struct SimChecker {
    presence: Arc<Presence>,
    node: Arc<PeerNode>,
    asked: Mutex<HashMap<(String, u64), (String, Instant)>>,
    renewed: Mutex<HashMap<String, (pb::Lease, Instant)>>,
}

#[tonic::async_trait]
impl LeaseChecker for SimChecker {
    async fn check(&self, owner: u32, lease_id: &str, version: u64) -> OwnerView {
        let Some(endpoint) = self.presence.endpoint_of(owner).await else { return OwnerView::Silent };
        let key = (lease_id.to_string(), version);
        let (message_id, sent_at) = self.asked.lock().unwrap().entry(key.clone()).or_insert_with(|| (new_message_id(), Instant::now())).clone();
        let req = pb::RenewRequest { message_id, lease_id: lease_id.into(), version, duration_ms: 0, check_only: true }; // fix 3: a read
        let CallResult::Replied(r) = self.node.caller().renew(&endpoint, owner, req).await else {
            return OwnerView::Silent; // the message_id is kept for the next check
        };
        self.asked.lock().unwrap().remove(&key);
        match pb::RenewStatus::try_from(r.status) {
            Ok(pb::RenewStatus::Granted) => {
                if let Some(lease) = r.lease {
                    self.renewed.lock().unwrap().insert(lease_id.to_string(), (lease, sent_at));
                }
                OwnerView::Current { version }
            }
            Ok(pb::RenewStatus::Refused) => OwnerView::Current { version },
            _ => OwnerView::Gone,
        }
    }
}

/// After a reconnect (P1 has registered again and the notes are handled): P3's check of the actions
/// logged offline, then the renewed versions taken over, then the releases made while offline sent.
async fn after_reconnect(c: &SimClient) {
    let report: ReconnectReport = c.offline.after_register(c.checker.clone()).await;
    // A peer that was killed lost its subscriber table, and this client may have been dropped
    // after failed pushes while it was away: subscribe to its zone again (a repeat is harmless).
    subscribe_to_own_zone(c).await;
    let renewed = std::mem::take(&mut *c.checker.renewed.lock().unwrap());
    for (lease, sent_at) in renewed.values() {
        c.offline.held().on_renewed_at(lease, *sent_at);
    }
    for a in &report.releases_to_send {
        if let Some(endpoint) = c.presence.endpoint_of(a.owner).await {
            let version = renewed.get(&a.lease_id).map_or(a.version, |(l, _)| l.version);
            let req = pb::ReleaseRequest { message_id: new_message_id(), lease_id: a.lease_id.clone(), version };
            let _ = c.node.caller().release(&endpoint, a.owner, req).await;
        }
    }
}

/// Subscribes this client to incident updates for its own zone at the other clients registered
/// there (P1's zone Query gives them, P5's `subscribe_to_zones` calls them). Returns how many
/// accepted.
async fn subscribe_to_own_zone(c: &SimClient) -> usize {
    let zone = zone_to_pb(c.zone);
    let query = pb::QueryRequest { zone: Some(zone), online_only: true, ..Default::default() };
    let Ok(found) = c.presence.query(query).await else { return 0 };
    let targets: Vec<(u32, String)> = found.registrations.into_iter().filter(|r| r.client_id != c.id).map(|r| (r.client_id, r.endpoint)).collect();
    if targets.is_empty() {
        return 0;
    }
    c.node.subscribe_to_zones(&[zone], &targets).await.len()
}

/// Every 200 ms: the owner ends the leases whose time is up (its own clock) and pushes EXPIRED.
fn spawn_expiry(owner: Arc<TempOwner>, node: Arc<PeerNode>, sender: Arc<AssignmentSender>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for e in owner.expire(Instant::now()) {
                node.push_update(e.resource_id, &e.lease_id, e.version, pb::UpdateState::Expired).await;
            }
            for update in owner.take_updates() {
                let result = sender.push_assignment(update.clone()).await;
                if result.superseded {
                    continue;
                }
                if result.quorum_reached {
                    eprintln!(
                        "INFO assignment update quorum lease={} v{} acknowledgements={}/3",
                        update.lease_id, update.version, result.successful_acknowledgements
                    );
                } else {
                    eprintln!(
                        "WARN assignment update quorum not reached lease={} v{} acknowledgements={} configured={} distinct={}",
                        update.lease_id,
                        update.version,
                        result.successful_acknowledgements,
                        result.configured_destinations,
                        result.distinct_destinations
                    );
                }
                for failure in &result.failed_destinations {
                    eprintln!(
                        "WARN assignment update lease={} v{} node={} failed: {}",
                        update.lease_id, update.version, failure.address, failure.reason
                    );
                }
                let lease_id = update.lease_id.clone();
                let owner_for_retry = owner.clone();
                cloud_assign::spawn_retries(sender.as_ref().clone(), result, update, move || {
                    owner_for_retry.live(Instant::now()).iter().any(|lease| lease.lease_id == lease_id)
                });
            }
        }
    });
}

/// The dissemination rules for every client of this run: the Contract's defaults, with the hop
/// limit and fan-out from the command line.
fn dissemination_config(args: &Args) -> dissemination::Config {
    dissemination::Config { hop_limit: args.hop_limit, fanout: args.fanout, ..dissemination::Config::default() }
}

#[allow(clippy::too_many_arguments)]
async fn start_client(
    args: &Args,
    cluster: &ClusterConfig,
    nodes: &[(u32, String)],
    id: u32,
    index: u32,
    peer_log: &Arc<PeerLog>,
    diss_log: &Arc<DisseminationLog>,
    offline_csv: &Arc<OfflineCsv>,
    lease_log: &Arc<LeaseLog>,
    totals: &Arc<Totals>,
) -> anyhow::Result<SimClient> {
    let mut rng = Rng::new(args.seed, id, 0);
    let zone = Zone::new(rng.below(5) as u8, rng.below(5) as u8);
    let owner = rng.unit() < args.owner_share;
    let role = if owner { ["hospital", "fire station", "rescue base", "depot"][rng.below(4) as usize] } else { "responder" };
    let port = args.base_port + index as u16;
    let identity = ClientIdentity::new(id, role, zone, format!("{}:{port}", args.host))?;

    let offers: Vec<pb::Offer> = if owner {
        (0..1 + rng.below(2))
            .map(|k| pb::Offer {
                resource_id: u64::from(id) * 100 + k,
                owner: id,
                resource_type: 1 + rng.below(4) as i32, // ambulance .. supply truck
                quantity: 1 + rng.below(3) as u32,
                available: true,
                location: Some(zone_to_pb(zone)),
                lease_ms: 10_000,
            })
            .collect()
    } else {
        Vec::new()
    };

    // The pieces depend on each other (the node's fault switch goes into Presence, Presence
    // answers the node's and dissemination's lookups), so the lookups are filled in after start.
    let resolver = DirectoryResolver::new();
    let peers = Arc::new(ZonePeers::default());
    let (diss, mut delivered) = Dissemination::new(id, dissemination_config(args), peers.clone(), diss_log.clone());
    let owner_side = Arc::new(TempOwner::new(&offers));
    owner_side.set_log(lease_log.clone()); // before the listener opens: no decision goes unlogged
    let sim_handler = Arc::new(SimHandler { owner: owner_side.clone(), offline: OnceLock::new() });
    let handler = Arc::new(WithDissemination::new(sim_handler.clone(), diss.clone()));
    let listen: SocketAddr = format!("0.0.0.0:{port}").parse()?;
    let mut peer_cfg = PeerConfig::from_settings(id, listen, &cluster.peer);
    peer_cfg.advertise_host = Some(args.host.clone());
    let node = PeerNode::start(peer_cfg, handler, resolver.clone(), peer_log.clone())
        .await
        .with_context(|| format!("cannot listen on port {port}"))?;
    diss.attach_node(node.clone(), resolver.clone()); // with zone subscriptions (P5)

    // P3's offline behaviour, with its CSV, before the first Register so its notes are logged.
    let offline = Arc::new(Offline::new(id, OfflineSettings::default(), node.faults().clone(), Arc::new(SimInbox(owner_side.clone()))));
    offline.set_csv(offline_csv.clone());
    let _ = sim_handler.offline.set(offline.clone());
    let addrs: Vec<(u32, &str)> = nodes.iter().map(|(n, a)| (*n, a.as_str())).collect();
    let presence = Presence::new(identity, &addrs, cluster.directory.clone(), node.faults().clone(), offline.clone())?;
    presence.set_log(peer_log.clone());
    presence.set_offers(offers);
    resolver.set(presence.clone());
    peers.0.set(presence.clone()).ok();
    let checker = Arc::new(SimChecker {
        presence: presence.clone(),
        node: node.clone(),
        asked: Mutex::new(HashMap::new()),
        renewed: Mutex::new(HashMap::new()),
    });

    // The application's side of dissemination: count what arrives (nothing else uses it yet).
    let totals = totals.clone();
    tokio::spawn(async move {
        while delivered.recv().await.is_some() {
            totals.delivered.fetch_add(1, Ordering::Relaxed);
        }
    });

    Ok(SimClient { id, zone, node, presence, diss, owner: owner_side, offline, checker, heartbeats: Arc::new(Mutex::new(None)) })
}

/// Dissemination's candidates: the other clients registered in the message's zone (a zone
/// Query, Contract decision 3: "incident summaries to the affected zone").
#[derive(Default)]
struct ZonePeers(OnceLock<Arc<Presence>>);

#[tonic::async_trait]
impl PeerSource for ZonePeers {
    async fn candidates(&self, zone: Option<&pb::Zone>) -> Vec<Peer> {
        let Some(presence) = self.0.get() else { return Vec::new() };
        let query = pb::QueryRequest { zone: zone.copied(), online_only: true, ..Default::default() };
        match presence.query(query).await {
            Ok(found) => found
                .registrations
                .into_iter()
                .filter(|r| r.client_id != presence.client_id())
                .map(|r| Peer { client_id: r.client_id, endpoint: r.endpoint })
                .collect(),
            Err(_) => Vec::new(), // no directory: this message is not passed on (best effort)
        }
    }
}

/// What `workload` needs for `--flow incident` (`incident_log` None = `--flow direct`).
#[derive(Clone)]
struct Serve {
    cloud: ClientMiddleware,
    incident_log: Option<Arc<CsvLog>>,
}

/// One client's needs, at seeded random gaps, until the stop.
#[allow(clippy::too_many_arguments)]
async fn workload(
    c: SimClient,
    seed: u64,
    every_ms: u64,
    disseminate: bool,
    serve: Serve,
    mut stop: watch::Receiver<bool>,
    log: Arc<CsvLog>,
    totals: Arc<Totals>,
) {
    let mut rng = Rng::new(seed, c.id, 1);
    let mut n: u64 = 0;
    loop {
        let gap = Duration::from_millis(rng.exp(every_ms as f64) as u64);
        tokio::select! {
            _ = tokio::time::sleep(gap) => {}
            _ = stop.wait_for(|s| *s) => return,
        }
        n += 1;
        // The same draws in both flows, so a seed gives the same needs.
        let resource_type = 1 + rng.below(4) as i32;
        let urgency = 1 + rng.below(10) as u32;
        let local_id = u64::from(c.id) * 1_000_000 + n;
        totals.needs.fetch_add(1, Ordering::Relaxed);

        if disseminate {
            let payload = format!(
                "{{\"incident_id\":{local_id},\"category\":\"{}\",\"severity\":{urgency},\"zone\":{{\"x\":{},\"y\":{}}}}}",
                category(resource_type),
                c.zone.x,
                c.zone.y
            );
            c.diss.originate(pb::ForwardKind::IncidentSummary, zone_to_pb(c.zone), payload.into_bytes()).await;
        }

        match &serve.incident_log {
            Some(incident_log) => {
                let what = Reported { category: domain_category(resource_type), severity: urgency as u8, zone: c.zone };
                serve_incident(&c, &serve.cloud, incident_log, what, resource_type, &log, &totals).await;
            }
            None => serve_direct(&c, local_id, resource_type, urgency, &log, &totals).await,
        }
    }
}

/// `--flow direct`: P1's `acquire` searches the directory and asks the owners, best first.
async fn serve_direct(c: &SimClient, incident_id: u64, resource_type: i32, urgency: u32, log: &CsvLog, totals: &Totals) {
    let need = Need {
        resource_type: pb::ResourceType::try_from(resource_type).unwrap_or(pb::ResourceType::Ambulance),
        quantity: 1,
        urgency,
        duration_ms: 10_000,
        zone: c.zone,
        incident_id: Some(incident_id),
    };
    let started = Instant::now();
    let got = acquire(&c.presence, c.node.caller(), &need).await;
    let took = started.elapsed().as_micros();
    let outcome = acquired_outcome(&got);
    let (owner, tried) = match &got {
        Acquired::Granted { candidate, tried, .. } => (candidate.owner, tried.as_slice()),
        Acquired::NoneAvailable { tried } | Acquired::Offline { tried } => (0, tried.as_slice()),
        Acquired::NoDirectory(_) => (0, &[][..]),
    };
    count(totals, outcome);
    let silent = tried.iter().filter(|a| a.answer == Answer::Silent).count();
    let busy = tried.iter().filter(|a| matches!(a.answer, Answer::Busy { .. })).count();
    log.write(&format!(
        "{},{incident_id},{},{urgency},{outcome},{owner},{},{silent},{busy},{took}",
        c.id,
        resource_name(resource_type),
        tried.len()
    ));
    if let Acquired::Granted { candidate, lease, .. } = got {
        let mission = mission_length(&lease);
        let c = c.clone();
        tokio::spawn(async move { fly_mission(&c, candidate.owner, &candidate.endpoint, lease, mission).await });
    }
}

/// `--flow incident` (#102): P1's workflow (#101). Submit the incident; for each responder of the
/// plan, ask the recommended owner (a client) directly, or fall back to a search if it refuses;
/// a responder the cloud owns (owner 0) is the cloud's. After the missions, resolve the incident
/// so the cloud frees its resources and the planner stops counting it.
#[allow(clippy::too_many_arguments)]
async fn serve_incident(
    c: &SimClient,
    cloud: &ClientMiddleware,
    incident_log: &CsvLog,
    what: Reported,
    resource_type: i32,
    log: &CsvLog,
    totals: &Totals,
) {
    let started = Instant::now();
    let report = run_incident(cloud, &c.presence, c.node.caller(), what, WorkflowSettings::default()).await;
    let took = started.elapsed().as_micros();
    write_incident_rows(incident_log, c.id, what, &report);

    // One sim row per need, as in --flow direct: the first client owner that granted, else why not.
    let granted: Vec<_> = report
        .responders
        .iter()
        .filter_map(|r| match &r.acquired {
            Some(Acquired::Granted { candidate, lease, .. }) => Some((candidate.clone(), lease.clone())),
            _ => None,
        })
        .collect();
    let outcome = match (&report.via, granted.first()) {
        (_, Some(_)) => "granted",
        (Via::Offline, None) => "offline",
        (Via::QueuedTooLong, None) => "queued_too_long",
        (_, None) => report
            .responders
            .iter()
            .find_map(|r| r.acquired.as_ref().map(acquired_outcome))
            .unwrap_or(if report.responders.is_empty() { "no_plan" } else { "cloud" }),
    };
    match report.via {
        Via::QueuedTooLong => totals.queued_too_long.fetch_add(1, Ordering::Relaxed),
        Via::CloudUnreachable(_) => totals.cloud_unreachable.fetch_add(1, Ordering::Relaxed),
        Via::Cloud | Via::Offline => 0,
    };
    count(totals, outcome);
    let tried: Vec<_> = report
        .responders
        .iter()
        .flat_map(|r| match &r.acquired {
            Some(Acquired::Granted { tried, .. } | Acquired::NoneAvailable { tried } | Acquired::Offline { tried }) => tried.as_slice(),
            _ => &[],
        })
        .collect();
    let silent = tried.iter().filter(|a| a.answer == Answer::Silent).count();
    let busy = tried.iter().filter(|a| matches!(a.answer, Answer::Busy { .. })).count();
    let owner = granted.first().map_or(0, |(cand, _)| cand.owner);
    log.write(&format!(
        "{},{},{},{},{outcome},{owner},{},{silent},{busy},{took}",
        c.id,
        report.incident_id,
        resource_name(resource_type),
        what.severity,
        tried.len()
    ));

    if matches!(report.via, Via::Offline | Via::CloudUnreachable(_)) && granted.is_empty() {
        return; // nothing open in the cloud, nothing held
    }
    // The missions (one per granted client resource), then the resolve. A queued-too-long
    // incident is resolved at once (nobody needs it any more), as P1's peer program does.
    let c = c.clone();
    let cloud = cloud.clone();
    let in_cloud = !matches!(report.via, Via::CloudUnreachable(_));
    let incident_id = report.incident_id;
    let hold_cloud = report.via == Via::Cloud && !report.responders.is_empty();
    let ttl_leases: Vec<(u32, String, String)> = granted
        .iter()
        .map(|(candidate, lease)| (candidate.owner, candidate.endpoint.clone(), lease.lease_id.clone()))
        .collect();
    spawn_incident_expiry(c.clone(), report.expires_at, ttl_leases);
    tokio::spawn(async move {
        let mut missions = tokio::task::JoinSet::new();
        for (candidate, lease) in granted {
            let mission = mission_length(&lease);
            let c = c.clone();
            missions.spawn(async move { fly_mission(&c, candidate.owner, &candidate.endpoint, lease, mission).await });
        }
        if hold_cloud && missions.is_empty() {
            // Cloud resources only: hold them as long as a client mission would last.
            tokio::time::sleep(Duration::from_millis(MISSION_MS)).await;
        }
        while missions.join_next().await.is_some() {}
        if in_cloud {
            // A disconnected client cannot reach the cloud either: wait (up to 30 s) until it is back.
            for _ in 0..30 {
                if !c.node.faults().is_disconnected() {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            if !c.node.faults().is_disconnected() {
                cloud.resolve(incident_id).await;
            }
        }
    });
}

fn spawn_incident_expiry(c: SimClient, expires_at: Instant, leases: Vec<(u32, String, String)>) {
    if leases.is_empty() {
        return;
    }
    tokio::spawn(async move {
        tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)).await;
        for (owner, endpoint, lease_id) in leases {
            if c.offline.prepare_incident_release(&lease_id).is_none() {
                continue;
            }
            let Some(copy) = c.offline.expire_incident_lease(&lease_id) else { continue };
            if c.node.faults().is_disconnected() {
                continue;
            }
            let request = pb::ReleaseRequest { message_id: new_message_id(), lease_id, version: copy.version };
            if matches!(c.node.caller().release(&endpoint, owner, request).await, CallResult::Replied(_)) {
                c.offline.complete_incident_release(&copy.lease_id);
            }
        }
    });
}

/// A client mission lasts 80% of the lease (at most 8 s).
const MISSION_MS: u64 = 8_000;

fn mission_length(lease: &pb::Lease) -> Duration {
    Duration::from_millis(lease.duration_ms.min(10_000)).mul_f64(0.8)
}

/// The mission: P3 keeps the held copy and its local timer; the resource is used halfway (logged
/// as speculative if the client is offline then) and given back before the lease ends (a release
/// made offline is sent after the reconnect check).
async fn fly_mission(c: &SimClient, owner: u32, endpoint: &str, lease: pb::Lease, mission: Duration) {
    c.offline.held().on_grant(owner, &lease);
    tokio::time::sleep(mission / 2).await;
    let _ = c.offline.use_lease(&lease.lease_id, "on mission"); // refused after the local timer: fine
    tokio::time::sleep(mission / 2).await;
    if let Some(held) = c.offline.stop_using(&lease.lease_id)
        && !c.node.faults().is_disconnected()
    {
        let release = pb::ReleaseRequest { message_id: new_message_id(), lease_id: held.lease_id, version: held.version };
        c.node.caller().release(endpoint, owner, release).await;
    }
}

fn acquired_outcome(got: &Acquired) -> &'static str {
    match got {
        Acquired::Granted { .. } => "granted",
        Acquired::NoneAvailable { .. } => "none_available",
        Acquired::Offline { .. } => "offline",
        Acquired::NoDirectory(_) => "no_directory",
    }
}

fn count(totals: &Totals, outcome: &str) {
    match outcome {
        "granted" => &totals.granted,
        "none_available" => &totals.none_available,
        "offline" => &totals.offline,
        "no_directory" => &totals.no_directory,
        "cloud" => &totals.cloud,
        _ => return, // queued_too_long / no_plan: counted by the via totals
    }
    .fetch_add(1, Ordering::Relaxed);
}

/// P1's incidents log (crates/client/src/bin/peer.rs `write_log`): one row per responder, or one
/// row with slot 0 when the incident got no responders. The same columns, so phase2 reads both.
fn write_incident_rows(log: &CsvLog, me: u32, what: Reported, report: &IncidentReport) {
    let via = match report.via {
        Via::Cloud => "cloud",
        Via::CloudUnreachable(_) => "peers_only",
        Via::QueuedTooLong => "queued_too_long",
        Via::Offline => "offline",
    };
    let head = format!(
        "{me},{},{},{:?},{},{via},{},{}",
        report.incident_id, report.request_id, what.category, what.severity, report.plan_us, report.queued_ms
    );
    if report.responders.is_empty() {
        log.write(&format!("{head},0,,,no_plan,,,false,0"));
    }
    for (slot, r) in report.responders.iter().enumerate() {
        let (rec_owner, rec_id) = r.recommended.map_or((String::new(), String::new()), |(o, id)| (o.to_string(), id.to_string()));
        let outcome = r.acquired.as_ref().map_or("cloud", acquired_outcome);
        let (got_owner, got_id) = r.granted().map_or((String::new(), String::new()), |(o, id)| (o.to_string(), id.to_string()));
        log.write(&format!("{head},{},{rec_owner},{rec_id},{outcome},{got_owner},{got_id},{},{}", slot + 1, r.used_fallback(), r.took_us));
    }
}

/// One client's faults, at seeded random gaps: a disconnect or a kill for 2 to 20 s, then back.
/// P1's reconnect watch registers it again (new epoch, notes first) once it is back.
async fn churn(
    c: SimClient,
    seed: u64,
    every_ms: u64,
    kill_share: f64,
    mut stop: watch::Receiver<bool>,
    log: Arc<CsvLog>,
    totals: Arc<Totals>,
) {
    let mut rng = Rng::new(seed, c.id, 2);
    loop {
        let gap = Duration::from_millis(rng.exp(every_ms as f64) as u64);
        tokio::select! {
            _ = tokio::time::sleep(gap) => {}
            _ = stop.wait_for(|s| *s) => return,
        }
        let down = Duration::from_millis(2_000 + rng.below(18_001));
        let kill = rng.unit() < kill_share;
        totals.faults.fetch_add(1, Ordering::Relaxed);
        let ms = down.as_millis();
        if kill {
            log.write(&format!("{},KILL,{ms}", c.id));
            c.node.kill().await;
        } else {
            log.write(&format!("{},DISCONNECT,{ms}", c.id));
            c.node.disconnect();
        }
        tokio::select! {
            _ = tokio::time::sleep(down) => {}
            _ = stop.wait_for(|s| *s) => {}
        }
        if kill {
            if let Err(e) = c.node.rejoin().await {
                eprintln!("client {}: rejoin failed: {e}", c.id);
            }
            log.write(&format!("{},REJOIN,{ms}", c.id));
        } else {
            c.node.reconnect();
            log.write(&format!("{},RECONNECT,{ms}", c.id));
        }
        if *stop.borrow() {
            return;
        }
    }
}

const SIM_HEADER: &str = "run_id,client_id,incident_id,resource_type,urgency,outcome,owner,tried,silent,busy,latency_us,wall_ts_us";
const INCIDENT_HEADER: &str = "run_id,client_id,incident_id,request_id,category,severity,via,plan_us,queued_ms,slot,recommended_owner,recommended_resource,outcome,granted_owner,granted_resource,fallback,plan_to_done_us,wall_ts_us";
const CLIENTS_HEADER: &str = "run_id,client_id,zone_x,zone_y,wall_ts_us";
const FAULT_HEADER: &str = "run_id,client_id,event,duration_ms,wall_ts_us";

/// A small CSV log shared by every client in the process: `run_id` first, `wall_ts_us` last.
struct CsvLog {
    run_id: String,
    out: Mutex<BufWriter<File>>,
}

impl CsvLog {
    fn open(path: &Path, run_id: &str, header: &str) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let empty = file.metadata()?.len() == 0;
        let mut out = BufWriter::new(file);
        if empty {
            writeln!(out, "{header}")?;
        }
        out.flush()?;
        Ok(CsvLog { run_id: run_id.to_string(), out: Mutex::new(out) })
    }

    /// Writes `run_id,<middle>,wall_ts_us` and flushes (a crash loses at most this row).
    fn write(&self, middle: &str) {
        let mut out = self.out.lock().unwrap();
        if let Err(e) = writeln!(out, "{},{middle},{}", self.run_id, unix_us()).and_then(|()| out.flush()) {
            eprintln!("simulator log: {e}");
        }
    }
}

/// Seeded random numbers: SplitMix64 over (seed, client, stream), so a client's draws do not
/// depend on the other clients or on timing.
struct Rng(u64);

impl Rng {
    fn new(seed: u64, client: u32, stream: u64) -> Self {
        Rng(seed ^ (u64::from(client) << 20) ^ (stream << 52) ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// 0 <= x < 1.
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// 0 <= x < n.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// An exponential gap with this mean: arrivals at random, like real requests.
    fn exp(&mut self, mean: f64) -> f64 {
        -mean * (1.0 - self.unit()).ln()
    }
}

fn resource_name(t: i32) -> &'static str {
    match t {
        1 => "ambulance",
        2 => "fire_truck",
        3 => "rescue_team",
        _ => "supply_truck",
    }
}

fn category(t: i32) -> &'static str {
    match t {
        1 => "MEDICAL",
        2 => "FIRE",
        3 => "RESCUE",
        _ => "SUPPLY",
    }
}

/// The incident category for a drawn resource type (1 ambulance .. 4 supply truck).
fn domain_category(t: i32) -> Category {
    match t {
        1 => Category::Medical,
        2 => Category::Fire,
        3 => Category::Rescue,
        _ => Category::Supply,
    }
}

fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn unix_us() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0)
}

/// Asked in the folder of the simulator program itself (inside the repo's `target/`), not the
/// folder the run was started from, so a run started anywhere is still labelled with its version (#81).
fn git_commit() -> String {
    let here = std::env::current_exe().ok().and_then(|p| p.parent().map(Path::to_path_buf)).unwrap_or_else(|| PathBuf::from("."));
    std::process::Command::new("git")
        .args(["describe", "--always", "--dirty"])
        .current_dir(here)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".into())
}

#[cfg(test)]
mod tests {
    use super::Rng;

    #[test]
    fn the_same_seed_gives_the_same_draws() {
        let (mut a, mut b) = (Rng::new(7, 10_001, 1), Rng::new(7, 10_001, 1));
        assert!((0..100).all(|_| a.next() == b.next()));
    }

    #[test]
    fn clients_and_streams_get_different_draws() {
        let first = |client, stream| Rng::new(7, client, stream).next();
        assert_ne!(first(10_001, 1), first(10_002, 1));
        assert_ne!(first(10_001, 1), first(10_001, 2));
    }

    #[test]
    fn draws_stay_in_range_and_gaps_have_about_the_right_mean() {
        let mut r = Rng::new(1, 10_000, 0);
        assert!((0..1000).all(|_| r.below(5) < 5));
        let mean = (0..20_000).map(|_| r.exp(1000.0)).sum::<f64>() / 20_000.0;
        assert!((900.0..1100.0).contains(&mean), "mean gap {mean}");
    }

    #[test]
    fn hop_limit_and_fanout_come_from_the_command_line() {
        use clap::Parser;
        let parse = |extra: &[&str]| super::Args::try_parse_from([&["simulator"][..], extra].concat());
        let cfg = super::dissemination_config(&parse(&[]).unwrap());
        assert_eq!((cfg.hop_limit, cfg.fanout), (3, 3), "the Contract's defaults");
        for h in [2, 3, 4] {
            let cfg = super::dissemination_config(&parse(&["--hop-limit", &h.to_string()]).unwrap());
            assert_eq!(cfg.hop_limit, h);
            assert_eq!(cfg.seen_ttl_ms, client::dissemination::Config::default().seen_ttl_ms);
        }
        assert_eq!(super::dissemination_config(&parse(&["--fanout", "2"]).unwrap()).fanout, 2);
        assert!(parse(&["--hop-limit", "0"]).is_err(), "0 hops would never send");
    }
}
