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
//!    1-10). P1's `acquire` finds the owners and asks them directly, best first. The incident is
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
//!   client-faults-<pc>.csv  every fault the simulator applied
//!   offline-<pc>.csv        P3's offline log: notes, actions while offline, reconnect verdicts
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
use client::dissemination::{self, Dissemination, DisseminationLog, Peer, PeerSource, WithDissemination};
use client::offline::{LeaseChecker, Offline, OfflineCsv, OfflineSettings, OwnerInbox, OwnerView, ReconnectReport};
use client::owner::TempOwner;
use client::peer::{CallResult, PeerConfig, PeerHandler, PeerLog, PeerNode, new_message_id};
use client::presence::{DirectoryResolver, Presence};
use common::config::{ClientIdentity, ClusterConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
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
    let run_id = args.run_id.clone().unwrap_or_else(|| format!("sim-{}", unix_ms() / 1000));
    let run_dir = args.out.join(&run_id);
    let logs = run_dir.join("logs");
    fs::create_dir_all(&logs)?;

    let peer_log = Arc::new(PeerLog::open(logs.join(format!("peer-calls-{}.csv", args.pc)), &run_id)?);
    let diss_log = Arc::new(DisseminationLog::open(logs.join(format!("dissemination-{}.csv", args.pc)), &run_id)?);
    let sim_log = Arc::new(CsvLog::open(&logs.join(format!("sim-{}.csv", args.pc)), &run_id, SIM_HEADER)?);
    let fault_log = Arc::new(CsvLog::open(&logs.join(format!("client-faults-{}.csv", args.pc)), &run_id, FAULT_HEADER)?);
    let offline_csv = Arc::new(OfflineCsv::open(logs.join(format!("offline-{}.csv", args.pc)), &run_id)?); // P3's, shared by every client
    let totals = Arc::new(Totals::default());
    let (stop_tx, stop_rx) = watch::channel(false);

    println!(
        "{} clients ({}..={}) on {}:{}..; {} nodes; {} s; seed {}; run {run_id}",
        args.clients,
        args.first_id,
        args.first_id + args.clients - 1,
        args.host,
        args.base_port,
        nodes.len(),
        args.secs,
        args.seed
    );

    // 1. Start every client: listener, then registration. All at once; each registers on its own.
    let mut clients = Vec::new();
    for i in 0..args.clients {
        let id = args.first_id + i;
        let c = start_client(&args, &cluster, &nodes, id, i, &peer_log, &diss_log, &offline_csv, &totals)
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
        spawn_expiry(c.owner.clone(), c.node.clone());
        tasks.spawn(workload(c.clone(), args.seed, args.need_every_ms, args.disseminate, stop_rx.clone(), sim_log.clone(), totals.clone()));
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
    peer_log.flush();

    let t = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let summary = format!(
        "ran {:.1} s: {} needs ({} granted, {} none available, {} while offline, {} no directory), {} faults, {} messages delivered",
        ran.as_secs_f64(),
        t(&totals.needs),
        t(&totals.granted),
        t(&totals.none_available),
        t(&totals.offline),
        t(&totals.no_directory),
        t(&totals.faults),
        t(&totals.delivered)
    );
    println!("{summary}");
    let meta = format!(
        "run_id: {run_id}\npc: {}\ncommand: {}\ngit_commit: {}\nstarted_at_ms: {}\nclients: {}\nfirst_id: {}\nseed: {}\nsecs: {}\nowner_share: {}\nneed_every_ms: {}\noffline_every_ms: {}\nkill_share: {}\ndisseminate: {}\nhop_limit: {}\nfanout: {}\nowner_handler: {}\nregistered: {}\nzone_subscriptions: {}\nneeds: {}\ngranted: {}\nnone_available: {}\nneeds_while_offline: {}\nno_directory: {}\nfaults: {}\ndelivered: {}\nran_s: {:.3}\n",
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
    async fn incoming_request(&self, _req: pb::ResourceRequest) {}
}

/// P3's reconnect check asks each owner about a lease with a Renew of the version this client holds
/// (the Contract has no read-only call), exactly as P1's `RenewChecker`: GRANTED or REFUSED = the
/// owner still holds it, STALE = gone, no answer = silent. A Renew that got no answer is resent with
/// the same message_id next time, and a granted renewal's new version is applied after the check.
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
        let req = pb::RenewRequest { message_id, lease_id: lease_id.into(), version, duration_ms: 1 };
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
fn spawn_expiry(owner: Arc<TempOwner>, node: Arc<PeerNode>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for e in owner.expire(Instant::now()) {
                node.push_update(e.resource_id, &e.lease_id, e.version, pb::UpdateState::Expired).await;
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

/// One client's needs, at seeded random gaps, until the stop.
async fn workload(
    c: SimClient,
    seed: u64,
    every_ms: u64,
    disseminate: bool,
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
        let resource_type = 1 + rng.below(4) as i32;
        let urgency = 1 + rng.below(10) as u32;
        let incident_id = u64::from(c.id) * 1_000_000 + n;
        let need = Need {
            resource_type: pb::ResourceType::try_from(resource_type).unwrap_or(pb::ResourceType::Ambulance),
            quantity: 1,
            urgency,
            duration_ms: 10_000,
            zone: c.zone,
            incident_id: Some(incident_id),
        };
        totals.needs.fetch_add(1, Ordering::Relaxed);

        if disseminate {
            let payload = format!(
                "{{\"incident_id\":{incident_id},\"category\":\"{}\",\"severity\":{urgency},\"zone\":{{\"x\":{},\"y\":{}}}}}",
                category(resource_type),
                c.zone.x,
                c.zone.y
            );
            c.diss.originate(pb::ForwardKind::IncidentSummary, zone_to_pb(c.zone), payload.into_bytes()).await;
        }

        let started = Instant::now();
        let got = acquire(&c.presence, c.node.caller(), &need).await;
        let took = started.elapsed().as_micros();
        let (outcome, owner, tried) = match &got {
            Acquired::Granted { candidate, tried, .. } => ("granted", candidate.owner, tried.as_slice()),
            Acquired::NoneAvailable { tried } => ("none_available", 0, tried.as_slice()),
            Acquired::Offline { tried } => ("offline", 0, tried.as_slice()),
            Acquired::NoDirectory(_) => ("no_directory", 0, &[][..]),
        };
        match outcome {
            "granted" => &totals.granted,
            "none_available" => &totals.none_available,
            "offline" => &totals.offline,
            _ => &totals.no_directory,
        }
        .fetch_add(1, Ordering::Relaxed);
        let silent = tried.iter().filter(|a| a.answer == Answer::Silent).count();
        let busy = tried.iter().filter(|a| matches!(a.answer, Answer::Busy { .. })).count();
        log.write(&format!(
            "{},{incident_id},{},{urgency},{outcome},{owner},{},{silent},{busy},{took}",
            c.id,
            resource_name(resource_type),
            tried.len()
        ));

        // The mission: P3 keeps the held copy and its local timer; the resource is used halfway
        // (logged as speculative if the client is offline then) and given back before the lease
        // ends (a release made offline is sent after the reconnect check).
        if let Acquired::Granted { candidate, lease, .. } = got {
            c.offline.held().on_grant(candidate.owner, &lease);
            let mission = Duration::from_millis(lease.duration_ms.min(need.duration_ms)).mul_f64(0.8);
            let c = c.clone();
            tokio::spawn(async move {
                tokio::time::sleep(mission / 2).await;
                let _ = c.offline.use_lease(&lease.lease_id, "on mission"); // refused after the local timer: fine
                tokio::time::sleep(mission / 2).await;
                if let Some(held) = c.offline.stop_using(&lease.lease_id)
                    && !c.node.faults().is_disconnected()
                {
                    let release = pb::ReleaseRequest { message_id: new_message_id(), lease_id: held.lease_id, version: held.version };
                    c.node.caller().release(&candidate.endpoint, candidate.owner, release).await;
                }
            });
        }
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
