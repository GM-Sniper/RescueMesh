//! The Phase 2 client program (owner: P1): one client of the system, with every Phase 2 piece
//! running. Start one per client:
//!
//!   cargo run -p client --bin peer -- --me config/clients/hospital.toml
//!   cargo run -p client --bin peer -- --me config/clients/hospital.toml --cluster config/nodes.lab.toml
//!
//! At start: open the peer listener (P5), then recover leases in the background. Until recovery
//! succeeds the owner refuses new grants. Register with the client's zone, endpoint and offers (notes first,
//! handled by P3's `Offline`), start the 10 s heartbeats, and
//! watch for reconnects (register again with a new epoch, then P3's check of what was done
//! offline). Requests from other clients are answered by `owner::TempOwner` until P2's lease
//! manager replaces it behind the same calls.
//!
//! Zone subscriptions (spec: "a peer can subscribe to incident updates for one or more zones";
//! Contract, "Zone subscriptions and incident updates"): after registering, the client asks the
//! directory who else is registered in its zone and subscribes at each of them (P5's
//! `SubscribeZones`). Every 30 s it subscribes again at everyone there (newcomers, and clients that
//! restarted and lost their subscriber table). A zone move moves the
//! subscription; a reconnect renews it; `quit` ends it. `incident <text>` starts an incident
//! summary with P6's dissemination: to this client's own subscribers (none: up to fan-out clients
//! of the zone), and every client that receives one passes it on
//! under the hop limit and fan-out (P6's dissemination), so it also reaches clients the owner
//! does not know.
//!
//! Then it reads one command per line (typed, or piped in by a script) and prints one result
//! line per command. Lines starting with `EVENT` happen on their own (a note, a lease that
//! ended, a reconnect). Commands:
//!
//! | Command | What it does |
//! |---|---|
//! | `need <type> [qty] [urgency] [ms]` | find owners (candidate order), ask one at a time, keep the lease |
//! | `use [lease]` | act on a held resource (refused once its local timer ended; logged while offline) |
//! | `renew [lease]` / `release [lease]` | with the version check |
//! | `revoke [lease]` | as owner: take a lent resource back (REVOKED push + RETURN_RESOURCE note) |
//! | `query [type]` | who is online, optionally offering `type` |
//! | `incident <medical\|fire\|rescue\|supply> <severity>` | the spec's workflow: the cloud plans, each recommended owner is asked directly (fallback if refused or silent), then the zone is told |
//! | `resolve [incident_id]` | release that incident's leases and close it in the cloud |
//! | `incident <text>` | any other text: push an incident summary to this zone's subscribers (they pass it on) |
//! | `move <x> <y>` | zone move: new epoch, registered at once |
//! | `disconnect [secs]` / `reconnect` | cut this client off from the cloud and its peers |
//! | `status` | epoch, zone, held and lent leases, offline log |
//! | `quit` | Deregister, then exit |
//!
//! `[lease]` is a lease ID or its first characters; empty = the only one.
//! Types: ambulance, fire_truck, rescue_team, supply_truck.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use client::acquire::{Acquired, Answer, Attempt, Need, acquire};
use client::cloud_assign;
use client::dissemination::{self, Dissemination, DisseminationLog, Peer, PeerSource, WithDissemination};
use client::offline::{
    LeaseChecker, NotUsable, Offline, OfflineCsv, OfflineSettings, OwnerInbox, OwnerView, ReconnectReport,
    return_note,
};
use client::owner::TempOwner;
use client::workflow::{self, IncidentReport, Reported, Via, WorkflowSettings, run_incident};
use client::ClientMiddleware;
use client::peer::{CallResult, PeerConfig, PeerHandler, PeerLog, PeerNode, new_message_id, zone_key};
use client::presence::{DirectoryResolver, NoteHandler, Presence};
use common::config::{ClusterConfig, OfferConfig, load_client_file};
use common::domain::{Category, Zone};
use common::pb;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::RwLock;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let me_path = arg("--me").ok_or("usage: peer --me <client file> [--cluster <nodes file>] [--log-dir <dir>] [--run-id <id>]")?;
    let cluster = ClusterConfig::load(arg("--cluster").unwrap_or_else(|| "config/nodes.toml".into()))?;
    let (identity, offer_cfgs) = load_client_file(&me_path)?;
    let me = identity.client_id;
    let log_dir = arg("--log-dir").unwrap_or_else(|| "logs".into());
    let run_id = arg("--run-id").unwrap_or_else(|| "peer".into());

    // The call log: one row per peer call and per directory call (direction `cloud`).
    let log = Arc::new(PeerLog::open(format!("{log_dir}/peer-{me}.csv"), &run_id)?);

    let offers: Vec<pb::Offer> = offer_cfgs.iter().map(|o| offer(me, identity.zone, o)).collect();
    let owner = Arc::new(TempOwner::new(&offers));
    // Every owner decision, as the simulator logs it (client::lease_log).
    owner.set_log(Arc::new(client::lease_log::LeaseLog::open(format!("{log_dir}/leases-{me}.csv"), &run_id)?));
    owner.set_recovery_ready(false);
    let cloud: Vec<String> = cluster.nodes.iter().map(|n| n.addr.clone()).collect();
    let assignment_sender = cloud_assign::AssignmentSender::new(&cloud)?;

    // Owner side and the peer handler that answers other clients.
    let handler = Arc::new(Handler { owner: owner.clone(), offline: OnceLock::new() });
    // P6's dissemination answers `Forward` (incident summaries), passing each new one on under
    // the hop limit and fan-out to clients in its zone; every other call goes to `handler`.
    let diss_log = Arc::new(DisseminationLog::open(format!("{log_dir}/dissemination-{me}.csv"), &run_id)?);
    let zone_peers = Arc::new(ZonePeers { me, presence: OnceLock::new() });
    let (diss, mut delivered) = Dissemination::new(me, dissemination::Config::default(), zone_peers.clone(), diss_log);
    let node_handler: Arc<dyn PeerHandler> = Arc::new(WithDissemination::new(handler.clone(), diss.clone()));
    let resolver = DirectoryResolver::new();
    let listen = identity.listen_addr.parse()?;
    let node = PeerNode::start(PeerConfig::from_settings(me, listen, &cluster.peer), node_handler, resolver.clone(), log.clone()).await?;
    diss.attach_node(node.clone(), resolver.clone()); // with zone subscriptions: `incident` reaches every subscriber
    let faults = node.faults().clone();
    spawn_recovery(owner.clone(), cloud, me);

    // P3's offline behaviour: what notes mean, held leases, offline log, reconnect check.
    let offline = Arc::new(Offline::new(me, OfflineSettings::default(), faults.clone(), Arc::new(Inbox(owner.clone()))));
    let _ = handler.offline.set(offline.clone());
    // P3's offline CSV (actions taken while disconnected, notes, the reconnect check's verdicts
    // with their labels), next to the peer-call log; before the first Register, so its notes count.
    offline.set_csv(Arc::new(OfflineCsv::open(format!("{log_dir}/offline-{me}.csv"), &run_id)?));

    // P1's presence: the directory on the three nodes.
    let nodes: Vec<(u32, &str)> = cluster.nodes.iter().map(|n| (n.id, n.addr.as_str())).collect();
    let notes: Arc<dyn NoteHandler> = Arc::new(PrintNotes(offline.clone()));
    let presence = Presence::new(identity.clone(), &nodes, cluster.directory.clone(), faults.clone(), notes)?;
    presence.set_log(log.clone());
    presence.set_offers(offers.clone());
    resolver.set(presence.clone());
    let _ = zone_peers.presence.set(presence.clone());
    tokio::spawn(async move {
        while let Some(m) = delivered.recv().await {
            let z = m.zone_scope.unwrap_or_default();
            println!(
                "EVENT INCIDENT_SUMMARY from={} zone=({},{}) hops_left={} text={:?}",
                m.origin,
                z.x,
                z.y,
                m.hops_left,
                String::from_utf8_lossy(&m.payload)
            );
        }
    });
    let checker = Arc::new(RenewChecker {
        presence: presence.clone(),
        node: node.clone(),
        asked: Mutex::new(HashMap::new()),
        renewed: Mutex::new(HashMap::new()),
    });
    let gate = Arc::new(RwLock::new(())); // a reconnect's notes-then-check runs before any command
    let presence_tasks_started = Arc::new(OnceLock::new());

    // Registration may retry indefinitely while the cloud is down; keep the listener and
    // command loop available while it runs.
    {
        let (presence, node, started) = (presence.clone(), node.clone(), presence_tasks_started.clone());
        tokio::spawn(async move {
            match presence.register_until_ok().await {
                Ok(done) => println!(
                    "READY client={me} epoch={} endpoint={} answered_by=node{} notes={}",
                    done.epoch,
                    node.endpoint(),
                    done.answered_by,
                    done.notes.len()
                ),
                Err(e) => {
                    println!("ERR register: {e}");
                    return;
                }
            }
            if started.set(()).is_ok() {
                presence.spawn_heartbeats();
                spawn_zone_refresh(presence.clone(), node.clone());
            }
            subscribe_in_zone(&presence, &node, true).await;
        });
    }
    {
        let (offline, checker, gate, node, presence, started) = (
            offline.clone(),
            checker.clone(),
            gate.clone(),
            node.clone(),
            presence.clone(),
            presence_tasks_started.clone(),
        );
        presence.clone().spawn_reconnect_watch(move |done| {
            if started.set(()).is_ok() {
                presence.spawn_heartbeats();
                spawn_zone_refresh(presence.clone(), node.clone());
            }
            let (offline, checker, gate, node, presence) = (offline.clone(), checker.clone(), gate.clone(), node.clone(), presence.clone());
            tokio::spawn(async move {
                let _hold = gate.write().await;
                println!("EVENT RECONNECTED epoch={} notes={}", done.epoch, done.notes.len());
                let report = offline.after_register(checker.clone()).await;
                print_report(&report);
                // The check renewed the leases it asked about: take the new versions over now
                // (not during the check, where P3's STALE rule compares the version asked).
                let renewed = checker.take_renewed();
                for (lease, sent_at) in renewed.values() {
                    offline.held().on_renewed_at(lease, *sent_at);
                }
                send_releases(&presence, &node, &report, &renewed).await;
                // While offline, the clients we subscribed at may have dropped us (2 failed
                // pushes): subscribe again at everyone in the zone.
                subscribe_in_zone(&presence, &node, true).await;
            });
        });
    }
    spawn_expiry(owner.clone(), node.clone(), assignment_sender);

    // A PENDING_UPDATE note's incident update goes to dissemination, as if forwarded (#80).
    offline.set_update_sink(diss.clone());

    // #101: the cloud, for `incident` and `resolve`; which leases belong to which incident.
    let mut incidents = Incidents {
        cloud: ClientMiddleware::for_nodes(&nodes, workflow::submit_policy())?,
        log: format!("{log_dir}/incidents-{me}.csv"),
        run_id: run_id.clone(),
        open: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        gate: gate.clone(),
    };

    // Commands, one per line.
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let words: Vec<&str> = line.split_whitespace().collect();
        let Some((&cmd, rest)) = words.split_first() else { continue };
        let _hold = gate.read().await;
        let out = match cmd {
            "need" => need(&presence, &node, &offline, rest).await,
            "use" => use_lease(&offline, rest),
            "renew" => renew(&presence, &node, &offline, rest).await,
            "release" => release(&presence, &node, &offline, rest).await,
            "revoke" => revoke(&presence, &node, &owner, rest).await,
            "query" => query(&presence, rest).await,
            "incident" => match reported(rest, presence.zone()) {
                Some(what) => incidents.run(&presence, &node, &offline, &diss, what).await,
                None => incident(&presence, &node, &diss, rest).await,
            },
            "resolve" => incidents.resolve(&presence, &node, &offline, rest).await,
            "move" => move_to(&presence, &node, &offer_cfgs, rest).await,
            "disconnect" => {
                match rest.first().and_then(|s| s.parse::<u64>().ok()) {
                    Some(secs) => node.disconnect_for(Duration::from_secs(secs)),
                    None => node.disconnect(),
                }
                "DISCONNECTED".into()
            }
            "reconnect" => {
                faults.reconnect();
                "RECONNECTING".into()
            }
            "status" => status(&presence, &node, &owner, &offline),
            "quit" | "exit" => break,
            "help" => "need <type> [qty] [urgency] [ms] | use | renew | release | revoke | query [type] | incident <text> | move x y | disconnect [s] | reconnect | status | quit".into(),
            other => format!("ERR unknown command {other:?} (try help)"),
        };
        println!("{out}");
    }

    // Clean exit: end the zone subscriptions ("a subscription lasts as long as the subscriber's
    // registration"), then leave the directory at once instead of waiting for the lease to run out.
    node.unsubscribe_from_all_zones().await;
    match presence.deregister().await {
        Ok(()) => println!("DEREGISTERED"),
        Err(e) => println!("ERR deregister: {e}"),
    }
    log.flush();
    Ok(())
}

// ---- commands ----

async fn need(presence: &Arc<Presence>, node: &Arc<PeerNode>, offline: &Arc<Offline>, args: &[&str]) -> String {
    let Some(kind) = args.first().and_then(|t| resource_type(t)) else {
        return "ERR need <ambulance|fire_truck|rescue_team|supply_truck> [qty] [urgency] [ms]".into();
    };
    let num = |i: usize, default: u64| args.get(i).and_then(|s| s.parse().ok()).unwrap_or(default);
    let need = Need {
        resource_type: kind,
        quantity: num(1, 1) as u32,
        urgency: num(2, 5).clamp(1, 10) as u32,
        duration_ms: num(3, 0), // 0 = the owner's default length
        zone: presence.zone(),
        incident_id: None,
    };
    match acquire(presence, node.caller(), &need).await {
        Acquired::Granted { candidate, lease, subscribed, tried } => {
            offline.held().on_grant(candidate.owner, &lease);
            format!(
                "GRANTED lease={} v{} owner={} resource={} ms={} subscribed={subscribed} tried={}",
                lease.lease_id,
                lease.version,
                candidate.owner,
                lease.resource_id,
                lease.duration_ms,
                tried_text(&tried)
            )
        }
        Acquired::NoneAvailable { tried } => format!("NONE tried={}", tried_text(&tried)),
        Acquired::Offline { tried } => format!("OFFLINE tried={}", tried_text(&tried)),
        Acquired::NoDirectory(why) => format!("ERR directory: {why}"),
    }
}

fn use_lease(offline: &Arc<Offline>, args: &[&str]) -> String {
    let Some(id) = pick(offline, args) else { return "ERR no such lease held".into() };
    match offline.use_lease(&id, "sent to an incident") {
        Ok(None) => format!("USED lease={id}"),
        Ok(Some(a)) => format!("USED lease={id} offline=logged seq={}", a.seq),
        Err(NotUsable::NotHeld) => format!("REFUSED lease={id} not held"),
        Err(NotUsable::TimerEnded) => format!("REFUSED lease={id} local timer ended"),
    }
}

async fn renew(presence: &Arc<Presence>, node: &Arc<PeerNode>, offline: &Arc<Offline>, args: &[&str]) -> String {
    let Some(id) = pick(offline, args) else { return "ERR no such lease held".into() };
    if offline.log().pending().iter().any(|action| action.terminal && action.lease_id == id) {
        return format!("REFUSED lease={id} incident TTL expired");
    }
    let Some(copy) = offline.held().get(&id) else { return "ERR no such lease held".into() };
    let Some(endpoint) = presence.endpoint_of(copy.owner).await else { return format!("SILENT owner={} not in the directory", copy.owner) };
    if offline.log().pending().iter().any(|action| action.terminal && action.lease_id == id) {
        return format!("REFUSED lease={id} incident TTL expired");
    }
    let req = pb::RenewRequest { message_id: new_message_id(), lease_id: id.clone(), version: copy.version, duration_ms: 0, check_only: false };
    match node.caller().renew(&endpoint, copy.owner, req).await {
        CallResult::Replied(r) => match pb::RenewStatus::try_from(r.status) {
            Ok(pb::RenewStatus::Granted) => {
                let lease = r.lease.unwrap_or_default();
                offline.held().on_renewed(&lease);
                format!("RENEWED lease={id} v{} ms={}", lease.version, lease.duration_ms)
            }
            Ok(pb::RenewStatus::Stale) => {
                offline.held().drop_lease(&id);
                format!("STALE lease={id} copy dropped")
            }
            _ => format!("REFUSED lease={id}"),
        },
        other => call_failed("renew", &id, &other),
    }
}

async fn release(presence: &Arc<Presence>, node: &Arc<PeerNode>, offline: &Arc<Offline>, args: &[&str]) -> String {
    let Some(id) = pick(offline, args) else { return "ERR no such lease held".into() };
    let Some(copy) = offline.stop_using(&id) else { return "ERR no such lease held".into() };
    if node.faults().is_disconnected() {
        return format!("RELEASED lease={id} offline=logged (sent on reconnect if still needed)");
    }
    let Some(endpoint) = presence.endpoint_of(copy.owner).await else { return format!("RELEASED lease={id} owner not in the directory") };
    let req = pb::ReleaseRequest { message_id: new_message_id(), lease_id: id.clone(), version: copy.version };
    match node.caller().release(&endpoint, copy.owner, req).await {
        CallResult::Replied(r) if r.status == pb::ReleaseStatus::Ok as i32 => format!("RELEASED lease={id}"),
        CallResult::Replied(_) => format!("RELEASED lease={id} owner=STALE (it had already moved on)"),
        other => call_failed("release", &id, &other),
    }
}

async fn revoke(presence: &Arc<Presence>, node: &Arc<PeerNode>, owner: &Arc<TempOwner>, args: &[&str]) -> String {
    let wanted = args.first().copied().unwrap_or("");
    let id = owner.live(Instant::now()).into_iter().map(|l| l.lease_id).find(|l| !wanted.is_empty() && l.starts_with(wanted)).unwrap_or_default();
    let Some(ended) = owner.revoke(&id, Instant::now()) else { return "ERR no such lease lent (name it if there are several)".into() };
    // Tell the holder both ways: a push if it is subscribed and online, and a note in the cloud
    // in case it is offline (it handles the note first when it comes back).
    let pushed = node.push_update(ended.resource_id, &ended.lease_id, ended.version, pb::UpdateState::Revoked).await;
    presence.leave_note(return_note(presence.client_id(), ended.holder, ended.resource_id, &ended.lease_id));
    format!(
        "REVOKED lease={} holder={} v{} pushed_to={:?} note=left",
        ended.lease_id, ended.holder, ended.version, pushed.delivered
    )
}

async fn query(presence: &Arc<Presence>, args: &[&str]) -> String {
    let capability = args.first().and_then(|t| resource_type(t)).map_or(0, |t| t as i32);
    match presence.query(pb::QueryRequest { capability, ..Default::default() }).await {
        Ok(found) => {
            let list: Vec<String> = found
                .registrations
                .iter()
                .map(|r| {
                    let z = r.zone.unwrap_or_default();
                    let mark = if r.suspect.is_some() { "!suspect" } else { "" };
                    format!("{}@({},{})e{}{mark}", r.client_id, z.x, z.y, r.epoch)
                })
                .collect();
            format!("FOUND node{} n={} {}", found.answered_by, list.len(), list.join(" "))
        }
        Err(e) => format!("ERR query: {e}"),
    }
}

async fn move_to(presence: &Arc<Presence>, node: &Arc<PeerNode>, offer_cfgs: &[OfferConfig], args: &[&str]) -> String {
    let (Some(x), Some(y)) = (args.first().and_then(|s| s.parse::<u8>().ok()), args.get(1).and_then(|s| s.parse::<u8>().ok())) else {
        return "ERR move <x> <y>".into();
    };
    if x >= Zone::GRID || y >= Zone::GRID {
        return format!("ERR zone ({x},{y}) is off the grid");
    }
    let zone = Zone { x, y };
    let old = pb_zone(presence.zone());
    // The offers move with the client.
    presence.set_offers(offer_cfgs.iter().map(|o| offer(presence.client_id(), zone, o)).collect());
    let moved = match presence.move_to(zone).await {
        Ok(done) => format!("MOVED zone=({x},{y}) epoch={}", done.epoch),
        Err(e) => format!("MOVED zone=({x},{y}) registered=later ({e})"),
    };
    // The subscription moves too: unsubscribe in the old zone, subscribe in the new one.
    let new = pb_zone(zone);
    let targets = zone_targets(presence, &new).await;
    let at = node.move_zone_subscriptions(&[old], &[new], &targets).await;
    format!("{moved} subscribed_at={at:?}")
}

fn status(presence: &Arc<Presence>, node: &Arc<PeerNode>, owner: &Arc<TempOwner>, offline: &Arc<Offline>) -> String {
    let now = Instant::now();
    let z = presence.zone();
    let key = zone_key(&pb_zone(z));
    let subscribed_at: Vec<u32> = node.my_zone_subscriptions().peers(key).into_iter().collect();
    let subscribers = node.zone_subscriptions().subscribers(key);
    let held: Vec<String> = offline
        .held()
        .all()
        .iter()
        .map(|h| format!("{}(v{} from {} {}ms)", h.lease_id, h.version, h.owner, h.until.saturating_duration_since(now).as_millis()))
        .collect();
    let lent: Vec<String> = owner
        .live(now)
        .iter()
        .map(|l| format!("{}(v{} to {} {}ms)", l.lease_id, l.version, l.holder, (l.until - now).as_millis()))
        .collect();
    format!(
        "STATUS client={} epoch={} zone=({},{}) held=[{}] lent=[{}] offline_pending={} subscribed_at={subscribed_at:?} subscribers={subscribers:?} endpoint_cache_hits={} endpoint_cache_misses={}",
        presence.client_id(),
        presence.epoch(),
        z.x,
        z.y,
        held.join(" "),
        lent.join(" "),
        offline.log().pending().len(),
        presence.endpoint_cache_counts().0,
        presence.endpoint_cache_counts().1
    )
}

/// `incident <text>`: an incident summary for this client's zone, started by P6's dissemination:
/// it goes to every client subscribed to the zone here (with none, to up to fan-out clients of
/// the zone), and each receiver passes it on under the hop limit. Started there, not with P5's
/// `push_incident`, so the message is logged as `originate` and its ID is known to the
/// forwarding rules (a copy that comes back is a duplicate). Sending is in the background:
/// `to` names the targets, and each receiver prints `EVENT INCIDENT_SUMMARY`.
async fn incident(presence: &Arc<Presence>, node: &Arc<PeerNode>, diss: &Arc<Dissemination>, args: &[&str]) -> String {
    if args.is_empty() {
        return "ERR incident <text>".into();
    }
    let z = pb_zone(presence.zone());
    let me = presence.client_id();
    let mut subscribers = node.zone_subscriptions().subscribers(zone_key(&z));
    subscribers.retain(|&c| c != me);
    let msg = diss.originate(pb::ForwardKind::IncidentSummary, z, args.join(" ").into_bytes()).await;
    let to = if subscribers.is_empty() { "zone_fanout".to_string() } else { format!("{subscribers:?}") };
    format!("PUSHED message={} zone=({},{}) to={to}", msg.message_id, z.x, z.y)
}

// ---- the spec's workflow (#101) ----

/// `<category> <severity>` as an incident to report; anything else is a free-text summary.
fn reported(args: &[&str], zone: Zone) -> Option<Reported> {
    let [category, severity] = args else { return None };
    let category = match *category {
        "medical" => Category::Medical,
        "fire" => Category::Fire,
        "rescue" => Category::Rescue,
        "supply" => Category::Supply,
        _ => return None,
    };
    let severity = severity.parse::<u8>().ok().filter(|s| (1..=10).contains(s))?;
    Some(Reported { category, severity, zone })
}

struct Incidents {
    cloud: ClientMiddleware,
    /// incidents-<client>.csv: one row per responder (its own file, so the call log's counts
    /// stay what they were).
    log: String,
    run_id: String,
    /// Incident lease sets shared with their holder-local TTL tasks.
    open: Arc<tokio::sync::Mutex<HashMap<u64, Arc<tokio::sync::Mutex<TrackedIncident>>>>>,
    gate: Arc<RwLock<()>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IncidentState {
    Active,
    Resolving,
    Expired,
    Closed,
}

struct TrackedIncident {
    leases: Vec<String>,
    state: IncidentState,
}

enum ExpiryAttempt {
    Claimed(Vec<String>),
    WaitingForResolve,
    AlreadyHandled,
}

impl TrackedIncident {
    fn begin_expiry(&mut self) -> ExpiryAttempt {
        match self.state {
            IncidentState::Active => {
                self.state = IncidentState::Expired;
                ExpiryAttempt::Claimed(self.leases.clone())
            }
            IncidentState::Resolving => ExpiryAttempt::WaitingForResolve,
            IncidentState::Expired | IncidentState::Closed => ExpiryAttempt::AlreadyHandled,
        }
    }
}

impl Incidents {
    async fn run(
        &mut self,
        presence: &Arc<Presence>,
        node: &Arc<PeerNode>,
        offline: &Arc<Offline>,
        diss: &Arc<Dissemination>,
        what: Reported,
    ) -> String {
        let report = run_incident(&self.cloud, presence, node.caller(), what, WorkflowSettings::default()).await;
        if report.via == Via::Offline {
            return "OFFLINE incident not reported".into();
        }
        let mut leases = Vec::new();
        let mut parts = Vec::new();
        for r in &report.responders {
            let rec = r.recommended.map_or("-".to_string(), |(o, id)| format!("{o}/{id}"));
            let got = match &r.acquired {
                None => "cloud".to_string(),
                Some(Acquired::Granted { candidate, lease, .. }) => {
                    offline.held().on_grant(candidate.owner, lease);
                    if !leases.iter().any(|id| id == &lease.lease_id) {
                        leases.push(lease.lease_id.clone());
                    }
                    format!("{}/{}:lease={}", candidate.owner, lease.resource_id, lease.lease_id)
                }
                Some(_) => "none".to_string(),
            };
            let fallback = if r.used_fallback() { ":fallback" } else { "" };
            parts.push(format!("{rec}->{got}{fallback}"));
        }
        self.write_log(presence.client_id(), what, &report);
        let (via, why) = match &report.via {
            Via::Cloud => ("cloud", String::new()),
            Via::CloudUnreachable(why) => ("peers_only", format!(" cloud_error={why:?}")),
            Via::QueuedTooLong => ("queued_too_long", String::new()),
            Via::Offline => unreachable!("returned above"),
        };
        if report.via == Via::QueuedTooLong {
            // Nobody needs it any more: do not leave it open in the cloud.
            self.cloud.resolve(report.incident_id).await;
        } else {
            let tracked = Arc::new(tokio::sync::Mutex::new(TrackedIncident { leases, state: IncidentState::Active }));
            self.open.lock().await.insert(report.incident_id, tracked.clone());
            spawn_incident_expiry(
                report.incident_id,
                report.expires_at,
                tracked,
                self.open.clone(),
                presence.clone(),
                node.clone(),
                offline.clone(),
                self.gate.clone(),
            );
        }
        // Tell the zone (the P2P summary), as the free-text `incident` does.
        let text = format!("incident {} {:?} severity {}", report.incident_id, what.category, what.severity);
        let told = incident(presence, node, diss, &text.split_whitespace().collect::<Vec<_>>()).await;
        format!(
            "INCIDENT id={} via={via} plan_ms={:.1} queued_ms={} responders=[{}]{why} {told}",
            report.incident_id,
            report.plan_us as f64 / 1000.0,
            report.queued_ms,
            parts.join(" ")
        )
    }

    async fn resolve(&mut self, presence: &Arc<Presence>, node: &Arc<PeerNode>, offline: &Arc<Offline>, args: &[&str]) -> String {
        let open = self.open.lock().await;
        let id = match args.first() {
            Some(a) => a.parse::<u64>().ok().filter(|id| open.contains_key(id)),
            None if open.len() == 1 => open.keys().next().copied(),
            None => None,
        };
        let Some(id) = id else { return "ERR no such open incident (name it if there are several)".into() };
        if node.faults().is_disconnected() {
            return format!("OFFLINE incident={id} still open");
        }
        let Some(tracked) = open.get(&id).cloned() else {
            return format!("ERR incident={id} is no longer open");
        };
        drop(open);
        let leases = {
            let mut incident = tracked.lock().await;
            if incident.state != IncidentState::Active {
                return format!("ERR incident={id} is already resolving or expired");
            }
            incident.state = IncidentState::Resolving;
            incident.leases.clone()
        };
        let mut released = 0;
        for lease in &leases {
            if offline.held().get(lease).is_some() {
                release(presence, node, offline, &[lease.as_str()]).await;
                released += 1;
            }
        }
        let done = self.cloud.resolve(id).await;
        if !done.ok {
            tracked.lock().await.state = IncidentState::Active;
            return format!("ERR resolve incident={id} released={released}: {}", done.error.unwrap_or_default());
        }
        tracked.lock().await.state = IncidentState::Closed;
        self.open.lock().await.remove(&id);
        format!("RESOLVED incident={id} released={released}")
    }

    fn write_log(&self, me: u32, what: Reported, report: &IncidentReport) {
        use std::io::Write;
        let new = !std::path::Path::new(&self.log).exists();
        let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(&self.log) else {
            println!("EVENT WARN cannot write {}", self.log);
            return;
        };
        if new {
            let _ = writeln!(file, "run_id,client_id,incident_id,request_id,category,severity,via,plan_us,queued_ms,slot,recommended_owner,recommended_resource,outcome,granted_owner,granted_resource,fallback,plan_to_done_us,wall_ts_us");
        }
        let via = match report.via {
            Via::Cloud => "cloud",
            Via::CloudUnreachable(_) => "peers_only",
            Via::QueuedTooLong => "queued_too_long",
            Via::Offline => "offline",
        };
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros());
        let head = format!(
            "{},{me},{},{},{:?},{},{via},{},{}",
            self.run_id, report.incident_id, report.request_id, what.category, what.severity, report.plan_us, report.queued_ms
        );
        if report.responders.is_empty() {
            let _ = writeln!(file, "{head},0,,,no_plan,,,false,0,{now}");
        }
        for (slot, r) in report.responders.iter().enumerate() {
            let (rec_owner, rec_id) = r.recommended.map_or((String::new(), String::new()), |(o, id)| (o.to_string(), id.to_string()));
            let outcome = match &r.acquired {
                None => "cloud",
                Some(Acquired::Granted { .. }) => "granted",
                Some(Acquired::NoneAvailable { .. }) => "none_available",
                Some(Acquired::Offline { .. }) => "offline",
                Some(Acquired::NoDirectory(_)) => "no_directory",
            };
            let (got_owner, got_id) = r.granted().map_or((String::new(), String::new()), |(o, id)| (o.to_string(), id.to_string()));
            let _ = writeln!(
                file,
                "{head},{},{rec_owner},{rec_id},{outcome},{got_owner},{got_id},{},{},{now}",
                slot + 1,
                r.used_fallback(),
                r.took_us
            );
        }
    }
}

fn spawn_incident_expiry(
    incident_id: u64,
    expires_at: Instant,
    tracked: Arc<tokio::sync::Mutex<TrackedIncident>>,
    open: Arc<tokio::sync::Mutex<HashMap<u64, Arc<tokio::sync::Mutex<TrackedIncident>>>>>,
    presence: Arc<Presence>,
    node: Arc<PeerNode>,
    offline: Arc<Offline>,
    gate: Arc<RwLock<()>>,
) {
    tokio::spawn(async move {
        tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)).await;
        let leases = loop {
            match tracked.lock().await.begin_expiry() {
                ExpiryAttempt::Claimed(leases) => break leases,
                ExpiryAttempt::WaitingForResolve => {}
                ExpiryAttempt::AlreadyHandled => return,
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        let prepared: Vec<String> = leases
            .into_iter()
            .filter(|lease_id| offline.prepare_incident_release(lease_id).is_some())
            .collect();
        let _hold = gate.write().await;
        for lease_id in prepared {
            let Some(copy) = offline.expire_incident_lease(&lease_id) else { continue };
            if node.faults().is_disconnected() {
                println!("EVENT INCIDENT_TTL_RELEASE_QUEUED incident={incident_id} lease={lease_id}");
                continue;
            }
            let Some(endpoint) = presence.endpoint_of(copy.owner).await else {
                eprintln!("WARN incident TTL release owner={} unavailable lease={lease_id}", copy.owner);
                continue;
            };
            let request = pb::ReleaseRequest { message_id: new_message_id(), lease_id: lease_id.clone(), version: copy.version };
            match node.caller().release(&endpoint, copy.owner, request).await {
                CallResult::Replied(_) => {
                    offline.complete_incident_release(&lease_id);
                    println!("EVENT INCIDENT_TTL_RELEASED incident={incident_id} lease={lease_id}");
                }
                other => eprintln!("WARN incident TTL release failed incident={incident_id} lease={lease_id}: {other:?}"),
            }
        }

        let mut incidents = open.lock().await;
        if incidents.get(&incident_id).is_some_and(|current| Arc::ptr_eq(current, &tracked)) {
            incidents.remove(&incident_id);
        }
    });
}

#[cfg(test)]
mod incident_ttl_tests {
    use super::*;

    #[test]
    fn expiry_claims_only_its_incident_leases_once() {
        let mut expired = TrackedIncident {
            leases: vec!["L1".into(), "L2".into()],
            state: IncidentState::Active,
        };
        let other = TrackedIncident {
            leases: vec!["L3".into()],
            state: IncidentState::Active,
        };

        match expired.begin_expiry() {
            ExpiryAttempt::Claimed(leases) => assert_eq!(leases, vec!["L1", "L2"]),
            _ => panic!("active incident should be claimed"),
        }
        assert!(matches!(expired.begin_expiry(), ExpiryAttempt::AlreadyHandled));
        assert!(matches!(other.state, IncidentState::Active));
    }

    #[test]
    fn expiry_waits_for_a_resolve_to_finish() {
        let mut incident = TrackedIncident { leases: vec!["L1".into()], state: IncidentState::Resolving };
        assert!(matches!(incident.begin_expiry(), ExpiryAttempt::WaitingForResolve));
        incident.state = IncidentState::Active;
        assert!(matches!(incident.begin_expiry(), ExpiryAttempt::Claimed(_)));
    }
}

// ---- zone subscriptions ----

/// The other clients registered in `zone`, with their endpoints (a zone Query).
async fn zone_targets(presence: &Arc<Presence>, zone: &pb::Zone) -> Vec<(u32, String)> {
    let req = pb::QueryRequest { zone: Some(*zone), ..Default::default() };
    match presence.query(req).await {
        Ok(found) => found
            .registrations
            .into_iter()
            .filter(|r| r.client_id != presence.client_id() && !r.endpoint.is_empty())
            .map(|r| (r.client_id, r.endpoint))
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// Subscribes to this client's zone at every other client registered there. Always at all of
/// them, the 30 s refresh too: a client that restarted lost its subscriber table, and only a new
/// SubscribeZones puts us back in it (a repeat is harmless). Prints the subscriptions: all of them
/// after a register or a reconnect (`all`), only the new ones on a refresh.
async fn subscribe_in_zone(presence: &Arc<Presence>, node: &Arc<PeerNode>, all: bool) {
    if node.faults().is_disconnected() {
        return;
    }
    let zone = pb_zone(presence.zone());
    let targets = zone_targets(presence, &zone).await;
    if targets.is_empty() {
        return;
    }
    let known = node.my_zone_subscriptions().peers(zone_key(&zone));
    let mut at = node.subscribe_to_zones(&[zone], &targets).await;
    if !all {
        at.retain(|id| !known.contains(id));
    }
    if !at.is_empty() {
        println!("EVENT SUBSCRIBED zone=({},{}) at={at:?}", zone.x, zone.y);
    }
}

/// Every 30 s: subscribe again at every client in this zone (newcomers, and restarted ones).
fn spawn_zone_refresh(presence: Arc<Presence>, node: Arc<PeerNode>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(30)).await;
            subscribe_in_zone(&presence, &node, false).await;
        }
    });
}

/// P6's `PeerSource`: who an incident summary about a zone may be passed on to, from the
/// directory (the clients registered in that zone, not this one).
struct ZonePeers {
    me: u32,
    presence: OnceLock<Arc<Presence>>,
}

#[tonic::async_trait]
impl PeerSource for ZonePeers {
    async fn candidates(&self, zone: Option<&pb::Zone>) -> Vec<Peer> {
        let Some(presence) = self.presence.get() else { return Vec::new() };
        let req = pb::QueryRequest { zone: zone.copied(), ..Default::default() };
        match presence.query(req).await {
            Ok(found) => found
                .registrations
                .into_iter()
                .filter(|r| r.client_id != self.me && !r.endpoint.is_empty())
                .map(|r| Peer { client_id: r.client_id, endpoint: r.endpoint })
                .collect(),
            Err(_) => Vec::new(),
        }
    }
}

fn pb_zone(z: Zone) -> pb::Zone {
    pb::Zone { x: z.x as u32, y: z.y as u32 }
}

// ---- the pieces plugged together ----

/// Answers other clients: owner calls go to the temporary owner, pushes to P3's held leases.
struct Handler {
    owner: Arc<TempOwner>,
    offline: OnceLock<Arc<Offline>>,
}

#[tonic::async_trait]
impl PeerHandler for Handler {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        let reply = self.owner.request(&req, Instant::now());
        show_grant(&self.owner, req.from, req.resource_id, &reply);
        reply
    }

    async fn renew(&self, req: pb::RenewRequest) -> pb::RenewReply {
        let reply = self.owner.renew(&req, Instant::now());
        show_reconciliation(&self.owner);
        reply
    }

    async fn release(&self, req: pb::ReleaseRequest) -> pb::ReleaseReply {
        let reply = self.owner.release(&req, Instant::now());
        if reply.status == pb::ReleaseStatus::Ok as i32 {
            println!("EVENT RETURNED lease={}", req.lease_id);
        }
        show_reconciliation(&self.owner);
        reply
    }

    async fn on_update(&self, update: pb::Update) {
        let state = pb::UpdateState::try_from(update.state).map_or("?", |s| s.as_str_name());
        println!("EVENT UPDATE lease={} v{} {state}", update.lease_id, update.version);
        if let Some(offline) = self.offline.get() {
            offline.held().on_update(&update);
        }
    }

    async fn forward(&self, msg: pb::ForwardMessage) {
        println!("EVENT FORWARD from={} hops_left={}", msg.origin, msg.hops_left);
    }
}

/// P3's `OwnerInbox`: NEED_RESOURCE notes are shown, not granted asynchronously.
struct Inbox(Arc<TempOwner>);

#[tonic::async_trait]
impl OwnerInbox for Inbox {
    fn owns(&self, resource_id: u64) -> bool {
        self.0.owns(resource_id)
    }

    async fn need_resource_note(&self, from: u32, resource_id: u64) {
        println!("EVENT NEED_NOTE from={from} resource={resource_id}");
    }
}

/// Notes go to P3's `Offline`; each one is also printed.
struct PrintNotes(Arc<Offline>);

#[tonic::async_trait]
impl NoteHandler for PrintNotes {
    async fn handle(&self, note: pb::Note) {
        let kind = pb::NoteKind::try_from(note.kind).map_or("?", |k| k.as_str_name());
        println!("EVENT NOTE {kind} from={} resource={} lease={}", note.from, note.resource_id, note.lease_id);
        NoteHandler::handle(self.0.as_ref(), note).await;
    }
}

/// P3's reconnect check asks each owner about a lease with a Renew of the version this client
/// holds (the Contract has no read-only call). GRANTED or REFUSED: the owner still holds that
/// version for us. STALE: gone. No answer: silent. The renewal asks for 1 ms more, so the lease
/// does not really get longer, but its version moves up: the check answers with the version
/// asked about (P3's rules compare that one), and the renewed lease is kept in `renewed`, so
/// after the check the held copy and any pending release use the new version (#82 review).
struct RenewChecker {
    presence: Arc<Presence>,
    node: Arc<PeerNode>,
    /// (lease_id, version) -> the message_id and send time of a Renew that got no answer. The
    /// next check reuses them, so if the owner did handle it (the reply was lost), its reply
    /// cache answers GRANTED again instead of STALE, and the timer still counts from the first send.
    asked: Mutex<HashMap<(String, u64), (String, Instant)>>,
    /// lease_id -> the renewed lease and when its Renew was sent (the holder's timer counts from
    /// the send, so the borrower stops early, never late).
    renewed: Mutex<HashMap<String, (pb::Lease, Instant)>>,
}

impl RenewChecker {
    fn take_renewed(&self) -> HashMap<String, (pb::Lease, Instant)> {
        std::mem::take(&mut *self.renewed.lock().unwrap())
    }
}

#[tonic::async_trait]
impl LeaseChecker for RenewChecker {
    async fn check(&self, owner: u32, lease_id: &str, version: u64) -> OwnerView {
        let Some(endpoint) = self.presence.endpoint_of(owner).await else { return OwnerView::Silent };
        let key = (lease_id.to_string(), version);
        let (message_id, sent_at) = self
            .asked
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_insert_with(|| (new_message_id(), Instant::now()))
            .clone();
        let req = pb::RenewRequest { message_id, lease_id: lease_id.into(), version, duration_ms: 0, check_only: true }; // fix 3: a read
        let answer = self.node.caller().renew(&endpoint, owner, req).await;
        if !matches!(answer, CallResult::Replied(_)) {
            return OwnerView::Silent; // keep the message_id for the next check
        }
        self.asked.lock().unwrap().remove(&key);
        let CallResult::Replied(r) = answer else { unreachable!() };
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

/// Releases made while offline that the owner still has to hear about (P3's report).
/// The check may have renewed the lease meanwhile: then the release carries the new version.
async fn send_releases(
    presence: &Arc<Presence>,
    node: &Arc<PeerNode>,
    report: &ReconnectReport,
    renewed: &HashMap<String, (pb::Lease, Instant)>,
) {
    for a in &report.releases_to_send {
        if let Some(endpoint) = presence.endpoint_of(a.owner).await {
            let version = renewed.get(&a.lease_id).map_or(a.version, |(l, _)| l.version);
            let req = pb::ReleaseRequest { message_id: new_message_id(), lease_id: a.lease_id.clone(), version };
            let _ = node.caller().release(&endpoint, a.owner, req).await;
            println!("EVENT RELEASE_SENT lease={}", a.lease_id);
        }
    }
}

fn spawn_recovery(owner: Arc<TempOwner>, cloud: Vec<String>, me: u32) {
    tokio::spawn(async move {
        loop {
            match cloud_assign::load_for_recovery(&cloud, me).await {
                Ok(recovery) if recovery.conflicting_leases.is_empty() => {
                    for failure in &recovery.failed_nodes {
                        eprintln!(
                            "WARN assignment recovery using quorum; node={} failed: {}",
                            failure.address, failure.reason
                        );
                    }
                    owner.reload(&recovery.active_assignments, Instant::now());
                    owner.set_recovery_ready(true);
                    println!("EVENT RELOADED leases={}", owner.live(Instant::now()).len());
                    break;
                }
                Ok(recovery) => eprintln!(
                    "WARN assignment recovery found conflicting records; refusing to lend: {}",
                    recovery.conflicting_leases.join(", ")
                ),
                Err(error) => {
                    for failure in &error.failed_nodes {
                        eprintln!(
                            "WARN assignment recovery node={} failed: {}",
                            failure.address, failure.reason
                        );
                    }
                    eprintln!(
                        "WARN assignment recovery has {}/{} successful nodes; refusing to lend and retrying in 1s",
                        error.answered_nodes, error.required_nodes
                    );
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

/// Every 200 ms: expire owner-clock leases, notify holders and send queued assignment updates.
fn spawn_expiry(owner: Arc<TempOwner>, node: Arc<PeerNode>, sender: cloud_assign::AssignmentSender) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for e in owner.expire(Instant::now()) {
                println!("EVENT EXPIRED lease={} holder={}", e.lease_id, e.holder);
                node.push_update(e.resource_id, &e.lease_id, e.version, pb::UpdateState::Expired).await;
            }
            show_reconciliation(&owner);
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
                cloud_assign::spawn_retries(sender.clone(), result, update, move || {
                    owner_for_retry.live(Instant::now()).iter().any(|lease| lease.lease_id == lease_id)
                });
            }
        }
    });
}

fn show_grant(owner: &TempOwner, from: u32, resource_id: u64, reply: &pb::ResourceReply) {
    match (pb::ResourceStatus::try_from(reply.status), &reply.lease) {
        (Ok(pb::ResourceStatus::Granted), Some(l)) => {
            println!("EVENT LENT lease={} resource={} to={} ms={}", l.lease_id, l.resource_id, from, l.duration_ms)
        }
        _ => println!("EVENT REFUSED resource={} to={} busy_for_ms={}", resource_id, from, reply.busy_for_ms),
    }
    show_reconciliation(owner);
}

fn show_reconciliation(owner: &TempOwner) {
    for action in owner.take_reconciliation() {
        println!(
            "EVENT IN_RECONCILIATION lease={} action={} attempted_v{} current_v{} at_ms={}",
            action.lease_id, action.action, action.attempted_version, action.current_version, action.recorded_at_ms
        );
    }
}

fn print_report(report: &ReconnectReport) {
    for (action, verdict) in &report.decided {
        println!("EVENT CHECK lease={} action={:?} {verdict}", action.lease_id, action.kind);
    }
    for (lease, why) in &report.copies_dropped {
        println!("EVENT COPY_DROPPED lease={lease} ({why})");
    }
}

// ---- small helpers ----

/// The held lease a command means: an ID or its first characters, or the only one held.
fn pick(offline: &Arc<Offline>, args: &[&str]) -> Option<String> {
    let held: Vec<String> = offline.held().all().into_iter().map(|h| h.lease_id).collect();
    match args.first() {
        Some(prefix) => held.into_iter().find(|id| id.starts_with(prefix)),
        None if held.len() == 1 => held.into_iter().next(),
        None => None,
    }
}

fn offer(me: u32, zone: Zone, o: &OfferConfig) -> pb::Offer {
    pb::Offer {
        resource_id: o.resource_id,
        owner: me,
        resource_type: resource_type(&o.resource_type).map_or(0, |t| t as i32),
        quantity: o.quantity,
        available: true,
        location: Some(pb::Zone { x: zone.x as u32, y: zone.y as u32 }),
        lease_ms: o.lease_ms,
    }
}

fn resource_type(name: &str) -> Option<pb::ResourceType> {
    match name {
        "ambulance" => Some(pb::ResourceType::Ambulance),
        "fire_truck" => Some(pb::ResourceType::FireTruck),
        "rescue_team" => Some(pb::ResourceType::RescueTeam),
        "supply_truck" => Some(pb::ResourceType::SupplyTruck),
        _ => None,
    }
}

fn tried_text(tried: &[Attempt]) -> String {
    let list: Vec<String> = tried
        .iter()
        .map(|a| {
            let what = match &a.answer {
                Answer::Granted => "granted".to_string(),
                other => format!("{other:?}").to_lowercase(),
            };
            format!("{}:{what}", a.owner)
        })
        .collect();
    format!("[{}]", list.join(","))
}

fn call_failed<T>(what: &str, id: &str, result: &CallResult<T>) -> String {
    match result {
        CallResult::Silent => format!("SILENT {what} lease={id} (owner did not answer)"),
        CallResult::Disconnected => format!("OFFLINE {what} lease={id}"),
        CallResult::Failed(s) => format!("ERR {what} lease={id}: {}", s.message()),
        CallResult::Replied(_) => format!("ERR {what} lease={id}"),
    }
}

/// The value after `name` on the command line, if given.
fn arg(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

