//! One client's peer side (P5, Phase 2): its listener, its outgoing calls, its subscriptions,
//! and the fault-injection commands the demo and the simulator use.
//!
//! | Command | Effect | What peers see |
//! |---|---|---|
//! | `disconnect_for(d)` / `disconnect()` | Incoming calls hang, outgoing calls are not sent | Silence (contact timeout) |
//! | `reconnect()` | Back to normal | Answers again |
//! | `kill()` | Listener closed, all in-memory peer state lost (as if the process died) | Silence (connection refused, fast) |
//! | `rejoin()` | Listener reopened on the same endpoint, empty state; the caller re-registers (P1) | Answers again |
//! | `set_delay(d)` | Every message this client sends or handles waits `d` first | Slow answers; used to create a conflicting claim |
//! | `kill_for(d)` | `kill`, then `rejoin` after `d` | Silence, then answers again |
//!
//! For repeatable runs, `disconnect_seeded`, `kill_seeded` and `delay_seeded` take the duration
//! from a `SeededFaults` draw (seed, client, n) and write a `fault` row to the peer-call log:
//! `direction` = `fault`, `call` = `DISCONNECT` / `KILL` / `DELAY`, `message_id` =
//! `seed<seed>-<kind>-<n>`, `result` = `APPLIED`, `latency_us` = the fault's duration,
//! `attempt` = n.
//!
//! A process may host many `PeerNode`s, one per logical client, each on its own port.
//! The timings come from the cluster file's `[peer]` table (`PeerConfig::from_settings`).

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::config::PeerSettings;
use common::pb::{self, peer_server::PeerServer};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use super::caller::PeerCaller;
use super::dedup::ReplyCache;
use super::faults::FaultSwitch;
use super::handler::PeerHandler;
use super::log::{ATTEMPT_MEMORY, AttemptCounter, PeerLog, PeerLogRow};
use super::seeded::{FaultKind, SeededFaults};
use super::server::PeerService;
use super::caller::{CallResult, new_message_id};
use super::subscriptions::{EndpointResolver, PushReport, Subscriptions};
use super::zones::{MyZoneSubscriptions, ZoneKey, ZoneSubscriptions, zone_key, zone_of};

/// Settings of one client's peer side.
#[derive(Debug, Clone)]
pub struct PeerConfig {
    pub client_id: u32,
    /// Where to listen, e.g. "0.0.0.0:7001". Port 0 = any free port (tests).
    pub listen: SocketAddr,
    /// The host other clients use to reach this one (the lab PC's IP), published in the
    /// directory. With port 0 the chosen port is added. None = the listen address.
    pub advertise_host: Option<String>,
    /// Wait this long for a peer before treating it as silent (`[peer] contact_timeout_ms`).
    pub contact_timeout: Duration,
    /// Keep the reply to a message_id this long (`[peer] reply_memory_ms`).
    pub reply_memory: Duration,
    /// Drop a subscriber after this many failed pushes in a row (`[peer] max_failed_pushes`).
    pub max_failed_pushes: u32,
}

impl PeerConfig {
    /// With the Contract defaults.
    pub fn new(client_id: u32, listen: SocketAddr) -> Self {
        Self::from_settings(client_id, listen, &PeerSettings::default())
    }

    /// With the cluster file's `[peer]` table (`ClusterConfig::peer`), already checked at load.
    pub fn from_settings(client_id: u32, listen: SocketAddr, s: &PeerSettings) -> Self {
        PeerConfig {
            client_id,
            listen,
            advertise_host: None,
            contact_timeout: s.contact_timeout(),
            reply_memory: s.reply_memory(),
            max_failed_pushes: s.max_failed_pushes,
        }
    }
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
    /// This listener's life: switched off by `kill`, so connections opened before the kill
    /// (which can outlive the listener) refuse instead of answering from old memory.
    alive: Arc<AtomicBool>,
}

pub struct PeerNode {
    cfg: PeerConfig,
    bound: SocketAddr,
    endpoint: String,
    handler: Arc<dyn PeerHandler>,
    resolver: Arc<dyn EndpointResolver>,
    faults: Arc<FaultSwitch>,
    log: Arc<PeerLog>,
    caller: Arc<PeerCaller>,
    subs: Mutex<Arc<Subscriptions>>,
    /// Who subscribed here to which zones (receiver side).
    zone_subs: Mutex<Arc<ZoneSubscriptions>>,
    /// Where this client subscribed, for which zones (subscriber side).
    my_zones: MyZoneSubscriptions,
    running: tokio::sync::Mutex<Option<Running>>,
}

impl PeerNode {
    /// Opens the listener and starts serving.
    pub async fn start(
        cfg: PeerConfig,
        handler: Arc<dyn PeerHandler>,
        resolver: Arc<dyn EndpointResolver>,
        log: Arc<PeerLog>,
    ) -> std::io::Result<Arc<PeerNode>> {
        let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
        let bound = listener.local_addr()?;
        let host = cfg.advertise_host.clone().unwrap_or_else(|| bound.ip().to_string());
        let endpoint = format!("{host}:{}", bound.port());
        let faults = Arc::new(FaultSwitch::new());
        let caller = Arc::new(PeerCaller::new(cfg.client_id, cfg.contact_timeout, faults.clone(), log.clone()));
        let subs = Arc::new(Subscriptions::new(cfg.max_failed_pushes));
        let zone_subs = Arc::new(ZoneSubscriptions::new(cfg.max_failed_pushes));
        let node = Arc::new(PeerNode {
            cfg,
            bound,
            endpoint,
            handler,
            resolver,
            faults,
            log,
            caller,
            subs: Mutex::new(subs),
            zone_subs: Mutex::new(zone_subs),
            my_zones: MyZoneSubscriptions::new(),
            running: tokio::sync::Mutex::new(None),
        });
        node.serve(listener).await;
        Ok(node)
    }

    /// "host:port" to publish in the directory (`Registration.endpoint`).
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn client_id(&self) -> u32 {
        self.cfg.client_id
    }

    pub fn config(&self) -> &PeerConfig {
        &self.cfg
    }

    /// Outgoing calls (RequestResource, Renew, Release, Subscribe, Forward).
    pub fn caller(&self) -> &Arc<PeerCaller> {
        &self.caller
    }

    /// This client's fault switch. P1's middleware checks the same switch before every cloud
    /// call, so a disconnected client reaches neither peers nor the cloud (see `faults.rs`).
    pub fn faults(&self) -> &Arc<FaultSwitch> {
        &self.faults
    }

    /// Clients subscribed to my resources.
    pub fn subscriptions(&self) -> Arc<Subscriptions> {
        self.subs.lock().unwrap().clone()
    }

    /// Owner side (P2 calls this on every lease change): push the change to the resource's
    /// subscribers; a subscriber is dropped after `max_failed_pushes` failed pushes in a row.
    pub async fn push_update(&self, resource_id: u64, lease_id: &str, version: u64, state: pb::UpdateState) -> PushReport {
        let subs = self.subscriptions();
        if self.faults.is_disconnected() {
            // Offline owner: nothing leaves. Not counted against the subscribers.
            return PushReport::default();
        }
        subs.push(&self.caller, &self.resolver, resource_id, lease_id, version, state).await
    }

    // ---- Zone subscriptions (Contract, "Zone subscriptions and incident updates") -----

    /// Receiver side: who subscribed here to which zones.
    pub fn zone_subscriptions(&self) -> Arc<ZoneSubscriptions> {
        self.zone_subs.lock().unwrap().clone()
    }

    /// Subscriber side: the zones this client is subscribed to, and at whom.
    pub fn my_zone_subscriptions(&self) -> &MyZoneSubscriptions {
        &self.my_zones
    }

    /// Incident owner (P6's dissemination calls this when an incident is created or changes):
    /// send the summary to this zone's subscribers as one `INCIDENT_SUMMARY` forward, the same
    /// message_id to all, so receivers that also get it from a neighbour see a duplicate.
    /// `hops_left` is P6's hop limit (default 3). A subscriber is dropped after
    /// `max_failed_pushes` failed pushes in a row; a push that gets through resets its count.
    pub async fn push_incident(&self, zone: &pb::Zone, payload: Vec<u8>, hops_left: u32) -> PushReport {
        let key = zone_key(zone);
        let table = self.zone_subscriptions();
        if self.faults.is_disconnected() {
            return PushReport::default(); // offline owner: nothing leaves, nobody is blamed
        }
        let msg = pb::ForwardMessage {
            message_id: new_message_id(),
            origin: self.cfg.client_id,
            kind: pb::ForwardKind::IncidentSummary as i32,
            zone_scope: Some(pb::Zone { x: zone.x, y: zone.y }),
            payload,
            hops_left,
            created_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        };
        let mut tasks = tokio::task::JoinSet::new();
        for client in table.subscribers(key) {
            let (caller, resolver, msg) = (self.caller.clone(), self.resolver.clone(), msg.clone());
            tasks.spawn(async move {
                let ok = match resolver.endpoint_of(client).await {
                    Some(endpoint) => matches!(caller.forward(&endpoint, client, msg).await, CallResult::Replied(_)),
                    None => false, // no known endpoint counts as a failed push
                };
                (client, ok)
            });
        }
        let mut report = PushReport::default();
        while let Some(done) = tasks.join_next().await {
            let (client, ok) = done.expect("push task does not panic");
            if ok {
                report.delivered.push(client);
            } else {
                self.resolver.forget(client);
                report.failed.push(client);
            }
        }
        report.delivered.sort_unstable();
        report.failed.sort_unstable();
        report.dropped = table.record(key, &report.delivered, &report.failed);
        report
    }

    /// Subscriber side: subscribe to `zones` at each target, a client registered in them
    /// (P1's zone Query gives the targets: client ID and endpoint). Returns the targets that
    /// answered; only those are remembered. A silent target can be retried with a new call.
    pub async fn subscribe_to_zones(&self, zones: &[pb::Zone], targets: &[(u32, String)]) -> Vec<u32> {
        let keys: Vec<ZoneKey> = zones.iter().map(zone_key).collect();
        let mut ok = Vec::new();
        for (peer, endpoint) in targets {
            let req = pb::SubscribeZonesRequest {
                message_id: new_message_id(),
                subscriber: self.cfg.client_id,
                zones: zones.to_vec(),
            };
            if let CallResult::Replied(_) = self.caller.subscribe_zones(endpoint, *peer, req).await {
                self.my_zones.record(&keys, *peer, endpoint);
                ok.push(*peer);
            }
        }
        ok
    }

    /// Subscriber side: unsubscribe from `zones` wherever this client subscribed to them.
    /// Forgets them locally even if a peer does not answer: that peer drops this client
    /// after its failed pushes anyway.
    pub async fn unsubscribe_from_zones(&self, zones: &[pb::Zone]) {
        let keys: Vec<ZoneKey> = zones.iter().map(zone_key).collect();
        for (peer, (endpoint, peer_zones)) in self.my_zones.take(&keys) {
            let req = pb::UnsubscribeZonesRequest {
                message_id: new_message_id(),
                subscriber: self.cfg.client_id,
                zones: peer_zones.into_iter().map(zone_of).collect(),
            };
            let _ = self.caller.unsubscribe_zones(&endpoint, peer, req).await;
        }
    }

    /// Unsubscribe from every zone (call when deregistering: a subscription lasts as long as
    /// the subscriber's registration).
    pub async fn unsubscribe_from_all_zones(&self) {
        let all: Vec<pb::Zone> = self.my_zones.zones().into_iter().map(zone_of).collect();
        if !all.is_empty() {
            self.unsubscribe_from_zones(&all).await;
        }
    }

    /// The client changed zone: drop the old zones' subscriptions, subscribe to the new ones at
    /// `new_targets` (from a zone Query). Returns the targets that answered.
    pub async fn move_zone_subscriptions(&self, old: &[pb::Zone], new: &[pb::Zone], new_targets: &[(u32, String)]) -> Vec<u32> {
        self.unsubscribe_from_zones(old).await;
        self.subscribe_to_zones(new, new_targets).await
    }

    // ---- Fault injection ------------------------------------------------------------

    pub fn disconnect_for(&self, d: Duration) {
        self.faults.disconnect_for(d);
    }

    pub fn disconnect(&self) {
        self.faults.disconnect();
    }

    pub fn reconnect(&self) {
        self.faults.reconnect();
    }

    pub fn set_delay(&self, d: Duration) {
        self.faults.set_delay(d);
    }

    /// Kill now, rejoin by itself after `d` (on the same endpoint).
    pub async fn kill_for(self: &Arc<Self>, d: Duration) {
        self.kill().await;
        let me = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(d).await;
            if let Err(e) = me.rejoin().await {
                eprintln!("client {}: rejoin after kill_for failed: {e}", me.cfg.client_id);
            }
        });
    }

    // ---- Seeded faults (a run can be repeated) ---------------------------------------

    /// Disconnect for this client's `n`-th seeded disconnect duration; returns the duration.
    pub fn disconnect_seeded(&self, plan: &SeededFaults, n: u64) -> Duration {
        let d = plan.duration(FaultKind::Disconnect, self.cfg.client_id, n);
        self.disconnect_for(d);
        self.log_fault(FaultKind::Disconnect, plan, n, d);
        d
    }

    /// Kill, then rejoin after this client's `n`-th seeded kill duration; returns the duration.
    pub async fn kill_seeded(self: &Arc<Self>, plan: &SeededFaults, n: u64) -> Duration {
        let d = plan.duration(FaultKind::Kill, self.cfg.client_id, n);
        self.log_fault(FaultKind::Kill, plan, n, d);
        self.kill_for(d).await;
        d
    }

    /// Delay every message by this client's `n`-th seeded delay; returns it. `set_delay(0)` ends it.
    pub fn delay_seeded(&self, plan: &SeededFaults, n: u64) -> Duration {
        let d = plan.duration(FaultKind::Delay, self.cfg.client_id, n);
        self.set_delay(d);
        self.log_fault(FaultKind::Delay, plan, n, d);
        d
    }

    fn log_fault(&self, kind: FaultKind, plan: &SeededFaults, n: u64, d: Duration) {
        self.log.record(PeerLogRow {
            client_id: self.cfg.client_id,
            direction: "fault",
            call: kind.name(),
            peer_client: 0,
            peer_addr: String::new(),
            message_id: format!("seed{}-{}-{n}", plan.seed, kind.name().to_lowercase()),
            result: "APPLIED".to_string(),
            repeat: false,
            latency_us: d.as_micros() as u64,
            attempt: n as u32,
        });
    }

    pub async fn is_running(&self) -> bool {
        self.running.lock().await.is_some()
    }

    /// Stop as if the process died: close the listener, forget replies and subscribers.
    /// Outgoing calls report `Disconnected` until `rejoin`.
    pub async fn kill(&self) {
        let running = self.running.lock().await.take();
        self.faults.disconnect();
        if let Some(r) = running {
            r.alive.store(false, Ordering::SeqCst); // old connections answer nothing from now on
            let _ = r.stop.send(()); // stop accepting; open connections are told to go away
            // A graceful stop waits for open calls; a held (disconnected) call must not block a kill.
            let mut task = r.task;
            if tokio::time::timeout(Duration::from_millis(200), &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        *self.subs.lock().unwrap() = Arc::new(Subscriptions::new(self.cfg.max_failed_pushes));
        *self.zone_subs.lock().unwrap() = Arc::new(ZoneSubscriptions::new(self.cfg.max_failed_pushes));
        self.my_zones.clear();
    }

    /// Start again after `kill`, on the same endpoint, with empty peer state. The caller then
    /// re-registers with the cloud (P1's middleware), which delivers its notes.
    pub async fn rejoin(&self) -> std::io::Result<()> {
        if self.is_running().await {
            self.faults.reconnect();
            return Ok(());
        }
        let listener = tokio::net::TcpListener::bind(self.bound).await?;
        self.faults.reconnect();
        self.serve(listener).await;
        Ok(())
    }

    async fn serve(&self, listener: tokio::net::TcpListener) {
        let alive = Arc::new(AtomicBool::new(true));
        let memory = self.cfg.reply_memory;
        let service = PeerService {
            me: self.cfg.client_id,
            alive: alive.clone(),
            handler: self.handler.clone(),
            faults: self.faults.clone(),
            log: self.log.clone(),
            received: AttemptCounter::new(ATTEMPT_MEMORY),
            subs: self.subscriptions(),
            zone_subs: self.zone_subscriptions(),
            resource_replies: ReplyCache::new(memory),
            renew_replies: ReplyCache::new(memory),
            release_replies: ReplyCache::new(memory),
            subscribe_replies: ReplyCache::new(memory),
            update_replies: ReplyCache::new(memory),
            forward_replies: ReplyCache::new(memory),
            subscribe_zones_replies: ReplyCache::new(memory),
            unsubscribe_zones_replies: ReplyCache::new(memory),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(PeerServer::new(service))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                })
                .await;
        });
        *self.running.lock().await = Some(Running { stop, task, alive });
    }
}
