//! Dissemination on the real network (P6, Phase 2): the rules in `mod.rs`, plugged into P5's
//! peer transport.
//!
//! - Incoming: P5's listener calls `PeerHandler::forward` once per message_id (its reply cache
//!   drops repeats first, and counts them in the peer-call log's `repeat` column). Wrap the
//!   client's handler in [`WithDissemination`] and `Forward` comes here; every other call goes to
//!   the wrapped handler unchanged.
//! - Outgoing: copies are sent with the node's own [`PeerCaller`] (so a disconnected client sends
//!   nothing, and every call is in the peer-call log). Sends run in the background: a handler
//!   must answer well within the contact timeout.
//! - Candidates: a [`PeerSource`] names the peers a message may go to. The middleware's zone
//!   Query (P1) is the real one; [`StaticPeers`] is for tests and the simulator.
//! - Zone subscriptions (P5, Contract "Zone subscriptions and incident updates"), once the node is
//!   attached with [`Dissemination::attach_node`]: a new message goes to **every** subscriber of
//!   its zone at this client (P5's table; a subscriber is dropped after 2 failed pushes in a row),
//!   and a receiver passes it on under the hop limit and fan-out, choosing among **its own**
//!   subscribers for that zone and the clients registered in it, so the summary also reaches
//!   subscribers the owner does not know. With no subscriber, a new message falls back to the
//!   fan-out among the zone's clients. (P5's `PeerNode::push_incident` makes its own message_id,
//!   which these rules would not know as seen, so the push is done here with the same table.)
//! - Delivered messages (first copy of each) come out of the receiver returned by
//!   [`Dissemination::new`], for the application or the simulator to use.
//!
//! Wiring, for one client:
//! ```ignore
//! let log = Arc::new(DisseminationLog::open("results/run1/logs/dissemination-pc1.csv", "run1")?); // shared by every client in the process
//! let (diss, delivered) = Dissemination::new(client_id, Config::default(), peers, log);
//! let handler = Arc::new(WithDissemination::new(owner_handler, diss.clone()));
//! let node = PeerNode::start(peer_cfg, handler, resolver.clone(), peer_log).await?;
//! diss.attach_node(node.clone(), resolver); // or attach(node.caller().clone()) without zone subscriptions
//! ```

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use common::pb::{self, ForwardKind, ForwardMessage, Zone};
use tokio::sync::mpsc;

use super::{ClientId, Config, DisseminationRow, Disseminator, Received, Stats};
use crate::peer::{CallResult, EndpointResolver, PeerCaller, PeerHandler, PeerNode, zone_key};

/// A peer a message can be sent to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub client_id: ClientId,
    /// Host and port of its listener, as in the directory.
    pub endpoint: String,
}

/// Who a message about `zone` may be passed on to.
#[tonic::async_trait]
pub trait PeerSource: Send + Sync + 'static {
    async fn candidates(&self, zone: Option<&Zone>) -> Vec<Peer>;
}

/// A fixed list of peers, whatever the zone: for tests and the simulator, which knows its clients.
#[derive(Default)]
pub struct StaticPeers(Mutex<Vec<Peer>>);

impl StaticPeers {
    pub fn new(peers: Vec<Peer>) -> Self {
        StaticPeers(Mutex::new(peers))
    }

    pub fn set(&self, peers: Vec<Peer>) {
        *self.0.lock().unwrap() = peers;
    }
}

#[tonic::async_trait]
impl PeerSource for StaticPeers {
    async fn candidates(&self, _zone: Option<&Zone>) -> Vec<Peer> {
        self.0.lock().unwrap().clone()
    }
}

/// `dissemination-<pc>.csv` (docs/p6-phase2-log-format.md). One log can be shared by every
/// logical client in a process; `client_id` tells them apart.
pub struct DisseminationLog {
    run_id: String,
    out: Mutex<Option<BufWriter<File>>>,
    memory: Mutex<Option<Vec<DisseminationRow>>>,
}

impl DisseminationLog {
    /// Appends to `path`, writing the header first if the file is new or empty.
    pub fn open(path: impl AsRef<Path>, run_id: &str) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let empty = file.metadata()?.len() == 0;
        let mut out = BufWriter::new(file);
        if empty {
            writeln!(out, "{}", DisseminationRow::HEADER)?;
            out.flush()?;
        }
        Ok(DisseminationLog { run_id: run_id.to_string(), out: Mutex::new(Some(out)), memory: Mutex::new(None) })
    }

    /// No file; keeps the rows in memory (tests).
    pub fn in_memory() -> Self {
        DisseminationLog { run_id: String::new(), out: Mutex::new(None), memory: Mutex::new(Some(Vec::new())) }
    }

    pub fn write(&self, row: DisseminationRow) {
        if let Some(out) = self.out.lock().unwrap().as_mut() {
            // Flushed per row: a crash loses at most the row in progress. A logging failure
            // never stops the client.
            if let Err(e) = writeln!(out, "{}", row.csv_line(&self.run_id)).and_then(|()| out.flush()) {
                eprintln!("dissemination log: {e}");
            }
        }
        if let Some(rows) = self.memory.lock().unwrap().as_mut() {
            rows.push(row);
        }
    }

    /// The rows kept in memory (empty for a file log).
    pub fn rows(&self) -> Vec<DisseminationRow> {
        self.memory.lock().unwrap().clone().unwrap_or_default()
    }
}

/// One client's dissemination, connected to its peer node.
pub struct Dissemination {
    me: ClientId,
    rules: Mutex<Disseminator>,
    peers: Arc<dyn PeerSource>,
    caller: OnceLock<Arc<PeerCaller>>,
    /// The client's peer node (its zone subscriptions) and a way to find a subscriber's endpoint.
    node: OnceLock<(Arc<PeerNode>, Arc<dyn EndpointResolver>)>,
    log: Arc<DisseminationLog>,
    delivered: mpsc::UnboundedSender<ForwardMessage>,
}

impl Dissemination {
    /// Returns the service and the receiver of delivered messages: the first copy of each
    /// message that reaches this client from a peer (not the ones it starts itself).
    pub fn new(
        me: ClientId,
        cfg: Config,
        peers: Arc<dyn PeerSource>,
        log: Arc<DisseminationLog>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<ForwardMessage>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let d = Dissemination {
            me,
            rules: Mutex::new(Disseminator::new(me, cfg)),
            peers,
            caller: OnceLock::new(),
            node: OnceLock::new(),
            log,
            delivered: tx,
        };
        (Arc::new(d), rx)
    }

    /// Connects the outgoing side to the client's peer node: `node.caller().clone()`, after
    /// `PeerNode::start`. Until then nothing is sent (received messages are still delivered).
    /// Without the node, zone subscriptions are not used (see `attach_node`).
    pub fn attach(&self, caller: Arc<PeerCaller>) {
        let _ = self.caller.set(caller);
    }

    /// Like `attach`, and also uses the node's zone subscriptions (P5): a new message goes to every
    /// subscriber of its zone, and a received one may be passed on to this client's own
    /// subscribers. `resolver` finds a subscriber's endpoint (the directory; the node's own).
    pub fn attach_node(&self, node: Arc<PeerNode>, resolver: Arc<dyn EndpointResolver>) {
        let _ = self.caller.set(node.caller().clone());
        let _ = self.node.set((node, resolver));
    }

    /// This client's subscribers for `zone`, without itself.
    fn subscribers(&self, zone: Option<&Zone>) -> Vec<ClientId> {
        match (self.node.get(), zone) {
            (Some((node, _)), Some(z)) => node.zone_subscriptions().subscribers(zone_key(z)).into_iter().filter(|&c| c != self.me).collect(),
            _ => Vec::new(),
        }
    }

    pub fn client_id(&self) -> ClientId {
        self.me
    }

    pub fn stats(&self) -> Stats {
        self.rules.lock().unwrap().stats()
    }

    /// Starts a message (an incident summary or an acknowledgement). It goes to every subscriber
    /// of its zone at this client (P5's zone subscriptions); with none, to up to fan-out clients
    /// of the zone. Returns the message, with the ID every hop will keep.
    pub async fn originate(&self, kind: ForwardKind, zone_scope: Zone, payload: Vec<u8>) -> ForwardMessage {
        let subscribers = self.subscribers(Some(&zone_scope));
        if !subscribers.is_empty() {
            // Remembered as seen like any start (no fan-out pick: every subscriber gets it).
            let (message, _) = self.rules.lock().unwrap().originate(kind, zone_scope, payload, &[], unix_ms());
            self.rules.lock().unwrap().record_sent(subscribers.len());
            self.log.write(DisseminationRow::originated(self.me, &message, &subscribers, unix_us()));
            self.push_to_subscribers(&message, subscribers);
            return message;
        }
        let peers = self.peers.candidates(Some(&zone_scope)).await;
        let ids: Vec<ClientId> = peers.iter().map(|p| p.client_id).collect();
        let (message, targets) = self.rules.lock().unwrap().originate(kind, zone_scope, payload, &ids, unix_ms());
        self.log.write(DisseminationRow::originated(self.me, &message, &targets, unix_us()));
        self.send(&message, &targets, &peers);
        message
    }

    /// A new message to every subscriber of its zone, in the background. Afterwards P5's table
    /// counts the failures and drops a subscriber after 2 failed pushes in a row.
    fn push_to_subscribers(&self, message: &ForwardMessage, subscribers: Vec<ClientId>) {
        let (Some(caller), Some((node, resolver)), Some(zone)) = (self.caller.get(), self.node.get(), message.zone_scope.as_ref()) else {
            return;
        };
        let (caller, node, resolver, key, msg) = (caller.clone(), node.clone(), resolver.clone(), zone_key(zone), message.clone());
        tokio::spawn(async move {
            let mut sends = tokio::task::JoinSet::new();
            for client in subscribers {
                let (caller, resolver, msg) = (caller.clone(), resolver.clone(), msg.clone());
                sends.spawn(async move {
                    let ok = match resolver.endpoint_of(client).await {
                        Some(endpoint) => matches!(caller.forward(&endpoint, client, msg).await, CallResult::Replied(_)),
                        None => false, // no known endpoint counts as a failed push (P5's rule)
                    };
                    (client, ok)
                });
            }
            let (mut delivered, mut failed) = (Vec::new(), Vec::new());
            while let Some(Ok((client, ok))) = sends.join_next().await {
                if ok {
                    delivered.push(client)
                } else {
                    resolver.forget(client);
                    failed.push(client)
                }
            }
            if !node.faults().is_disconnected() {
                node.zone_subscriptions().record(key, &delivered, &failed); // an offline sender blames nobody
            }
        });
    }

    /// A `Forward` arrived (first copy for this message_id, P5's cache dropped repeats).
    /// Decides, logs, delivers, and passes it on in the background, to up to fan-out of this
    /// client's own subscribers for the zone and the zone's clients.
    pub async fn handle_forward(&self, message: ForwardMessage) {
        let peers = self.peers.candidates(message.zone_scope.as_ref()).await;
        let mut ids: Vec<ClientId> = peers.iter().map(|p| p.client_id).collect();
        ids.extend(self.subscribers(message.zone_scope.as_ref()));
        // P5's Forward carries no sender: `None`. At worst a copy goes back to the client it
        // came from, which drops it as a repeat.
        let outcome = self.rules.lock().unwrap().on_receive(&message, None, &ids, unix_ms());
        self.log.write(DisseminationRow::received(self.me, &message, None, &outcome, unix_us()));
        if let Received::New { forward, targets } = outcome {
            let _ = self.delivered.send(message);
            if let Some(f) = forward {
                self.send(&f, &targets, &peers);
            }
        }
    }

    /// Sends `message` to each target in the background, through the node's caller. A target
    /// that is a subscriber outside `peers` is looked up with the resolver.
    fn send(&self, message: &ForwardMessage, targets: &[ClientId], peers: &[Peer]) {
        let Some(caller) = self.caller.get() else { return };
        let endpoints: HashMap<ClientId, &str> = peers.iter().map(|p| (p.client_id, p.endpoint.as_str())).collect();
        let resolver = self.node.get().map(|(_, r)| r.clone());
        for &target in targets {
            let known = endpoints.get(&target).map(|e| e.to_string());
            if known.is_none() && resolver.is_none() {
                continue;
            }
            let (caller, resolver, msg) = (caller.clone(), resolver.clone(), message.clone());
            let forget = resolver.clone();
            // Silence or refusal is fine: delivery is best effort, and the peer log records it.
            tokio::spawn(async move {
                let endpoint = match known {
                    Some(e) => Some(e),
                    None => match resolver {
                        Some(r) => r.endpoint_of(target).await,
                        None => None,
                    },
                };
                if let Some(endpoint) = endpoint {
                    if !matches!(caller.forward(&endpoint, target, msg).await, CallResult::Replied(_))
                        && let Some(r) = &forget
                    {
                        r.forget(target);
                    }
                }
            });
        }
    }
}

/// Wraps a client's handler: `Forward` goes to dissemination, everything else to `inner`.
pub struct WithDissemination {
    inner: Arc<dyn PeerHandler>,
    diss: Arc<Dissemination>,
}

impl WithDissemination {
    pub fn new(inner: Arc<dyn PeerHandler>, diss: Arc<Dissemination>) -> Self {
        WithDissemination { inner, diss }
    }
}

#[tonic::async_trait]
impl PeerHandler for WithDissemination {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        self.inner.request_resource(req).await
    }
    async fn renew(&self, req: pb::RenewRequest) -> pb::RenewReply {
        self.inner.renew(req).await
    }
    async fn release(&self, req: pb::ReleaseRequest) -> pb::ReleaseReply {
        self.inner.release(req).await
    }
    async fn on_update(&self, update: pb::Update) {
        self.inner.on_update(update).await
    }
    async fn forward(&self, msg: pb::ForwardMessage) {
        self.diss.handle_forward(msg).await
    }
}

fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn unix_us() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0)
}
