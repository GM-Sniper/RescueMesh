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
//! - Delivered messages (first copy of each) come out of the receiver returned by
//!   [`Dissemination::new`], for the application or the simulator to use.
//!
//! Wiring, for one client:
//! ```ignore
//! let log = Arc::new(DisseminationLog::open("results/run1/logs/dissemination-pc1.csv", "run1")?); // shared by every client in the process
//! let (diss, delivered) = Dissemination::new(client_id, Config::default(), peers, log);
//! let handler = Arc::new(WithDissemination::new(owner_handler, diss.clone()));
//! let node = PeerNode::start(peer_cfg, handler, resolver, peer_log).await?;
//! diss.attach(node.caller().clone());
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
use crate::peer::{PeerCaller, PeerHandler};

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
            log,
            delivered: tx,
        };
        (Arc::new(d), rx)
    }

    /// Connects the outgoing side to the client's peer node: `node.caller().clone()`, after
    /// `PeerNode::start`. Until then nothing is sent (received messages are still delivered).
    pub fn attach(&self, caller: Arc<PeerCaller>) {
        let _ = self.caller.set(caller);
    }

    pub fn client_id(&self) -> ClientId {
        self.me
    }

    pub fn stats(&self) -> Stats {
        self.rules.lock().unwrap().stats()
    }

    /// Starts a message (an incident summary or an acknowledgement) and sends it to up to
    /// fan-out peers. Returns the message, with the ID every hop will keep.
    pub async fn originate(&self, kind: ForwardKind, zone_scope: Zone, payload: Vec<u8>) -> ForwardMessage {
        let peers = self.peers.candidates(Some(&zone_scope)).await;
        let ids: Vec<ClientId> = peers.iter().map(|p| p.client_id).collect();
        let (message, targets) = self.rules.lock().unwrap().originate(kind, zone_scope, payload, &ids, unix_ms());
        self.log.write(DisseminationRow::originated(self.me, &message, &targets, unix_us()));
        self.send(&message, &targets, &peers);
        message
    }

    /// A `Forward` arrived (first copy for this message_id, P5's cache dropped repeats).
    /// Decides, logs, delivers, and passes it on in the background.
    pub async fn handle_forward(&self, message: ForwardMessage) {
        let peers = self.peers.candidates(message.zone_scope.as_ref()).await;
        let ids: Vec<ClientId> = peers.iter().map(|p| p.client_id).collect();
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

    /// Sends `message` to each target in the background, through the node's caller.
    fn send(&self, message: &ForwardMessage, targets: &[ClientId], peers: &[Peer]) {
        let Some(caller) = self.caller.get() else { return };
        let endpoints: HashMap<ClientId, &str> = peers.iter().map(|p| (p.client_id, p.endpoint.as_str())).collect();
        for &target in targets {
            let Some(endpoint) = endpoints.get(&target) else { continue };
            let (caller, endpoint, msg) = (caller.clone(), endpoint.to_string(), message.clone());
            // Silence or refusal is fine: delivery is best effort, and the peer log records it.
            tokio::spawn(async move { caller.forward(&endpoint, target, msg).await });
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
