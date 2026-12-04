//! Presence (P1, Phase 2): the client's side of the Discovery/Presence directory.
//!
//! `register` announces this client to the directory on all three cloud nodes at once, with one
//! request_id and one epoch. Each node keeps its own table (no node-to-node traffic), so the
//! client keeps the three copies in step by sending every change to all of them.
//!
//! Done rule (meeting list 4.5): the call is done as soon as ONE node answers OK, so a muted or
//! dead node never holds a client up. Every node that stayed silent (or answered "unavailable")
//! is sent the very same request again in the background until it answers, with growing waits
//! (2 s, 4 s, 8 s, ... up to 30 s), so it catches up whenever it comes back, however long it was
//! muted. This is the backup for the in-memory stand-in; the SeaweedFS directory has one shared
//! table, so there a node cannot fall behind.
//! Resending is safe: a node that already has it only moves the expiry. If no node answers at
//! all, `register` returns an error; `register_until_ok` (start and reconnect) keeps resending
//! the same request until one does.
//!
//! Reconnect: `spawn_reconnect_watch` registers again, with a new epoch, every time the client
//! comes back from a disconnect (Ziad's `FaultSwitch`).
//!
//! Presence: `spawn_heartbeats` sends a heartbeat to all three nodes every 10 s; each node keeps
//! the entry live for 30 s from its own receipt time, so 3 missed heartbeats expire it. A node
//! that answers UNKNOWN gets a Register again. `deregister` is the clean exit.
//!
//! Epoch: a new one (the client's clock in unix ms, always higher than the last) on start, on
//! reconnect and when the zone or offers change; it replaces the old entry and clears a suspect
//! label. Retries reuse the same epoch and request_id.
//!
//! Notes (the cloud mailbox for a client that was offline): every Register reply carries the
//! notes waiting for this client. Notes first: the new ones go to the `NoteHandler` (the lease
//! logic) before `register` returns, so the client catches up before it acts. Notes in the
//! slower nodes' replies are handled as they arrive. Duplicates from the three nodes are handled
//! once (`deliver`). A note is acked on all three nodes only after its handler returned (ack
//! after processing), with the same delivery rule as Register (`multicast`).
//!
//! Timing is the `[directory]` table of the cluster config: call_timeout_ms, retry_gap_ms,
//! retry_gap_max_ms.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{ClientId, NodeId};
use common::config::{ClientIdentity, DirectoryConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
use common::pb::{self, directory_client::DirectoryClient};
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::peer::{EndpointResolver, FaultSwitch, PeerLog, PeerLogRow};

/// A Register that at least one node accepted.
#[derive(Debug, Clone)]
pub struct Registered {
    pub request_id: String,
    pub epoch: u64,
    /// The node whose OK came first.
    pub answered_by: NodeId,
    /// How long that node will keep the entry without a refresh.
    pub expires_in_ms: u64,
    /// The new notes from that node's reply, already handled when this is returned (oldest
    /// first). Notes seen before are not repeated here.
    pub notes: Vec<pb::Note>,
}

/// A Query answered by the fastest node.
#[derive(Debug, Clone)]
pub struct Found {
    /// Live entries, non-suspects first, then by client_id (the node's fixed order).
    pub registrations: Vec<pb::Registration>,
    pub answered_by: NodeId,
    /// From sending to the first answer: the client-side discovery query latency (a metric).
    pub took: Duration,
}

/// Why a directory call did not go through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PresenceError {
    /// The client is disconnected (fault injection): nothing was sent.
    Disconnected,
    /// A node refused the request as invalid; retrying the same request cannot help.
    Invalid(String),
    /// No node answered OK in time.
    NoNode(String),
}

impl std::fmt::Display for PresenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PresenceError::Disconnected => write!(f, "client is disconnected"),
            PresenceError::Invalid(why) => write!(f, "refused: {why}"),
            PresenceError::NoNode(why) => write!(f, "no node answered: {why}"),
        }
    }
}

impl std::error::Error for PresenceError {}

/// One node's answer to one send.
enum Answer<R> {
    Ok(R),
    /// Silent, unavailable or unreachable: worth sending again.
    Retry(String),
    /// Refused as invalid: not worth sending again.
    Invalid(String),
}

/// A directory call that changes state, so it goes to all three nodes (`Presence::multicast`).
/// One impl per call: Register, AckNotes (later LeaveNote and ReportSuspect).
trait DirectoryCall: Clone + Send + Sync + 'static {
    type Reply: Send + 'static;
    /// The call's name in the log.
    const NAME: &'static str;
    /// The request_id, for the log ("" for Query, which has none).
    fn log_id(&self) -> String;
    fn send(
        self,
        client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send;
    // FLAG(P1 Ramy): P3's part of #77, in your file. The node now says when a call changed
    // nothing, and the call log writes it instead of `OK`: `OK_DUPLICATE` for LeaveNote and
    // AckNotes (the node had this call already), `OK_UNCHANGED` for ReportSuspect (nothing
    // changed, often because another client reported the same peer: not a repeat).
    /// The log's `result` for an OK reply (#77).
    fn ok_result(_reply: &Self::Reply) -> &'static str {
        "OK"
    }
}

impl DirectoryCall for pb::LeaveNoteRequest {
    const NAME: &'static str = "LeaveNote";
    fn log_id(&self) -> String {
        self.request_id.clone()
    }
    type Reply = pb::LeaveNoteReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.leave_note(self).await }
    }
    fn ok_result(reply: &Self::Reply) -> &'static str {
        if reply.duplicate { "OK_DUPLICATE" } else { "OK" }
    }
}

impl DirectoryCall for pb::ReportSuspectRequest {
    const NAME: &'static str = "ReportSuspect";
    fn log_id(&self) -> String {
        self.request_id.clone()
    }
    type Reply = pb::ReportSuspectReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.report_suspect(self).await }
    }
    fn ok_result(reply: &Self::Reply) -> &'static str {
        // `duplicate` here means "nothing changed" (already suspect, unknown or expired target,
        // or an old epoch), usually a report another client made first: not a repeat.
        if reply.duplicate { "OK_UNCHANGED" } else { "OK" }
    }
}

impl DirectoryCall for pb::PresenceHeartbeat {
    const NAME: &'static str = "Heartbeat";
    fn log_id(&self) -> String {
        format!("hb-{}-{}", self.epoch, self.seq) // a heartbeat has no request_id
    }
    type Reply = pb::PresenceReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.heartbeat(self).await }
    }
}

impl DirectoryCall for pb::DeregisterRequest {
    const NAME: &'static str = "Deregister";
    fn log_id(&self) -> String {
        self.request_id.clone()
    }
    type Reply = pb::DeregisterReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.deregister(self).await }
    }
}

impl DirectoryCall for pb::QueryRequest {
    const NAME: &'static str = "Query";
    fn log_id(&self) -> String {
        String::new()
    }
    type Reply = pb::QueryReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.query(self).await }
    }
}

impl DirectoryCall for pb::AckNotesRequest {
    const NAME: &'static str = "AckNotes";
    fn log_id(&self) -> String {
        self.request_id.clone()
    }
    type Reply = pb::AckNotesReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.ack_notes(self).await }
    }
    fn ok_result(reply: &Self::Reply) -> &'static str {
        if reply.duplicate { "OK_DUPLICATE" } else { "OK" }
    }
}

impl DirectoryCall for pb::RegisterRequest {
    const NAME: &'static str = "Register";
    fn log_id(&self) -> String {
        self.request_id.clone()
    }
    type Reply = pb::RegisterReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.register(self).await }
    }
}

/// What a note means to this client: the lease logic (owner side: someone needs my resource;
/// holder side: give a lease back). The middleware only delivers notes; this decides.
///
/// Called once per note (duplicates from the three nodes are filtered out), oldest first, and
/// before the client goes back to normal work after a Register. The note is acked to the cloud
/// only after `handle` returns, so a client that dies mid-way gets it again. That also means a
/// note can, rarely, come twice (e.g. a node that missed the ack), so handling must be safe to
/// repeat (meeting list 4.17).
#[tonic::async_trait]
pub trait NoteHandler: Send + Sync + 'static {
    async fn handle(&self, note: pb::Note);
}

/// Stand-in until the lease logic plugs in: takes every note and does nothing with it.
pub struct StandInNoteHandler;

#[tonic::async_trait]
impl NoteHandler for StandInNoteHandler {
    async fn handle(&self, _note: pb::Note) {}
}

/// A note this client has seen, remembered for the note lifetime: by then every node has
/// dropped it, so it cannot arrive again (bounded memory).
struct SeenNote {
    forget_at: Instant,
    /// false while the handler is still on it: another copy must neither be handled nor acked.
    handled: bool,
}

/// One cloud node: its ID, address (for the log) and connection.
#[derive(Clone)]
struct Target {
    id: NodeId,
    addr: String,
    client: DirectoryClient<Channel>,
}

/// Where one send's log row goes: the shared call log (if set), this client, the ID the row
/// carries, and whether this send is a background resend (the log's `repeat` column).
#[derive(Clone)]
struct Trace {
    log: Option<Arc<PeerLog>>,
    me: ClientId,
    id: String,
    resend: bool,
}

/// Whether background resends of one call should go on (e.g. "no newer Register yet").
type StillWanted = Arc<dyn Fn() -> bool + Send + Sync>;
/// What to do with an OK that arrives after the first one, in the background.
type LateOk<R> = Arc<dyn Fn(NodeId, R) + Send + Sync>;

/// Phase 2 fix 4: how long a peer that did not answer is tried last by this client.
pub const SILENT_FOR: Duration = Duration::from_secs(10);

pub struct Presence {
    /// Who the client is. Its `zone` is only the starting zone: the current one is `zone` below.
    identity: ClientIdentity,
    nodes: Vec<Target>,
    cfg: DirectoryConfig,
    faults: Arc<FaultSwitch>,
    /// Where the client is now, published with every Register. Changed by `move_to`.
    zone: Mutex<Zone>,
    /// What this client offers, published with every Register.
    offers: Mutex<Vec<pb::Offer>>,
    /// The epoch of the latest Register. Background retries of an older one stop once it moves.
    epoch: AtomicU64,
    /// What the notes mean (the lease logic).
    notes: Arc<dyn NoteHandler>,
    /// note_id -> seen. See `deliver`.
    seen_notes: Mutex<HashMap<String, SeenNote>>,
    /// The call log (`set_log`): one row per directory call to each node.
    log: OnceLock<Arc<PeerLog>>,
    /// The last presence heartbeat's seq (counts up across epochs; the nodes only compare it
    /// within one epoch).
    heartbeat_seq: AtomicU64,
    /// Set by `deregister` (a clean exit): no more heartbeats until the next Register.
    departed: AtomicBool,
    /// Other clients' endpoints from Query replies, kept for `ENDPOINT_TTL`, so contacting a
    /// peer again does not ask the cloud (and still works when the cloud cannot be reached).
    endpoints: Mutex<HashMap<ClientId, (String, Instant)>>,
    /// Phase 2 fix 4 (docs/phase2-fixes-after-run.md): peers that did not answer this client
    /// (`report_suspect`), and when. For `SILENT_FOR` they are tried last (`recently_silent`).
    silent: Mutex<HashMap<ClientId, Instant>>,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
}

/// How long a cached endpoint is used: one registration lease.
const ENDPOINT_TTL: Duration = Duration::from_secs(30);

/// What one heartbeat round got from the nodes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeartbeatRound {
    /// Nodes that moved the entry's expiry.
    pub ok: Vec<NodeId>,
    /// Nodes with no live entry for this epoch (expired, or they missed the Register).
    pub unknown: Vec<NodeId>,
    /// Nodes that answered IGNORED (a late copy), were silent, or failed.
    pub other: Vec<NodeId>,
    /// A node answered UNKNOWN, so the client registered again (same epoch).
    pub registered_again: bool,
}

impl Presence {
    /// Connections to every node (lazy: a node that is down is just a failed call later).
    /// Call it inside the tokio runtime.
    pub fn new(
        identity: ClientIdentity,
        nodes: &[(NodeId, &str)],
        cfg: DirectoryConfig,
        faults: Arc<FaultSwitch>,
        notes: Arc<dyn NoteHandler>,
    ) -> Result<Arc<Self>, tonic::transport::Error> {
        let mut clients = Vec::new();
        for &(id, addr) in nodes {
            let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
                .connect_timeout(cfg.call_timeout());
            clients.push(Target { id, addr: addr.to_string(), client: DirectoryClient::new(endpoint.connect_lazy()) });
        }
        Ok(Arc::new(Presence {
            zone: Mutex::new(identity.zone),
            identity,
            nodes: clients,
            cfg,
            faults,
            offers: Mutex::new(Vec::new()),
            epoch: AtomicU64::new(0),
            notes,
            seen_notes: Mutex::new(HashMap::new()),
            log: OnceLock::new(),
            heartbeat_seq: AtomicU64::new(0),
            departed: AtomicBool::new(false),
            endpoints: Mutex::new(HashMap::new()),
            silent: Mutex::new(HashMap::new()),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
        }))
    }

    /// Logs every directory call from now on: one row per call to each node in P5's peer-call
    /// log, with direction `cloud` (call, node ID and address, request_id, result, whether it was
    /// a background resend, latency). Gives the client-side discovery query latency and shows a
    /// resend to a silent node under the same request_id. A query keeps the fastest answer and
    /// cancels the other calls, so only the answering node's row is written. Only the first
    /// call of `set_log` counts.
    pub fn set_log(&self, log: Arc<PeerLog>) {
        let _ = self.log.set(log);
    }

    fn trace(&self, id: String, resend: bool) -> Trace {
        Trace { log: self.log.get().cloned(), me: self.identity.client_id, id, resend }
    }

    /// Replaces what this client offers. Takes effect with the next `register`.
    pub fn set_offers(&self, offers: Vec<pb::Offer>) {
        *self.offers.lock().unwrap() = offers;
    }

    /// Where the client is now.
    pub fn zone(&self) -> Zone {
        *self.zone.lock().unwrap()
    }

    /// Zone move (a Spec case): the client is now in `zone`. Registers right away with a new
    /// epoch, so the new zone replaces the old one on every node. If the client is disconnected,
    /// the zone still changes and goes out with the Register on reconnect.
    pub async fn move_to(self: &Arc<Self>, zone: Zone) -> Result<Registered, PresenceError> {
        *self.zone.lock().unwrap() = zone;
        self.register().await
    }

    /// The epoch of the latest Register (0 = never registered).
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// One presence heartbeat round (Contract, "Presence: heartbeat and lease"): the client's
    /// epoch and the next seq to all three nodes at once, each waiting at most the call timeout.
    /// No resends: the next round, 10 s later, is the retry. A node that answers UNKNOWN has no
    /// live entry for this epoch (it expired there, or the node missed the Register), so the
    /// client registers again with the same epoch: a node that has the entry treats it as a
    /// retry, the others take it, and the reply's notes are handled as usual. Nothing is sent
    /// before the first Register, after a Deregister, or while disconnected.
    pub async fn heartbeat_once(self: &Arc<Self>) -> HeartbeatRound {
        let mut round = HeartbeatRound::default();
        let epoch = self.epoch();
        if epoch == 0 || self.departed.load(Ordering::SeqCst) || self.faults.is_disconnected() {
            return round;
        }
        let beat = pb::PresenceHeartbeat {
            client_id: self.identity.client_id,
            epoch,
            seq: self.heartbeat_seq.fetch_add(1, Ordering::SeqCst) + 1,
        };
        let trace = self.trace(beat.log_id(), false);
        let mut calls = JoinSet::new();
        for t in &self.nodes {
            calls.spawn(call(t.clone(), beat.clone(), self.cfg, trace.clone()));
        }
        while let Some(joined) = calls.join_next().await {
            let Ok((id, answer)) = joined else { continue };
            match answer {
                Answer::Ok(reply) => match pb::PresenceStatus::try_from(reply.status) {
                    Ok(pb::PresenceStatus::Ok) => round.ok.push(id),
                    Ok(pb::PresenceStatus::Unknown) => round.unknown.push(id),
                    _ => round.other.push(id),
                },
                _ => round.other.push(id),
            }
        }
        round.ok.sort_unstable();
        round.unknown.sort_unstable();
        round.other.sort_unstable();
        if !round.unknown.is_empty() && self.epoch() == epoch {
            round.registered_again = self.send(self.request(epoch)).await.is_ok();
        }
        round
    }

    /// Background task: a heartbeat round every `heartbeat_interval` (10 s), for as long as the
    /// handle lives (abort it when the client stops). Each node moves the entry's expiry to its
    /// own receipt time + 30 s, so 3 missed rounds expire the entry.
    pub fn spawn_heartbeats(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(this.cfg.heartbeat_interval());
            tick.tick().await; // the first tick is immediate; the Register just did that job
            loop {
                tick.tick().await;
                this.heartbeat_once().await;
            }
        })
    }

    /// Deregister (a clean exit): every node removes this client's entry, and the heartbeats
    /// stop. Same delivery rule as Register: done at the first OK; silent nodes get it again in
    /// the background (for the note lifetime, or until the client registers again). A later
    /// Register brings the client back. Nothing is sent while disconnected (its entry then
    /// expires on its own within one lease).
    pub async fn deregister(self: &Arc<Self>) -> Result<(), PresenceError> {
        self.departed.store(true, Ordering::SeqCst);
        let epoch = self.epoch();
        if epoch == 0 {
            return Ok(()); // never registered
        }
        if self.faults.is_disconnected() {
            return Err(PresenceError::Disconnected);
        }
        let request = pb::DeregisterRequest {
            request_id: Uuid::new_v4().to_string(),
            client_id: self.identity.client_id,
            epoch,
        };
        let this = self.clone();
        let started = Instant::now();
        let lifetime = Duration::from_millis(self.cfg.note_lifetime_ms);
        let wanted: StillWanted =
            Arc::new(move || this.departed.load(Ordering::SeqCst) && started.elapsed() < lifetime);
        self.multicast(request, wanted, Arc::new(|_, _| {}), true).await.map(|_| ())
    }

    /// Query (read-only: who is online, optionally in one zone, with one capability, or one
    /// client). Sent to all three nodes at once; the first answer is used and the other calls
    /// are dropped. A read changes nothing, so no election, request_id or resends are needed,
    /// and a muted node never costs the timeout. The price is 3x cloud load per query (open
    /// question 2.5 for the professor). Nodes may differ slightly (one may be behind), which is
    /// fine: the directory is a hint, the owner's own answer is the truth.
    pub async fn query(&self, request: pb::QueryRequest) -> Result<Found, PresenceError> {
        if self.faults.is_disconnected() {
            return Err(PresenceError::Disconnected);
        }
        let started = Instant::now();
        let mut calls = JoinSet::new();
        // A query has no request_id; the log gets a fresh one so its three rows can be grouped.
        let trace = self.trace(Uuid::new_v4().to_string(), false);
        for t in &self.nodes {
            calls.spawn(call(t.clone(), request.clone(), self.cfg, trace.clone()));
        }
        let mut last_error = String::from("no nodes configured");
        while let Some(joined) = calls.join_next().await {
            let Ok((id, answer)) = joined else { continue }; // a call task panicked
            match answer {
                Answer::Ok(reply) => {
                    self.remember_endpoints(&reply.registrations);
                    // Returning drops `calls`, which cancels the slower ones.
                    return Ok(Found { registrations: reply.registrations, answered_by: id, took: started.elapsed() });
                }
                Answer::Retry(why) => last_error = format!("node {id}: {why}"),
                // Invalid on one node is invalid on all: no point waiting for the others.
                Answer::Invalid(why) => return Err(PresenceError::Invalid(why)),
            }
        }
        Err(PresenceError::NoNode(last_error))
    }

    /// This client's ID.
    pub fn client_id(&self) -> ClientId {
        self.identity.client_id
    }

    /// ReportSuspect: tell the cloud that `target` did not answer within the contact timeout,
    /// so other clients try it last. Sent in the background (the caller moves on to its next
    /// candidate at once) to all three nodes with the usual delivery rule; nothing is sent
    /// while disconnected.
    /// `epoch` is the target's registration as seen in the Query (D-04): if the target has
    /// registered again since (a restart), the node ignores this report, so a fresh entry is
    /// not flagged. 0 = whatever entry is current.
    pub fn report_suspect(self: &Arc<Self>, target: ClientId, epoch: u64) {
        self.forget_endpoint(target); // it was silent: ask the directory again next time
        self.note_silent(target); // fix 4: and try it last for a while
        let request = pb::ReportSuspectRequest {
            request_id: Uuid::new_v4().to_string(),
            reporter: self.identity.client_id,
            target,
            epoch,
        };
        self.in_background(request);
    }

    /// Fix 4: `target` did not answer this client just now.
    pub fn note_silent(&self, target: ClientId) {
        let mut silent = self.silent.lock().unwrap();
        let now = Instant::now();
        silent.retain(|_, at| now.duration_since(*at) < SILENT_FOR); // keep the map small
        silent.insert(target, now);
    }

    /// Fix 4: `target` did not answer this client in the last `SILENT_FOR`. The directory's
    /// registration lease (30 s) is how long the cloud takes to drop a crashed client; this is
    /// the client's own, shorter memory of it. Only the order changes: a silent peer is still
    /// tried, after the others.
    pub fn recently_silent(&self, target: ClientId) -> bool {
        self.silent.lock().unwrap().get(&target).is_some_and(|at| at.elapsed() < SILENT_FOR)
    }

    /// LeaveNote: a note for a client that is offline, delivered in its next Register reply.
    /// The sender fills note_id, to, from, kind and the kind's fields; the node stamps the times.
    /// Sent in the background, like `report_suspect`.
    pub fn leave_note(self: &Arc<Self>, note: pb::Note) {
        let request = pb::LeaveNoteRequest { request_id: Uuid::new_v4().to_string(), note: Some(note) };
        self.in_background(request);
    }

    /// Sends a state-changing call to all three nodes without waiting for it (done at the first
    /// OK, silent nodes resent to for the note lifetime: a suspect report or a note is about
    /// now, so there is no point delivering it later). Nothing is sent while disconnected.
    fn in_background<C: DirectoryCall>(self: &Arc<Self>, request: C) {
        if self.faults.is_disconnected() {
            return;
        }
        let this = self.clone();
        let started = Instant::now();
        let lifetime = Duration::from_millis(self.cfg.note_lifetime_ms);
        tokio::spawn(async move {
            let wanted: StillWanted = Arc::new(move || started.elapsed() < lifetime);
            let _ = this.multicast(request, wanted, Arc::new(|_, _| {}), true).await;
        });
    }

    /// The endpoint ("host:port") of `client_id`: from the cache if it is younger than
    /// `ENDPOINT_TTL`, else from the directory. None if it is not registered (or expired), if
    /// no node answered, or if this client is disconnected (the cache is not used then either).
    /// Never panics.
    pub async fn endpoint_of(&self, client_id: ClientId) -> Option<String> {
        if self.faults.is_disconnected() {
            return None;
        }
        if let Some((endpoint, seen)) = self.endpoints.lock().unwrap().get(&client_id)
            && seen.elapsed() < ENDPOINT_TTL
        {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Some(endpoint.clone());
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        self.forget_endpoint(client_id);
        let found = self.query(pb::QueryRequest { client_id, ..Default::default() }).await.ok()?;
        found.registrations.into_iter().find(|r| r.client_id == client_id).map(|r| r.endpoint)
    }

    /// Drops a cached endpoint: call it when that client did not answer.
    pub fn forget_endpoint(&self, client_id: ClientId) {
        self.endpoints.lock().unwrap().remove(&client_id);
    }

    /// (hits, misses) of the endpoint cache since this client started.
    pub fn endpoint_cache_counts(&self) -> (u64, u64) {
        (self.cache_hits.load(Ordering::Relaxed), self.cache_misses.load(Ordering::Relaxed))
    }

    fn remember_endpoints(&self, registrations: &[pb::Registration]) {
        let now = Instant::now();
        let mut cache = self.endpoints.lock().unwrap();
        for r in registrations {
            cache.insert(r.client_id, (r.endpoint.clone(), now));
        }
    }

    /// Registers with a NEW epoch (start, reconnect, zone or offer change) on all nodes.
    /// Returns at the first OK; see the module comment for the rest.
    pub async fn register(self: &Arc<Self>) -> Result<Registered, PresenceError> {
        if self.faults.is_disconnected() {
            return Err(PresenceError::Disconnected);
        }
        let request = self.request(self.next_epoch());
        self.send(request).await
    }

    /// Sends one Register to every node; done at the first OK (see `multicast`). Notes first:
    /// the notes in that reply are handled before this returns, so the client catches up before
    /// it acts. Notes in the slower nodes' replies (a note only they have) are handled as those
    /// replies arrive.
    async fn send(self: &Arc<Self>, mut request: pb::RegisterRequest) -> Result<Registered, PresenceError> {
        self.departed.store(false, Ordering::SeqCst); // registered again: heartbeats resume
        let mut handled_on_the_way = Vec::new();
        loop {
            let this = self.clone();
            let epoch = request.epoch;
            let wanted: StillWanted = Arc::new(move || this.epoch() == epoch);
            let this = self.clone();
            let late: LateOk<pb::RegisterReply> = Arc::new(move |_, reply| {
                if reply.stale && this.epoch() == epoch {
                    // A slower node holds a newer registration of this client: jump above it.
                    this.raise_epoch_above(reply.stored_epoch);
                    tokio::spawn(this.clone().register_in_background());
                }
                if !reply.notes.is_empty() {
                    let this = this.clone();
                    tokio::spawn(async move { this.deliver(reply.notes).await });
                }
            });
            // If nobody answers, no background resends: `register_until_ok` resends the whole
            // request itself, so the two never send it twice.
            let (id, reply) = self.multicast(request.clone(), wanted, late, false).await?;
            let mut notes = self.deliver(reply.notes).await;
            if reply.stale {
                // STALE (D-09): the node holds a newer epoch for this client (its clock went
                // back after a restart, or a late copy met a Deregister tombstone). Nothing was
                // written. Register again above the stored epoch: that node cannot answer
                // STALE to it again, so this ends.
                self.raise_epoch_above(reply.stored_epoch);
                handled_on_the_way.append(&mut notes);
                request = self.request(self.next_epoch());
                continue;
            }
            handled_on_the_way.append(&mut notes);
            return Ok(Registered {
                request_id: request.request_id,
                epoch: request.epoch,
                answered_by: id,
                expires_in_ms: reply.expires_in_ms,
                notes: handled_on_the_way,
            });
        }
    }

    /// `register` as a boxed task, for a late STALE reply (a boxed future breaks the type cycle
    /// register -> send -> its late-reply callback -> register).
    fn register_in_background(self: Arc<Self>) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            let _ = self.register().await;
        })
    }

    /// Notes from one Register reply: each new one goes to the handler (oldest first), then all
    /// of them are acked to the three nodes. Returns the notes it handled.
    ///
    /// The three nodes hold copies of the same notes, so most notes arrive two or three times.
    /// A note seen before is not handled again; if it was already handled, it is acked again
    /// (the node it came from may have missed the first ack, e.g. it was muted); if its handler
    /// is still running, it is left alone (that run acks it).
    async fn deliver(self: &Arc<Self>, notes: Vec<pb::Note>) -> Vec<pb::Note> {
        let now = Instant::now();
        let mut fresh = Vec::new();
        let mut ack_again = Vec::new();
        {
            let mut seen = self.seen_notes.lock().unwrap();
            seen.retain(|_, s| s.forget_at > now);
            for note in notes {
                match seen.get(&note.note_id) {
                    None => {
                        let forget_at = now + Duration::from_millis(self.cfg.note_lifetime_ms);
                        seen.insert(note.note_id.clone(), SeenNote { forget_at, handled: false });
                        fresh.push(note);
                    }
                    Some(s) if s.handled => ack_again.push(note.note_id),
                    Some(_) => {} // being handled right now
                }
            }
        }
        for note in &fresh {
            self.notes.handle(note.clone()).await;
            if let Some(s) = self.seen_notes.lock().unwrap().get_mut(&note.note_id) {
                s.handled = true;
            }
        }
        let mut done: Vec<String> = fresh.iter().map(|n| n.note_id.clone()).collect();
        done.extend(ack_again);
        if !done.is_empty() {
            let this = self.clone();
            tokio::spawn(async move { this.ack(done).await });
        }
        fresh
    }

    /// AckNotes for `note_ids` on all three nodes, done at the first OK. Silent nodes are resent
    /// to until they answer, but only for the note lifetime: after that the notes are gone from
    /// every node anyway. Nothing is sent while disconnected: the notes come back with the
    /// Register on reconnect and are acked then.
    async fn ack(self: Arc<Self>, note_ids: Vec<String>) {
        if self.faults.is_disconnected() {
            return;
        }
        let request = pb::AckNotesRequest {
            request_id: Uuid::new_v4().to_string(),
            client_id: self.identity.client_id,
            note_ids,
        };
        let started = Instant::now();
        let lifetime = Duration::from_millis(self.cfg.note_lifetime_ms);
        let wanted: StillWanted = Arc::new(move || started.elapsed() < lifetime);
        let _ = self.multicast(request, wanted, Arc::new(|_, _| {}), true).await;
    }

    /// The delivery rule for every directory call that changes state: send `request` to all
    /// nodes at once and return at the first OK, so a muted or dead node never holds the client
    /// up. Nodes that have not answered OK by then are followed up in the background
    /// (`follow_up`); an OK that arrives later goes to `late`. A node that refuses the request
    /// as invalid ends the call with `Invalid`. If no node answers OK, the result is `NoNode`,
    /// and the silent nodes are followed up only if `resend_if_none`.
    async fn multicast<C: DirectoryCall>(
        self: &Arc<Self>,
        request: C,
        wanted: StillWanted,
        late: LateOk<C::Reply>,
        resend_if_none: bool,
    ) -> Result<(NodeId, C::Reply), PresenceError> {
        let mut calls = JoinSet::new();
        let trace = self.trace(request.log_id(), false);
        for t in &self.nodes {
            calls.spawn(call(t.clone(), request.clone(), self.cfg, trace.clone()));
        }
        let mut retry: Vec<NodeId> = Vec::new();
        let mut last_error = String::from("no nodes configured");
        while let Some(joined) = calls.join_next().await {
            let Ok((id, answer)) = joined else { continue }; // a call task panicked
            match answer {
                Answer::Ok(reply) => {
                    // Done. The calls still running finish in the background.
                    let this = self.clone();
                    tokio::spawn(async move { this.follow_up(calls, retry, request, wanted, late).await });
                    return Ok((id, reply));
                }
                Answer::Retry(why) => {
                    retry.push(id);
                    last_error = format!("node {id}: {why}");
                }
                Answer::Invalid(why) => return Err(PresenceError::Invalid(why)),
            }
        }
        if resend_if_none {
            let this = self.clone();
            tokio::spawn(async move { this.follow_up(JoinSet::new(), retry, request, wanted, late).await });
        }
        Err(PresenceError::NoNode(last_error))
    }

    /// For start and reconnect: registers with a new epoch and, while no node answers, resends
    /// the very same request until one does (waits growing from `retry_gap` to `retry_gap_max`). Gives up only if the client is
    /// disconnected, a node refuses the request as invalid, or a newer Register replaced it.
    pub async fn register_until_ok(self: &Arc<Self>) -> Result<Registered, PresenceError> {
        if self.faults.is_disconnected() {
            return Err(PresenceError::Disconnected);
        }
        let request = self.request(self.next_epoch());
        let mut gap = self.cfg.retry_gap();
        loop {
            match self.send(request.clone()).await {
                Err(PresenceError::NoNode(why)) => {
                    tokio::time::sleep(gap).await;
                    gap = self.cfg.next_retry_gap(gap);
                    if self.faults.is_disconnected() {
                        return Err(PresenceError::Disconnected);
                    }
                    if self.epoch() != request.epoch {
                        return Err(PresenceError::NoNode(format!("{why}; replaced by a newer Register")));
                    }
                }
                done => return done,
            }
        }
    }

    /// Background task: every time the client comes back from a disconnect, registers again
    /// with a new epoch (`register_until_ok`), which handles the notes that waited, and then
    /// calls `on_registered`: the place to resume normal work.
    pub fn spawn_reconnect_watch<F>(self: &Arc<Self>, on_registered: F) -> tokio::task::JoinHandle<()>
    where
        F: Fn(Registered) + Send + Sync + 'static,
    {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                // Woken by the switch itself (any disconnect, including a kill), so even a very
                // short disconnect is seen.
                this.faults.wait_until_disconnected().await;
                this.faults.wait_while_disconnected().await;
                if let Ok(done) = this.register_until_ok().await {
                    on_registered(done);
                }
                // Disconnected again before any node answered: the loop waits for the next reconnect.
            }
        })
    }

    /// Background: waits for the calls still running, then resends `request` to every node that
    /// did not answer OK until it does: no fixed count, so a node muted for any length catches up
    /// once its mute ends. The wait starts at `retry_gap` and doubles up to `retry_gap_max`, so a
    /// node that stays dead costs one small call per that period. Every OK that arrives here goes
    /// to `late`. Stops for a node once it answers (OK or invalid), and for everyone once the
    /// call is no longer `wanted` (e.g. a newer Register replaced it) or the client is
    /// disconnected (it registers again on reconnect).
    async fn follow_up<C: DirectoryCall>(
        self: Arc<Self>,
        mut running: JoinSet<(NodeId, Answer<C::Reply>)>,
        mut retry: Vec<NodeId>,
        request: C,
        wanted: StillWanted,
        late: LateOk<C::Reply>,
    ) {
        let sort = |joined: Result<(NodeId, Answer<C::Reply>), tokio::task::JoinError>, retry: &mut Vec<NodeId>| {
            match joined {
                Ok((id, Answer::Ok(reply))) => late(id, reply),
                Ok((id, Answer::Retry(_))) => retry.push(id),
                _ => {} // refused as invalid, or a panicked task: not resent
            }
        };
        while let Some(joined) = running.join_next().await {
            sort(joined, &mut retry);
        }
        let mut gap = self.cfg.retry_gap();
        while !retry.is_empty() {
            tokio::time::sleep(gap).await;
            gap = self.cfg.next_retry_gap(gap);
            if !wanted() || self.faults.is_disconnected() {
                return; // replaced, or offline: nothing to catch up on
            }
            let mut calls = JoinSet::new();
            let trace = self.trace(request.log_id(), true);
            for t in self.nodes.iter().filter(|t| retry.contains(&t.id)) {
                calls.spawn(call(t.clone(), request.clone(), self.cfg, trace.clone()));
            }
            retry.clear();
            while let Some(joined) = calls.join_next().await {
                sort(joined, &mut retry);
            }
        }
    }

    /// A Register for `epoch` with a fresh request_id, from the identity, current zone and offers.
    fn request(&self, epoch: u64) -> pb::RegisterRequest {
        pb::RegisterRequest {
            request_id: Uuid::new_v4().to_string(),
            client_id: self.identity.client_id,
            role: self.identity.role.clone(),
            zone: Some(zone_to_pb(self.zone())),
            endpoint: self.identity.listen_addr.clone(),
            offers: self.offers.lock().unwrap().clone(),
            epoch,
        }
    }

    /// The client's clock in unix ms, but always higher than the last epoch used (two Registers
    /// in the same millisecond, or a clock that stepped back).
    /// The next epoch will be above `stored` (a node answered STALE with it).
    fn raise_epoch_above(&self, stored: u64) {
        self.epoch.fetch_max(stored, Ordering::SeqCst);
    }

    fn next_epoch(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
        let mut last = self.epoch.load(Ordering::SeqCst);
        loop {
            let next = now.max(last + 1);
            match self.epoch.compare_exchange(last, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return next,
                Err(seen) => last = seen, // another Register took one at the same time
            }
        }
    }
}

/// The peer side's `EndpointResolver` (P5's subscriptions: "where do I push to client X?"),
/// answered from the directory. The `PeerNode` needs a resolver when it starts, and the
/// `Presence` needs the node's fault switch, so this is made first, empty, and given the
/// `Presence` afterwards with `set`. Until then (and on any failure) it answers None, which the
/// push counts as a failed push; it never panics.
#[derive(Default)]
pub struct DirectoryResolver(OnceLock<Arc<Presence>>);

impl DirectoryResolver {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Connects the resolver to the directory. Only the first call counts.
    pub fn set(&self, presence: Arc<Presence>) {
        let _ = self.0.set(presence);
    }
}

#[tonic::async_trait]
impl EndpointResolver for DirectoryResolver {
    async fn endpoint_of(&self, client_id: u32) -> Option<String> {
        self.0.get()?.endpoint_of(client_id).await
    }

    fn forget(&self, client_id: u32) {
        if let Some(presence) = self.0.get() {
            presence.forget_endpoint(client_id);
        }
    }
}

/// One send to one node, limited to `call_timeout`, with one row in the call log.
async fn call<C: DirectoryCall>(
    target: Target,
    request: C,
    cfg: DirectoryConfig,
    trace: Trace,
) -> (NodeId, Answer<C::Reply>) {
    let started = Instant::now();
    let (answer, result) = match tokio::time::timeout(cfg.call_timeout(), request.send(target.client)).await {
        Err(_) => (Answer::Retry("no reply in time".into()), "SILENT".to_string()),
        Ok(Ok(reply)) => {
            let reply = reply.into_inner();
            let result = C::ok_result(&reply);
            (Answer::Ok(reply), result.to_string())
        }
        Ok(Err(status)) if status.code() == tonic::Code::InvalidArgument => {
            (Answer::Invalid(status.message().to_string()), "FAILED:InvalidArgument".to_string())
        }
        Ok(Err(status)) => (
            Answer::Retry(format!("{:?}: {}", status.code(), status.message())),
            format!("FAILED:{:?}", status.code()),
        ),
    };
    if let Some(log) = &trace.log {
        log.record(PeerLogRow {
            attempt: 0, // cloud rows: not counted (resends are marked in `repeat`)
            client_id: trace.me,
            direction: "cloud",
            call: C::NAME,
            peer_client: target.id,
            peer_addr: target.addr,
            message_id: trace.id,
            result,
            repeat: trace.resend,
            latency_us: started.elapsed().as_micros() as u64,
        });
    }
    (target.id, answer)
}

/// Test support shared with `acquire`'s tests: fake directory nodes on localhost.
#[cfg(test)]
pub(crate) mod tests {
    use common::pb::directory_server::{Directory, DirectoryServer};
    use tonic::{Request, Response, Status};

    use super::*;

    /// How a fake node answers Register.
    #[derive(Clone, Copy)]
    pub(crate) enum Mode {
        Ok,
        /// Silent for the first `n` Registers (sleeps past the client's timeout), then OK.
        SilentFirst(usize),
        /// Answers every Register after this many ms (within the client's timeout).
        Slow(u64),
        Invalid,
    }

    /// A stand-in Directory node: records every Register and AckNotes it receives, and keeps
    /// notes for the client until they are acked, like a real node.
    pub(crate) struct FakeState {
        mode: Mode,
        /// The first this many AckNotes are silent.
        ack_silent_first: usize,
        /// true = acks are recorded but the notes stay (a node whose ack was lost).
        keep_acked: bool,
        notes: Mutex<Vec<pb::Note>>,
        registers: Mutex<Vec<pb::RegisterRequest>>,
        acks: Mutex<Vec<pb::AckNotesRequest>>,
        /// What a Query returns (filtered by client_id), and how many Queries came in.
        listing: Mutex<Vec<pb::Registration>>,
        queries: Mutex<usize>,
        /// ReportSuspect and LeaveNote calls received.
        pub(crate) suspects: Mutex<Vec<pb::ReportSuspectRequest>>,
        pub(crate) left_notes: Mutex<Vec<pb::LeaveNoteRequest>>,
        /// Heartbeats and Deregisters received, and the status heartbeats are answered with.
        heartbeats: Mutex<Vec<pb::PresenceHeartbeat>>,
        deregisters: Mutex<Vec<pb::DeregisterRequest>>,
        heartbeat_answer: Mutex<pb::PresenceStatus>,
        /// An epoch this node already holds for the client: a lower Register is answered STALE.
        held_epoch: Mutex<u64>,
    }

    impl FakeState {
        pub(crate) fn new(mode: Mode) -> Self {
            FakeState {
                mode,
                ack_silent_first: 0,
                keep_acked: false,
                notes: Mutex::new(Vec::new()),
                registers: Mutex::new(Vec::new()),
                acks: Mutex::new(Vec::new()),
                listing: Mutex::new(Vec::new()),
                queries: Mutex::new(0),
                suspects: Mutex::new(Vec::new()),
                left_notes: Mutex::new(Vec::new()),
                heartbeats: Mutex::new(Vec::new()),
                deregisters: Mutex::new(Vec::new()),
                heartbeat_answer: Mutex::new(pb::PresenceStatus::Ok),
                held_epoch: Mutex::new(0),
            }
        }

        /// This node already holds this epoch for the client (a registration from before a
        /// clock step back): lower Registers are answered STALE with it.
        fn holding_epoch(self, epoch: u64) -> Self {
            *self.held_epoch.lock().unwrap() = epoch;
            self
        }

        /// This node lists exactly these registrations.
        pub(crate) fn registrations(self, regs: Vec<pb::Registration>) -> Self {
            *self.listing.lock().unwrap() = regs;
            self
        }

        /// This node lists these clients, each at "10.0.0.<last 2 digits>:6000".
        fn listing(self, ids: &[u32]) -> Self {
            *self.listing.lock().unwrap() = ids
                .iter()
                .map(|&id| pb::Registration { client_id: id, endpoint: format!("10.0.0.{}:6000", id % 100), ..Default::default() })
                .collect();
            self
        }

        fn queries(&self) -> usize {
            *self.queries.lock().unwrap()
        }

        fn with_notes(self, ids: &[&str]) -> Self {
            *self.notes.lock().unwrap() = ids.iter().map(|id| note(id)).collect();
            self
        }

        /// This node holds exactly these notes for the client (P3's offline tests use it).
        pub(crate) fn with_these_notes(self, notes: Vec<pb::Note>) -> Self {
            *self.notes.lock().unwrap() = notes;
            self
        }

        fn registers(&self) -> usize {
            self.registers.lock().unwrap().len()
        }

        /// Every note_id acked to this node, in order (P3's offline tests use it too).
        pub(crate) fn acked(&self) -> Vec<String> {
            self.acks.lock().unwrap().iter().flat_map(|a| a.note_ids.clone()).collect()
        }
    }

    struct FakeNode(Arc<FakeState>);

    #[tonic::async_trait]
    impl Directory for FakeNode {
        async fn register(&self, r: Request<pb::RegisterRequest>) -> Result<Response<pb::RegisterReply>, Status> {
            let req = r.into_inner();
            let n = {
                let mut got = self.0.registers.lock().unwrap();
                got.push(req.clone());
                got.len()
            };
            match self.0.mode {
                Mode::SilentFirst(k) if n <= k => tokio::time::sleep(Duration::from_secs(5)).await,
                Mode::Slow(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                Mode::Invalid => return Err(Status::invalid_argument("bad zone")),
                _ => {}
            }
            let notes = self.0.notes.lock().unwrap().clone();
            let held = *self.0.held_epoch.lock().unwrap();
            if req.epoch < held {
                return Ok(Response::new(pb::RegisterReply { stale: true, stored_epoch: held, notes, ..Default::default() }));
            }
            *self.0.held_epoch.lock().unwrap() = req.epoch;
            Ok(Response::new(pb::RegisterReply { expires_in_ms: 1_800_000, notes, stored_epoch: req.epoch, ..Default::default() }))
        }
        async fn ack_notes(&self, r: Request<pb::AckNotesRequest>) -> Result<Response<pb::AckNotesReply>, Status> {
            let ack = r.into_inner();
            let n = {
                let mut got = self.0.acks.lock().unwrap();
                got.push(ack.clone());
                got.len()
            };
            if n <= self.0.ack_silent_first {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            if !self.0.keep_acked {
                self.0.notes.lock().unwrap().retain(|note| !ack.note_ids.contains(&note.note_id));
            }
            // Like the node (#77): a repeat if every listed note was acked before.
            let acks = self.0.acks.lock().unwrap();
            let earlier = &acks[..acks.len() - 1];
            let duplicate = ack.note_ids.iter().all(|id| earlier.iter().any(|a| a.note_ids.contains(id)));
            Ok(Response::new(pb::AckNotesReply { duplicate }))
        }
        async fn query(&self, r: Request<pb::QueryRequest>) -> Result<Response<pb::QueryReply>, Status> {
            let q = r.into_inner();
            let n = {
                let mut count = self.0.queries.lock().unwrap();
                *count += 1;
                *count
            };
            match self.0.mode {
                Mode::SilentFirst(k) if n <= k => tokio::time::sleep(Duration::from_secs(5)).await,
                Mode::Slow(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                Mode::Invalid => return Err(Status::invalid_argument("bad zone")),
                _ => {}
            }
            let registrations = self
                .0
                .listing
                .lock()
                .unwrap()
                .iter()
                .filter(|r| q.client_id == 0 || r.client_id == q.client_id)
                .cloned()
                .collect();
            Ok(Response::new(pb::QueryReply { registrations }))
        }
        async fn report_suspect(
            &self,
            r: Request<pb::ReportSuspectRequest>,
        ) -> Result<Response<pb::ReportSuspectReply>, Status> {
            let report = r.into_inner();
            let mut seen = self.0.suspects.lock().unwrap();
            // Like the node (#77): nothing changes for a target already reported at that epoch.
            let duplicate = seen.iter().any(|s| (s.target, s.epoch) == (report.target, report.epoch));
            seen.push(report);
            Ok(Response::new(pb::ReportSuspectReply { duplicate }))
        }
        async fn leave_note(&self, r: Request<pb::LeaveNoteRequest>) -> Result<Response<pb::LeaveNoteReply>, Status> {
            let req = r.into_inner();
            let mut left = self.0.left_notes.lock().unwrap();
            // Like the node (#77): create-if-absent on note_id, so a repeat stores nothing.
            let id = |r: &pb::LeaveNoteRequest| r.note.as_ref().map(|n| n.note_id.clone());
            let duplicate = left.iter().any(|l| id(l) == id(&req));
            left.push(req);
            Ok(Response::new(pb::LeaveNoteReply { duplicate }))
        }
        async fn heartbeat(&self, r: Request<pb::PresenceHeartbeat>) -> Result<Response<pb::PresenceReply>, Status> {
            self.0.heartbeats.lock().unwrap().push(r.into_inner());
            let status = *self.0.heartbeat_answer.lock().unwrap() as i32;
            Ok(Response::new(pb::PresenceReply { status, expires_in_ms: 30_000 }))
        }
        async fn deregister(&self, r: Request<pb::DeregisterRequest>) -> Result<Response<pb::DeregisterReply>, Status> {
            self.0.deregisters.lock().unwrap().push(r.into_inner());
            Ok(Response::new(pb::DeregisterReply {}))
        }
        async fn update_assignment(
            &self,
            _: Request<pb::AssignmentUpdate>,
        ) -> Result<Response<pb::AssignmentUpdateReply>, Status> {
            Ok(Response::new(pb::AssignmentUpdateReply {}))
        }
    }

    fn note(id: &str) -> pb::Note {
        pb::Note { note_id: id.into(), to: 10_001, from: 10_009, ..Default::default() }
    }

    /// Records the notes it handles; can take a while per note, and notes how many acks the
    /// watched nodes had received when each note was being handled.
    #[derive(Default)]
    struct Recorder {
        handled: Mutex<Vec<String>>,
        delay: Duration,
        watch: Vec<Arc<FakeState>>,
        acks_while_handling: Mutex<Vec<usize>>,
    }

    impl Recorder {
        fn handled(&self) -> Vec<String> {
            self.handled.lock().unwrap().clone()
        }
    }

    #[tonic::async_trait]
    impl NoteHandler for Recorder {
        async fn handle(&self, note: pb::Note) {
            let acks = || -> usize { self.watch.iter().map(|f| f.acks.lock().unwrap().len()).sum() };
            self.acks_while_handling.lock().unwrap().push(acks());
            tokio::time::sleep(self.delay).await;
            self.acks_while_handling.lock().unwrap().push(acks());
            self.handled.lock().unwrap().push(note.note_id);
        }
    }

    /// Short timings so the tests run fast.
    pub(crate) fn fast() -> DirectoryConfig {
        DirectoryConfig { call_timeout_ms: 200, retry_gap_ms: 50, retry_gap_max_ms: 100, heartbeat_interval_ms: 50, ..Default::default() }
    }

    fn identity() -> ClientIdentity {
        ClientIdentity::new(10_001, "hospital", Zone::new(2, 3), "127.0.0.1:60001").unwrap()
    }

    /// Starts one fake node per state on a free port, and a Presence over them.
    pub(crate) async fn start(states: Vec<Arc<FakeState>>, handler: Arc<dyn NoteHandler>) -> (Arc<Presence>, Vec<Arc<FakeState>>, Arc<FaultSwitch>) {
        let faults = Arc::new(FaultSwitch::new());
        let p = start_with(&states, handler, faults.clone()).await;
        (p, states, faults)
    }

    /// Like `start`, with a given fault switch (e.g. a `PeerNode`'s, so one switch cuts both).
    pub(crate) async fn start_with(states: &[Arc<FakeState>], handler: Arc<dyn NoteHandler>, faults: Arc<FaultSwitch>) -> Arc<Presence> {
        let mut addrs = Vec::new();
        for s in states {
            let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
            let addr = format!("127.0.0.1:{port}");
            let server = tonic::transport::Server::builder().add_service(DirectoryServer::new(FakeNode(s.clone())));
            tokio::spawn(server.serve(addr.parse().unwrap()));
            addrs.push(addr);
        }
        tokio::time::sleep(Duration::from_millis(50)).await; // let them start listening
        let nodes: Vec<(NodeId, &str)> = addrs.iter().enumerate().map(|(i, a)| (i as NodeId + 1, a.as_str())).collect();
        Presence::new(identity(), &nodes, fast(), faults, handler).unwrap()
    }

    /// Fake nodes in these modes, no notes, the stand-in handler.
    async fn presence(modes: &[Mode]) -> (Arc<Presence>, Vec<Arc<FakeState>>, Arc<FaultSwitch>) {
        start(modes.iter().map(|&m| Arc::new(FakeState::new(m))).collect(), Arc::new(StandInNoteHandler)).await
    }

    fn registers(f: &FakeState) -> Vec<pb::RegisterRequest> {
        f.registers.lock().unwrap().clone()
    }

    // ---- Register ----

    /// A node holds a newer epoch for this client (its clock went back after a restart) and
    /// answers STALE: the client registers again above that epoch, on every node.
    #[tokio::test]
    async fn a_stale_reply_makes_the_client_register_above_the_stored_epoch() {
        let ahead = 10_000_000_000_000; // an epoch from a clock far ahead of this one
        let nodes = vec![Arc::new(FakeState::new(Mode::Ok).holding_epoch(ahead))];
        let (p, nodes, _) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let done = p.register().await.unwrap();
        assert!(done.epoch > ahead, "registered above the stored epoch: {}", done.epoch);
        let sent = registers(&nodes[0]);
        assert_eq!(sent.len(), 2, "the STALE try, then one above it");
        assert!(sent[0].epoch < ahead && sent[1].epoch == done.epoch);
    }

    /// The first OK came from an up-to-date node; a slower one answers STALE afterwards. The
    /// client still registers again above it, in the background.
    #[tokio::test]
    async fn a_late_stale_reply_also_makes_the_client_register_above_it() {
        let ahead = 10_000_000_000_000;
        let nodes = vec![
            Arc::new(FakeState::new(Mode::Ok)),
            Arc::new(FakeState::new(Mode::Slow(150)).holding_epoch(ahead)),
        ];
        let (p, nodes, _) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let first = p.register().await.unwrap();
        assert!(first.epoch < ahead, "done at the first OK, from the up-to-date node");
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert!(p.epoch() > ahead, "jumped above the late STALE: {}", p.epoch());
        for n in &nodes {
            assert_eq!(registers(n).last().unwrap().epoch, p.epoch(), "the new epoch reached every node");
        }
    }

    #[tokio::test]
    async fn register_reaches_all_three_with_one_request_id_and_epoch() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::Ok, Mode::Ok]).await;
        let done = p.register().await.unwrap();
        assert_eq!(done.expires_in_ms, 1_800_000);
        tokio::time::sleep(Duration::from_millis(100)).await; // the other two finish in the background
        for f in &nodes {
            let got = registers(f);
            assert_eq!(got.len(), 1, "each node got it exactly once");
            assert_eq!(got[0].request_id, done.request_id);
            assert_eq!(got[0].epoch, done.epoch);
            assert_eq!((got[0].client_id, got[0].zone), (10_001, Some(pb::Zone { x: 2, y: 3 })));
        }
    }

    #[tokio::test]
    async fn a_silent_node_does_not_hold_the_client_and_is_caught_up_in_the_background() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::SilentFirst(1), Mode::Ok]).await;
        let started = Instant::now();
        let done = p.register().await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(200), "returned at the first OK");
        assert_ne!(done.answered_by, 2);
        // Node 2: silent the first time (200 ms timeout), resent 50 ms later, OK.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let got = registers(&nodes[1]);
        assert_eq!(got.len(), 2, "one resend, then it answered");
        assert_eq!(got[1].request_id, done.request_id, "the very same request");
        assert_eq!(got[1].epoch, done.epoch);
        assert_eq!((nodes[0].registers(), nodes[2].registers()), (1, 1), "the others are not resent");
    }

    #[tokio::test]
    async fn a_node_silent_for_long_is_resent_to_until_it_answers_then_left_alone() {
        // Node 2 stays silent for 6 tries (a long mute), then answers.
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::SilentFirst(6)]).await;
        let done = p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert_eq!(nodes[1].registers(), 7, "resent until it answered on the 7th try");
        assert!(registers(&nodes[1]).iter().all(|r| r.request_id == done.request_id));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!((nodes[0].registers(), nodes[1].registers()), (1, 7), "then no more resends");
    }

    #[tokio::test]
    async fn no_node_answering_is_an_error_without_background_resends() {
        let (p, nodes, _) = presence(&[Mode::SilentFirst(100), Mode::SilentFirst(100)]).await;
        assert!(matches!(p.register().await, Err(PresenceError::NoNode(_))));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!((nodes[0].registers(), nodes[1].registers()), (1, 1));
    }

    #[tokio::test]
    async fn register_until_ok_resends_the_same_request_until_a_node_answers() {
        let (p, nodes, _) = presence(&[Mode::SilentFirst(2)]).await;
        let done = p.register_until_ok().await.unwrap();
        let got = registers(&nodes[0]);
        assert_eq!(got.len(), 3, "two silent tries, then OK");
        assert!(got.iter().all(|r| r.request_id == done.request_id && r.epoch == done.epoch));
    }

    #[tokio::test]
    async fn coming_back_from_a_disconnect_registers_again_with_a_new_epoch() {
        let (p, nodes, faults) = presence(&[Mode::Ok, Mode::Ok]).await;
        let first = p.register().await.unwrap();
        let handled = Arc::new(Mutex::new(Vec::new()));
        let h = handled.clone();
        let watch = p.spawn_reconnect_watch(move |done| h.lock().unwrap().push(done.epoch));

        faults.disconnect_for(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(800)).await;
        let epochs = handled.lock().unwrap().clone();
        assert_eq!(epochs.len(), 1, "registered once after the reconnect");
        assert!(epochs[0] > first.epoch, "with a new epoch");
        for f in &nodes {
            assert_eq!(registers(f).last().unwrap().epoch, epochs[0], "on every node");
        }
        watch.abort();
    }

    #[tokio::test]
    async fn every_register_gets_a_higher_epoch_and_stops_the_old_retries() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::SilentFirst(100)]).await;
        let first = p.register().await.unwrap();
        let second = p.register().await.unwrap();
        assert!(second.epoch > first.epoch);
        assert_ne!(second.request_id, first.request_id);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let got = registers(&nodes[1]);
        assert!(got.iter().all(|r| r.epoch == first.epoch || r.epoch == second.epoch));
        // The first Register's retries stop once the second one replaced it.
        let old = got.iter().filter(|r| r.epoch == first.epoch).count();
        assert!(old <= 2, "old retries stopped early, got {old}");
    }

    #[tokio::test]
    async fn a_disconnected_client_sends_nothing() {
        let (p, nodes, faults) = presence(&[Mode::Ok]).await;
        faults.disconnect();
        assert_eq!(p.register().await.unwrap_err(), PresenceError::Disconnected);
        assert_eq!(nodes[0].registers(), 0);
    }

    #[tokio::test]
    async fn an_invalid_register_is_not_retried() {
        let (p, nodes, _) = presence(&[Mode::Invalid]).await;
        assert!(matches!(p.register().await, Err(PresenceError::Invalid(_))));
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(nodes[0].registers(), 1);
    }

    #[tokio::test]
    async fn a_zone_move_registers_the_new_zone_with_a_new_epoch_on_every_node() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::Ok]).await;
        let first = p.register().await.unwrap();
        let moved = p.move_to(Zone::new(4, 1)).await.unwrap();
        assert!(moved.epoch > first.epoch);
        assert_eq!(p.zone(), Zone::new(4, 1));
        tokio::time::sleep(Duration::from_millis(100)).await; // the slower node finishes
        for f in &nodes {
            let last = registers(f).last().unwrap().clone();
            assert_eq!((last.epoch, last.zone), (moved.epoch, Some(pb::Zone { x: 4, y: 1 })));
        }
    }

    #[tokio::test]
    async fn a_zone_move_while_disconnected_goes_out_on_the_next_register() {
        let (p, nodes, faults) = presence(&[Mode::Ok]).await;
        faults.disconnect();
        assert_eq!(p.move_to(Zone::new(0, 4)).await.unwrap_err(), PresenceError::Disconnected);
        assert_eq!(nodes[0].registers(), 0);
        faults.reconnect();
        p.register().await.unwrap();
        assert_eq!(registers(&nodes[0])[0].zone, Some(pb::Zone { x: 0, y: 4 }));
    }

    #[tokio::test]
    async fn offers_go_out_with_the_next_register() {
        let (p, nodes, _) = presence(&[Mode::Ok]).await;
        let offer = pb::Offer { resource_id: 7, owner: 10_001, quantity: 1, ..Default::default() };
        p.set_offers(vec![offer.clone()]);
        p.register().await.unwrap();
        assert_eq!(registers(&nodes[0])[0].offers, vec![offer]);
    }

    // ---- Notes ----

    #[tokio::test]
    async fn notes_are_handled_once_before_register_returns_then_acked_on_every_node() {
        // All three nodes hold the same two notes.
        let states = (0..3).map(|_| Arc::new(FakeState::new(Mode::Ok).with_notes(&["n1", "n2"]))).collect();
        let rec = Arc::new(Recorder::default());
        let (p, nodes, _) = start(states, rec.clone()).await;
        let done = p.register().await.unwrap();
        // Notes first: handled (oldest first) by the time register returns.
        assert_eq!(rec.handled(), vec!["n1", "n2"]);
        let ids: Vec<&str> = done.notes.iter().map(|n| n.note_id.as_str()).collect();
        assert_eq!(ids, vec!["n1", "n2"]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(rec.handled(), vec!["n1", "n2"], "the copies from the other two nodes are not handled again");
        for f in &nodes {
            // Acked on every node. A node whose reply came after the handling may get the ack a
            // second time (the re-ack for a note seen again); acking is idempotent.
            let mut acked = f.acked();
            acked.sort();
            acked.dedup();
            assert_eq!(acked, vec!["n1", "n2"], "acked on every node");
        }
    }

    #[tokio::test]
    async fn a_note_is_acked_only_after_its_handler_finished() {
        let node = Arc::new(FakeState::new(Mode::Ok).with_notes(&["n1"]));
        let rec = Arc::new(Recorder { delay: Duration::from_millis(100), watch: vec![node.clone()], ..Default::default() });
        let (p, nodes, _) = start(vec![node], rec.clone()).await;
        p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Acks seen by the node when the handler started and when it finished: none.
        assert_eq!(*rec.acks_while_handling.lock().unwrap(), vec![0, 0]);
        assert_eq!(nodes[0].acked(), vec!["n1"], "acked after");
    }

    #[tokio::test]
    async fn a_note_only_a_slower_node_has_still_arrives() {
        // Node 1 answers first with no notes; node 2 (slower) is the only one with the note.
        let states = vec![Arc::new(FakeState::new(Mode::Ok)), Arc::new(FakeState::new(Mode::Slow(100)).with_notes(&["late"]))];
        let rec = Arc::new(Recorder::default());
        let (p, nodes, _) = start(states, rec.clone()).await;
        let done = p.register().await.unwrap();
        assert!(done.notes.is_empty(), "the first reply had none");
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(rec.handled(), vec!["late"], "handled when the slower reply came");
        assert_eq!(nodes[1].acked(), vec!["late"]);
    }

    #[tokio::test]
    async fn an_ack_reaches_a_node_that_was_silent() {
        let mut slow_ack = FakeState::new(Mode::Ok).with_notes(&["n1"]);
        slow_ack.ack_silent_first = 1;
        let states = vec![Arc::new(FakeState::new(Mode::Ok).with_notes(&["n1"])), Arc::new(slow_ack)];
        let (p, nodes, _) = start(states, Arc::new(Recorder::default())).await;
        p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        let acks = nodes[1].acks.lock().unwrap().clone();
        assert_eq!(acks.len(), 2, "silent once, resent, answered");
        assert_eq!(acks[0].request_id, acks[1].request_id, "the very same ack");
        assert_eq!(nodes[0].acks.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_note_delivered_again_is_acked_again_but_not_handled_again() {
        // This node "loses" acks: it keeps handing out n1 (like a node that was muted during the ack).
        let mut forgetful = FakeState::new(Mode::Ok).with_notes(&["n1"]);
        forgetful.keep_acked = true;
        let rec = Arc::new(Recorder::default());
        let (p, nodes, _) = start(vec![Arc::new(forgetful)], rec.clone()).await;
        p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let again = p.register().await.unwrap();
        assert!(again.notes.is_empty(), "not new");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(rec.handled(), vec!["n1"], "handled once");
        assert_eq!(nodes[0].acked(), vec!["n1", "n1"], "acked again");
    }

    #[tokio::test]
    async fn notes_waiting_during_a_disconnect_are_handled_before_normal_work_resumes() {
        let states = vec![Arc::new(FakeState::new(Mode::Ok))];
        let rec = Arc::new(Recorder::default());
        let (p, nodes, faults) = start(states, rec.clone()).await;
        p.register().await.unwrap();
        let resumed = Arc::new(Mutex::new(Vec::new()));
        let (r, rec2) = (resumed.clone(), rec.clone());
        // "Normal work" records which notes were already handled when it resumed.
        let watch = p.spawn_reconnect_watch(move |_| r.lock().unwrap().push(rec2.handled()));

        faults.disconnect_for(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(150)).await;
        // Someone leaves a note while this client is away.
        *nodes[0].notes.lock().unwrap() = vec![note("while-away")];
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(resumed.lock().unwrap().clone(), vec![vec!["while-away".to_string()]]);
        assert_eq!(nodes[0].acked(), vec!["while-away"]);
        watch.abort();
    }

    #[tokio::test]
    async fn nothing_is_acked_while_disconnected() {
        let states = vec![Arc::new(FakeState::new(Mode::Slow(100)).with_notes(&["n1"]))];
        let rec = Arc::new(Recorder { delay: Duration::from_millis(200), ..Default::default() });
        let (p, nodes, faults) = start(states, rec.clone()).await;
        let reg = { let p = p.clone(); tokio::spawn(async move { p.register().await }) };
        // Disconnect while the note is being handled: its ack must not go out.
        tokio::time::sleep(Duration::from_millis(150)).await;
        faults.disconnect();
        reg.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(rec.handled(), vec!["n1"]);
        assert!(nodes[0].acked().is_empty());
    }

    // ---- Query ----

    fn with_listing(mode: Mode, ids: &[u32]) -> Arc<FakeState> {
        Arc::new(FakeState::new(mode).listing(ids))
    }

    #[tokio::test]
    async fn a_query_goes_to_all_three_and_the_fastest_answer_is_used() {
        let nodes = vec![with_listing(Mode::Slow(150), &[10_001]), with_listing(Mode::Ok, &[10_001, 10_002]), with_listing(Mode::Slow(150), &[10_001])];
        let (p, nodes, _) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let found = p.query(pb::QueryRequest::default()).await.unwrap();
        assert_eq!(found.answered_by, 2, "the fast node");
        assert_eq!(found.registrations.len(), 2, "its answer");
        assert!(found.took < Duration::from_millis(150), "did not wait for the slow ones: {:?}", found.took);
        assert!(nodes.iter().all(|f| f.queries() == 1), "sent to every node once");
    }

    #[tokio::test]
    async fn a_silent_node_costs_a_query_nothing() {
        let nodes = vec![with_listing(Mode::SilentFirst(100), &[]), with_listing(Mode::Ok, &[10_001])];
        let (p, _, _) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let found = p.query(pb::QueryRequest::default()).await.unwrap();
        assert_eq!(found.answered_by, 2);
        assert!(found.took < Duration::from_millis(150), "no timeout paid: {:?}", found.took);
    }

    #[tokio::test]
    async fn a_query_with_no_node_answering_fails_after_one_timeout() {
        let (p, _, _) = presence(&[Mode::SilentFirst(100), Mode::SilentFirst(100)]).await;
        let started = Instant::now();
        assert!(matches!(p.query(pb::QueryRequest::default()).await, Err(PresenceError::NoNode(_))));
        assert!(started.elapsed() < Duration::from_millis(400), "one 200 ms timeout, in parallel");
    }

    #[tokio::test]
    async fn an_invalid_query_and_a_disconnected_client() {
        let (p, nodes, faults) = presence(&[Mode::Invalid]).await;
        assert!(matches!(p.query(pb::QueryRequest::default()).await, Err(PresenceError::Invalid(_))));
        faults.disconnect();
        assert_eq!(p.query(pb::QueryRequest::default()).await.unwrap_err(), PresenceError::Disconnected);
        assert_eq!(nodes[0].queries(), 1, "nothing sent while disconnected");
    }

    #[tokio::test]
    async fn the_resolver_finds_endpoints_from_the_directory_and_never_panics() {
        let nodes = vec![with_listing(Mode::Ok, &[10_001, 10_042])];
        let (p, _, faults) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let resolver = DirectoryResolver::new();
        assert_eq!(resolver.endpoint_of(10_042).await, None, "not connected to the directory yet");
        resolver.set(p.clone());
        assert_eq!(resolver.endpoint_of(10_042).await.as_deref(), Some("10.0.0.42:6000"));
        assert_eq!(resolver.endpoint_of(10_077).await, None, "not registered");
        assert_eq!(resolver.endpoint_of(5).await, None, "not a client id (a real node refuses it as invalid): None");
        faults.disconnect();
        assert_eq!(resolver.endpoint_of(10_042).await, None, "disconnected");
    }

    #[tokio::test]
    async fn an_endpoint_is_cached_until_the_client_is_silent_and_never_used_while_disconnected() {
        let nodes = vec![with_listing(Mode::Ok, &[10_001, 10_042])];
        let (p, nodes, faults) = start(nodes, Arc::new(StandInNoteHandler)).await;
        let queries = || *nodes[0].queries.lock().unwrap();
        for _ in 0..3 {
            assert_eq!(p.endpoint_of(10_042).await.as_deref(), Some("10.0.0.42:6000"));
        }
        assert_eq!((queries(), p.endpoint_cache_counts()), (1, (2, 1)), "asked once, then cached");
        p.report_suspect(10_042, 0);
        assert!(p.endpoint_of(10_042).await.is_some());
        assert_eq!(queries(), 2, "a silent client is looked up again");
        faults.disconnect();
        assert_eq!(p.endpoint_of(10_042).await, None, "cut off: the cache is not used");
    }

    // ---- ReportSuspect, LeaveNote ----

    #[tokio::test]
    async fn suspect_reports_and_notes_go_to_every_node_in_the_background() {
        let (p, nodes, faults) = presence(&[Mode::Ok, Mode::SilentFirst(0), Mode::Ok]).await;
        p.report_suspect(10_077, 0);
        p.leave_note(pb::Note { note_id: "need-1".into(), to: 10_077, from: 10_001, ..Default::default() });
        tokio::time::sleep(Duration::from_millis(150)).await;
        for f in &nodes {
            let s = f.suspects.lock().unwrap().clone();
            assert_eq!(s.len(), 1);
            assert_eq!((s[0].reporter, s[0].target), (10_001, 10_077));
            assert_eq!(f.left_notes.lock().unwrap()[0].note.as_ref().unwrap().note_id, "need-1");
        }
        faults.disconnect();
        p.report_suspect(10_078, 0);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(nodes[0].suspects.lock().unwrap().len(), 1, "nothing sent while disconnected");
    }

    // ---- Call log ----

    #[tokio::test]
    async fn every_directory_call_to_every_node_is_logged_with_resends_marked() {
        let (p, _, _) = presence(&[Mode::Ok, Mode::SilentFirst(1)]).await;
        let log = Arc::new(PeerLog::in_memory());
        p.set_log(log.clone());
        let done = p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await; // node 2: silent, then resent
        p.query(pb::QueryRequest::default()).await.unwrap();
        let rows = log.rows();
        let reg: Vec<(u32, String, bool)> = rows
            .iter()
            .filter(|r| r.call == "Register")
            .map(|r| (r.peer_client, r.result.clone(), r.repeat))
            .collect();
        assert!(reg.contains(&(1, "OK".into(), false)));
        assert!(reg.contains(&(2, "SILENT".into(), false)));
        assert!(reg.contains(&(2, "OK".into(), true)), "the resend, marked: {reg:?}");
        assert!(rows.iter().filter(|r| r.call == "Register").all(|r| r.message_id == done.request_id), "same ID");
        assert!(rows.iter().all(|r| r.direction == "cloud" && r.client_id == 10_001 && !r.peer_addr.is_empty()));
        // A query keeps the fastest answer and cancels the rest, so only that call leaves a row.
        let q: Vec<_> = rows.iter().filter(|r| r.call == "Query").collect();
        assert_eq!(q.len(), 1);
        assert_eq!((q[0].peer_client, q[0].result.as_str()), (1, "OK"));
        assert!(!q[0].message_id.is_empty(), "a query gets its own ID in the log");
    }

    /// #77: a LeaveNote or AckNotes the node already had (a resend, or a second LeaveNote with
    /// the same note) is logged `OK_DUPLICATE`, so the report can count repeats that changed
    /// nothing. A ReportSuspect that changed nothing is `OK_UNCHANGED`: not counted as a repeat.
    #[tokio::test]
    async fn a_repeat_the_node_already_had_is_logged_ok_duplicate() {
        let (p, _, _) = presence(&[Mode::Ok, Mode::Ok, Mode::Ok]).await;
        let log = Arc::new(PeerLog::in_memory());
        p.set_log(log.clone());
        let note = pb::Note { note_id: "need-1".into(), to: 10_077, from: 10_001, ..Default::default() };
        p.leave_note(note.clone());
        tokio::time::sleep(Duration::from_millis(150)).await;
        p.leave_note(note); // a retry of the same note (same note_id)
        p.report_suspect(10_077, 3);
        tokio::time::sleep(Duration::from_millis(150)).await;
        p.report_suspect(10_077, 3);
        p.clone().ack(vec!["n1".into()]).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        p.clone().ack(vec!["n1".into()]).await;
        tokio::time::sleep(Duration::from_millis(150)).await;

        let rows = log.rows();
        let results = |call: &str| {
            let mut r: Vec<String> = rows.iter().filter(|r| r.call == call).map(|r| r.result.clone()).collect();
            r.sort();
            r
        };
        for call in ["LeaveNote", "AckNotes"] {
            assert_eq!(results(call), ["OK", "OK", "OK", "OK_DUPLICATE", "OK_DUPLICATE", "OK_DUPLICATE"], "{call}");
        }
        assert_eq!(results("ReportSuspect"), ["OK", "OK", "OK", "OK_UNCHANGED", "OK_UNCHANGED", "OK_UNCHANGED"]);
        // Other calls never say duplicate.
        p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(log.rows().iter().filter(|r| r.call == "Register").all(|r| r.result == "OK"));
    }

    // ---- Presence: heartbeat and Deregister ----

    fn beats(f: &FakeState) -> Vec<pb::PresenceHeartbeat> {
        f.heartbeats.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn heartbeats_go_to_every_node_with_a_rising_seq_and_the_current_epoch() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::Ok, Mode::Ok]).await;
        assert_eq!(p.heartbeat_once().await, HeartbeatRound::default(), "nothing before the first Register");
        let done = p.register().await.unwrap();
        let task = p.spawn_heartbeats();
        tokio::time::sleep(Duration::from_millis(230)).await; // about 4 rounds 50 ms apart
        task.abort();
        for f in &nodes {
            let got = beats(f);
            assert!(got.len() >= 3, "{} heartbeats", got.len());
            assert!(got.iter().all(|h| h.epoch == done.epoch && h.client_id == 10_001));
            assert!(got.windows(2).all(|w| w[1].seq > w[0].seq), "seq counts up");
        }
    }

    #[tokio::test]
    async fn an_unknown_answer_makes_the_client_register_again_with_the_same_epoch() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::Ok]).await;
        let done = p.register().await.unwrap();
        *nodes[1].heartbeat_answer.lock().unwrap() = pb::PresenceStatus::Unknown; // node 2 lost the entry
        let round = p.heartbeat_once().await;
        assert_eq!((round.ok, round.unknown, round.registered_again), (vec![1], vec![2], true));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let again = registers(&nodes[1]);
        assert_eq!(again.len(), 2);
        assert_eq!(again[1].epoch, done.epoch, "same epoch: a retry where the entry exists");
    }

    #[tokio::test]
    async fn deregister_reaches_every_node_and_stops_the_heartbeats_until_a_new_register() {
        let (p, nodes, _) = presence(&[Mode::Ok, Mode::SilentFirst(0), Mode::Ok]).await;
        let done = p.register().await.unwrap();
        p.deregister().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        for f in &nodes {
            let d = f.deregisters.lock().unwrap().clone();
            assert_eq!(d.len(), 1);
            assert_eq!((d[0].client_id, d[0].epoch), (10_001, done.epoch));
        }
        assert_eq!(p.heartbeat_once().await, HeartbeatRound::default(), "no heartbeats after a Deregister");
        p.register().await.unwrap();
        assert_eq!(p.heartbeat_once().await.ok, vec![1, 2, 3], "back after a new Register");
    }

    #[tokio::test]
    async fn no_heartbeat_or_deregister_leaves_a_disconnected_client() {
        let (p, nodes, faults) = presence(&[Mode::Ok]).await;
        p.register().await.unwrap();
        faults.disconnect();
        assert_eq!(p.heartbeat_once().await, HeartbeatRound::default());
        assert_eq!(p.deregister().await.unwrap_err(), PresenceError::Disconnected);
        assert!(beats(&nodes[0]).is_empty() && nodes[0].deregisters.lock().unwrap().is_empty());
    }
}
