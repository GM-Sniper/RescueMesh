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
//! Epoch: a new one (the client's clock in unix ms, always higher than the last) on start, on
//! reconnect and when the zone or offers change; it replaces the old entry and clears a suspect
//! label. Retries reuse the same epoch and request_id.
//!
//! Notes come from the first OK reply. A note that node did not have stays on the others and
//! arrives with a later Register (notes are kept until acked).
//!
//! Timing is the `[directory]` table of the cluster config: call_timeout_ms, retry_gap_ms,
//! retry_gap_max_ms.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use common::NodeId;
use common::config::{ClientIdentity, DirectoryConfig};
use common::conversions::zone_to_pb;
use common::domain::Zone;
use common::pb::{self, directory_client::DirectoryClient};
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::peer::FaultSwitch;

/// How often the reconnect watch checks whether the client went offline.
const RECONNECT_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// A Register that at least one node accepted.
#[derive(Debug, Clone)]
pub struct Registered {
    pub request_id: String,
    pub epoch: u64,
    /// The node whose OK came first.
    pub answered_by: NodeId,
    /// How long that node will keep the entry without a refresh.
    pub expires_in_ms: u64,
    /// Notes waiting for this client, from that node's reply (oldest first).
    pub notes: Vec<pb::Note>,
}

/// Why a Register did not go through.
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
    fn send(
        self,
        client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send;
}

impl DirectoryCall for pb::RegisterRequest {
    type Reply = pb::RegisterReply;
    fn send(
        self,
        mut client: DirectoryClient<Channel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Reply>, tonic::Status>> + Send {
        async move { client.register(self).await }
    }
}

/// Whether background resends of one call should go on (e.g. "no newer Register yet").
type StillWanted = Arc<dyn Fn() -> bool + Send + Sync>;
/// What to do with an OK that arrives after the first one, in the background.
type LateOk<R> = Arc<dyn Fn(NodeId, R) + Send + Sync>;

pub struct Presence {
    /// Who the client is. Its `zone` is only the starting zone: the current one is `zone` below.
    identity: ClientIdentity,
    nodes: Vec<(NodeId, DirectoryClient<Channel>)>,
    cfg: DirectoryConfig,
    faults: Arc<FaultSwitch>,
    /// Where the client is now, published with every Register. Changed by `move_to`.
    zone: Mutex<Zone>,
    /// What this client offers, published with every Register.
    offers: Mutex<Vec<pb::Offer>>,
    /// The epoch of the latest Register. Background retries of an older one stop once it moves.
    epoch: AtomicU64,
}

impl Presence {
    /// Connections to every node (lazy: a node that is down is just a failed call later).
    /// Call it inside the tokio runtime.
    pub fn new(
        identity: ClientIdentity,
        nodes: &[(NodeId, &str)],
        cfg: DirectoryConfig,
        faults: Arc<FaultSwitch>,
    ) -> Result<Arc<Self>, tonic::transport::Error> {
        let mut clients = Vec::new();
        for &(id, addr) in nodes {
            let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
                .connect_timeout(cfg.call_timeout());
            clients.push((id, DirectoryClient::new(endpoint.connect_lazy())));
        }
        Ok(Arc::new(Presence {
            zone: Mutex::new(identity.zone),
            identity,
            nodes: clients,
            cfg,
            faults,
            offers: Mutex::new(Vec::new()),
            epoch: AtomicU64::new(0),
        }))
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

    /// Registers with a NEW epoch (start, reconnect, zone or offer change) on all nodes.
    /// Returns at the first OK; see the module comment for the rest.
    pub async fn register(self: &Arc<Self>) -> Result<Registered, PresenceError> {
        if self.faults.is_disconnected() {
            return Err(PresenceError::Disconnected);
        }
        let request = self.request(self.next_epoch());
        self.send(request).await
    }

    /// Sends one Register to every node; done at the first OK (see `multicast`).
    async fn send(self: &Arc<Self>, request: pb::RegisterRequest) -> Result<Registered, PresenceError> {
        let this = self.clone();
        let epoch = request.epoch;
        let wanted: StillWanted = Arc::new(move || this.epoch() == epoch);
        let late: LateOk<pb::RegisterReply> = Arc::new(|_, _| {});
        // If nobody answers, no background resends: `register_until_ok` resends the whole
        // request itself, so the two never send it twice.
        let (id, reply) = self.multicast(request.clone(), wanted, late, false).await?;
        Ok(Registered {
            request_id: request.request_id,
            epoch: request.epoch,
            answered_by: id,
            expires_in_ms: reply.expires_in_ms,
            notes: reply.notes,
        })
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
        for (id, client) in &self.nodes {
            calls.spawn(call(*id, client.clone(), request.clone(), self.cfg));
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
    /// with a new epoch (`register_until_ok`) and hands the result to `on_registered`, which is
    /// where the notes in the reply get handled.
    pub fn spawn_reconnect_watch<F>(self: &Arc<Self>, on_registered: F) -> tokio::task::JoinHandle<()>
    where
        F: Fn(Registered) + Send + Sync + 'static,
    {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                // The switch has no "went offline" signal, so check it every 100 ms.
                while !this.faults.is_disconnected() {
                    tokio::time::sleep(RECONNECT_POLL).await;
                }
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
            for (id, client) in self.nodes.iter().filter(|(id, _)| retry.contains(id)) {
                calls.spawn(call(*id, client.clone(), request.clone(), self.cfg));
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

/// One send to one node, limited to `call_timeout`.
async fn call<C: DirectoryCall>(
    id: NodeId,
    client: DirectoryClient<Channel>,
    request: C,
    cfg: DirectoryConfig,
) -> (NodeId, Answer<C::Reply>) {
    let answer = match tokio::time::timeout(cfg.call_timeout(), request.send(client)).await {
        Err(_) => Answer::Retry("no reply in time".into()),
        Ok(Ok(reply)) => Answer::Ok(reply.into_inner()),
        Ok(Err(status)) if status.code() == tonic::Code::InvalidArgument => {
            Answer::Invalid(status.message().to_string())
        }
        Ok(Err(status)) => Answer::Retry(format!("{:?}: {}", status.code(), status.message())),
    };
    (id, answer)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common::pb::directory_server::{Directory, DirectoryServer};
    use tonic::{Request, Response, Status};

    use super::*;

    /// How a fake node answers Register.
    #[derive(Clone, Copy)]
    enum Mode {
        Ok,
        /// Silent for the first `n` calls (sleeps past the client's timeout), then OK.
        SilentFirst(usize),
        Invalid,
    }

    /// A stand-in Directory node that records every Register it receives.
    struct FakeNode {
        mode: Mode,
        seen: Arc<Mutex<Vec<pb::RegisterRequest>>>,
    }

    #[tonic::async_trait]
    impl Directory for FakeNode {
        async fn register(&self, r: Request<pb::RegisterRequest>) -> Result<Response<pb::RegisterReply>, Status> {
            let n = {
                let mut seen = self.seen.lock().unwrap();
                seen.push(r.into_inner());
                seen.len()
            };
            match self.mode {
                Mode::SilentFirst(k) if n <= k => tokio::time::sleep(Duration::from_secs(5)).await,
                Mode::Invalid => return Err(Status::invalid_argument("bad zone")),
                _ => {}
            }
            let note = pb::Note { note_id: "n1".into(), ..Default::default() };
            Ok(Response::new(pb::RegisterReply { expires_in_ms: 1_800_000, notes: vec![note] }))
        }
        async fn query(&self, _: Request<pb::QueryRequest>) -> Result<Response<pb::QueryReply>, Status> {
            Err(Status::unimplemented("fake"))
        }
        async fn report_suspect(
            &self,
            _: Request<pb::ReportSuspectRequest>,
        ) -> Result<Response<pb::ReportSuspectReply>, Status> {
            Err(Status::unimplemented("fake"))
        }
        async fn leave_note(&self, _: Request<pb::LeaveNoteRequest>) -> Result<Response<pb::LeaveNoteReply>, Status> {
            Err(Status::unimplemented("fake"))
        }
        async fn ack_notes(&self, _: Request<pb::AckNotesRequest>) -> Result<Response<pb::AckNotesReply>, Status> {
            Err(Status::unimplemented("fake"))
        }
    }

    /// Starts a fake node on a free port; returns its address and what it received.
    async fn fake_node(mode: Mode) -> (String, Arc<Mutex<Vec<pb::RegisterRequest>>>) {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let node = FakeNode { mode, seen: seen.clone() };
        tokio::spawn(tonic::transport::Server::builder().add_service(DirectoryServer::new(node)).serve(addr.parse().unwrap()));
        tokio::time::sleep(Duration::from_millis(50)).await; // let it start listening
        (addr, seen)
    }

    /// Short timings so the tests run fast.
    fn fast() -> DirectoryConfig {
        DirectoryConfig { call_timeout_ms: 200, retry_gap_ms: 50, retry_gap_max_ms: 100, ..Default::default() }
    }

    fn identity() -> ClientIdentity {
        ClientIdentity::new(10_001, "hospital", Zone::new(2, 3), "127.0.0.1:60001").unwrap()
    }

    async fn presence(modes: &[Mode]) -> (Arc<Presence>, Vec<Arc<Mutex<Vec<pb::RegisterRequest>>>>, Arc<FaultSwitch>) {
        let mut addrs = Vec::new();
        let mut seen = Vec::new();
        for &m in modes {
            let (a, s) = fake_node(m).await;
            addrs.push(a);
            seen.push(s);
        }
        let nodes: Vec<(NodeId, &str)> = addrs.iter().enumerate().map(|(i, a)| (i as NodeId + 1, a.as_str())).collect();
        let faults = Arc::new(FaultSwitch::new());
        (Presence::new(identity(), &nodes, fast(), faults.clone()).unwrap(), seen, faults)
    }

    fn count(seen: &Arc<Mutex<Vec<pb::RegisterRequest>>>) -> usize {
        seen.lock().unwrap().len()
    }

    #[tokio::test]
    async fn register_reaches_all_three_with_one_request_id_and_epoch() {
        let (p, seen, _) = presence(&[Mode::Ok, Mode::Ok, Mode::Ok]).await;
        let done = p.register().await.unwrap();
        assert_eq!(done.expires_in_ms, 1_800_000);
        assert_eq!(done.notes.len(), 1);
        tokio::time::sleep(Duration::from_millis(100)).await; // the other two finish in the background
        for s in &seen {
            let got = s.lock().unwrap();
            assert_eq!(got.len(), 1, "each node got it exactly once");
            assert_eq!(got[0].request_id, done.request_id);
            assert_eq!(got[0].epoch, done.epoch);
            assert_eq!((got[0].client_id, got[0].zone), (10_001, Some(pb::Zone { x: 2, y: 3 })));
        }
    }

    #[tokio::test]
    async fn a_silent_node_does_not_hold_the_client_and_is_caught_up_in_the_background() {
        let (p, seen, _) = presence(&[Mode::Ok, Mode::SilentFirst(1), Mode::Ok]).await;
        let started = std::time::Instant::now();
        let done = p.register().await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(200), "returned at the first OK");
        assert_ne!(done.answered_by, 2);
        // Node 2: silent the first time (200 ms timeout), resent 100 ms later, OK.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let got = seen[1].lock().unwrap();
        assert_eq!(got.len(), 2, "one resend, then it answered");
        assert_eq!(got[1].request_id, done.request_id, "the very same request");
        assert_eq!(got[1].epoch, done.epoch);
        drop(got);
        assert_eq!((count(&seen[0]), count(&seen[2])), (1, 1), "the others are not resent");
    }

    #[tokio::test]
    async fn a_node_silent_for_long_is_resent_to_until_it_answers_then_left_alone() {
        // Node 2 stays silent for 6 tries (a long mute), then answers.
        let (p, seen, _) = presence(&[Mode::Ok, Mode::SilentFirst(6)]).await;
        let done = p.register().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert_eq!(count(&seen[1]), 7, "resent until it answered on the 7th try");
        assert!(seen[1].lock().unwrap().iter().all(|r| r.request_id == done.request_id));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!((count(&seen[0]), count(&seen[1])), (1, 7), "then no more resends");
    }

    #[tokio::test]
    async fn no_node_answering_is_an_error_without_background_resends() {
        let (p, seen, _) = presence(&[Mode::SilentFirst(100), Mode::SilentFirst(100)]).await;
        assert!(matches!(p.register().await, Err(PresenceError::NoNode(_))));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!((count(&seen[0]), count(&seen[1])), (1, 1));
    }

    #[tokio::test]
    async fn register_until_ok_resends_the_same_request_until_a_node_answers() {
        let (p, seen, _) = presence(&[Mode::SilentFirst(2)]).await;
        let done = p.register_until_ok().await.unwrap();
        let got = seen[0].lock().unwrap();
        assert_eq!(got.len(), 3, "two silent tries, then OK");
        assert!(got.iter().all(|r| r.request_id == done.request_id && r.epoch == done.epoch));
    }

    #[tokio::test]
    async fn coming_back_from_a_disconnect_registers_again_with_a_new_epoch() {
        let (p, seen, faults) = presence(&[Mode::Ok, Mode::Ok]).await;
        let first = p.register().await.unwrap();
        let handled = Arc::new(Mutex::new(Vec::new()));
        let h = handled.clone();
        let watch = p.spawn_reconnect_watch(move |done| h.lock().unwrap().push(done.epoch));

        faults.disconnect_for(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(800)).await;
        let epochs = handled.lock().unwrap().clone();
        assert_eq!(epochs.len(), 1, "registered once after the reconnect");
        assert!(epochs[0] > first.epoch, "with a new epoch");
        for s in &seen {
            assert_eq!(s.lock().unwrap().last().unwrap().epoch, epochs[0], "on every node");
        }
        watch.abort();
    }

    #[tokio::test]
    async fn every_register_gets_a_higher_epoch_and_stops_the_old_retries() {
        let (p, seen, _) = presence(&[Mode::Ok, Mode::SilentFirst(100)]).await;
        let first = p.register().await.unwrap();
        let second = p.register().await.unwrap();
        assert!(second.epoch > first.epoch);
        assert_ne!(second.request_id, first.request_id);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let got = seen[1].lock().unwrap();
        assert!(got.iter().all(|r| r.epoch == first.epoch || r.epoch == second.epoch));
        // The first Register's retries stop once the second one replaced it.
        let old = got.iter().filter(|r| r.epoch == first.epoch).count();
        assert!(old <= 2, "old retries stopped early, got {old}");
    }

    #[tokio::test]
    async fn a_disconnected_client_sends_nothing() {
        let (p, seen, faults) = presence(&[Mode::Ok]).await;
        faults.disconnect();
        assert_eq!(p.register().await.unwrap_err(), PresenceError::Disconnected);
        assert_eq!(count(&seen[0]), 0);
    }

    #[tokio::test]
    async fn an_invalid_register_is_not_retried() {
        let (p, seen, _) = presence(&[Mode::Invalid]).await;
        assert!(matches!(p.register().await, Err(PresenceError::Invalid(_))));
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(count(&seen[0]), 1);
    }

    #[tokio::test]
    async fn a_zone_move_registers_the_new_zone_with_a_new_epoch_on_every_node() {
        let (p, seen, _) = presence(&[Mode::Ok, Mode::Ok]).await;
        let first = p.register().await.unwrap();
        let moved = p.move_to(Zone::new(4, 1)).await.unwrap();
        assert!(moved.epoch > first.epoch);
        assert_eq!(p.zone(), Zone::new(4, 1));
        tokio::time::sleep(Duration::from_millis(100)).await; // the slower node finishes
        for s in &seen {
            let last = s.lock().unwrap().last().unwrap().clone();
            assert_eq!((last.epoch, last.zone), (moved.epoch, Some(pb::Zone { x: 4, y: 1 })));
        }
    }

    #[tokio::test]
    async fn a_zone_move_while_disconnected_goes_out_on_the_next_register() {
        let (p, seen, faults) = presence(&[Mode::Ok]).await;
        faults.disconnect();
        assert_eq!(p.move_to(Zone::new(0, 4)).await.unwrap_err(), PresenceError::Disconnected);
        assert_eq!(count(&seen[0]), 0);
        faults.reconnect();
        p.register().await.unwrap();
        assert_eq!(seen[0].lock().unwrap()[0].zone, Some(pb::Zone { x: 0, y: 4 }));
    }

    #[tokio::test]
    async fn offers_go_out_with_the_next_register() {
        let (p, seen, _) = presence(&[Mode::Ok]).await;
        let offer = pb::Offer { resource_id: 7, owner: 10_001, quantity: 1, ..Default::default() };
        p.set_offers(vec![offer.clone()]);
        p.register().await.unwrap();
        assert_eq!(seen[0].lock().unwrap()[0].offers, vec![offer]);
    }
}
