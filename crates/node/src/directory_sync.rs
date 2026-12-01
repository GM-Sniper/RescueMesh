//! P4, decision D-19: rebuild and anti-entropy between the cloud nodes' directory copies.
//!
//! One round with one peer (2 s per call):
//! 1. `SyncDigest`: send our 256 bucket hashes; the peer names the buckets that differ.
//! 2. `SyncBuckets`: the peer's (client_id, epoch, suspect, tombstone) for those buckets; we
//!    compare with ours.
//! 3. `SyncFetch`: the peer's full items where the peer's is higher; we take them.
//! 4. `SyncPush`: our full items where ours is higher; the peer takes them.
//!
//! "Higher" = the higher epoch; at the same epoch a tombstone beats a suspect flag, which beats a
//! plain entry. Items carry their remaining lease as a duration, and the receiver adds its own
//! clock (D-19a); expired items are never sent. The hashes ignore expiry: each node keeps its
//! own (clients heartbeat to all three nodes).
//!
//! When: at start, after loading the storage, one round with the first peer that answers within
//! 2 s (asked all at once); then every `directory_sync_ms` (30 s) with one random live peer.
//! `Digest` returns this node's digest for the lab's "do all 3 copies agree" check.
//!
//! Rules for client code: docs/p4-directory.md, "Presence rules (read this if you write client
//! code)".

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{ClientId, NodeId, pb};
use pb::directory_sync_client::DirectorySyncClient;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::directory_service::now_ms;
use crate::memory_first::{BUCKETS, MemoryFirstStore, Summary, SyncItem, combine};
use crate::state::NodeState;

/// Per call in a round.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(2);

fn to_pb(item: SyncItem) -> pb::SyncItem {
    match item {
        SyncItem::Entry { reg, remaining_ms } => pb::SyncItem {
            client_id: reg.client_id,
            registration: Some(reg),
            tombstone: false,
            tombstone_epoch: 0,
            remaining_ms,
        },
        SyncItem::Tomb { client_id, epoch, remaining_ms } => pb::SyncItem {
            client_id,
            registration: None,
            tombstone: true,
            tombstone_epoch: epoch,
            remaining_ms,
        },
    }
}

fn from_pb(item: pb::SyncItem) -> Option<SyncItem> {
    if item.tombstone {
        return Some(SyncItem::Tomb {
            client_id: item.client_id,
            epoch: item.tombstone_epoch,
            remaining_ms: item.remaining_ms,
        });
    }
    let reg = item.registration?;
    (reg.client_id == item.client_id).then_some(SyncItem::Entry { reg, remaining_ms: item.remaining_ms })
}

// ---- the service (what a peer calls on us) --------------------------------------------------

pub struct SyncService {
    store: Arc<MemoryFirstStore>,
    node_id: NodeId,
    /// The node's mute (Dec 1: the mute stands in for a network cut, and a cut node cannot sync).
    state: Option<Arc<NodeState>>,
}

impl SyncService {
    pub fn new(store: Arc<MemoryFirstStore>, node_id: NodeId) -> Self {
        SyncService { store, node_id, state: None }
    }

    /// Gates every call on the node's mute, like the Node and Directory services.
    pub fn with_mute(mut self, state: Arc<NodeState>) -> Self {
        self.state = Some(state);
        self
    }

    /// Muted = hold the call until the mute ends, then drop it (as the Directory service does).
    async fn gate(&self) -> Result<(), Status> {
        match &self.state {
            Some(st) if st.is_muted() => {
                st.wait_while_muted().await;
                Err(Status::unavailable("dropped: node was muted"))
            }
            _ => Ok(()),
        }
    }

    /// A node still rebuilding does not take part (its copy is not complete yet).
    async fn ready(&self) -> Result<(), Status> {
        self.gate().await?;
        if self.store.is_ready() { Ok(()) } else { Err(Status::unavailable("still rebuilding")) }
    }
}

// NOTE(P4 -> P1): this service must be registered on the node's gRPC server (one line,
// `DirectorySyncServer::new(..)` in main.rs). Keep that line when you merge main.rs.
#[tonic::async_trait]
impl pb::directory_sync_server::DirectorySync for SyncService {
    async fn sync_digest(&self, r: Request<pb::SyncDigestRequest>) -> Result<Response<pb::SyncDigestReply>, Status> {
        self.ready().await?;
        let differing = self.store.differing(&r.into_inner().bucket_hashes);
        self.gate().await?; // muted meanwhile: the reply never leaves
        Ok(Response::new(pb::SyncDigestReply { differing }))
    }

    async fn sync_buckets(&self, r: Request<pb::SyncBucketsRequest>) -> Result<Response<pb::SyncBucketsReply>, Status> {
        self.ready().await?;
        let entries = self
            .store
            .summaries(&r.into_inner().buckets)
            .into_iter()
            .map(|s| pb::EntrySummary { client_id: s.client_id, epoch: s.epoch, suspect: s.suspect, tombstone: s.tombstone })
            .collect();
        self.gate().await?;
        Ok(Response::new(pb::SyncBucketsReply { entries }))
    }

    async fn sync_fetch(&self, r: Request<pb::SyncFetchRequest>) -> Result<Response<pb::SyncFetchReply>, Status> {
        self.ready().await?;
        let items = self.store.export(&r.into_inner().client_ids, now_ms()).into_iter().map(to_pb).collect();
        self.gate().await?;
        Ok(Response::new(pb::SyncFetchReply { items }))
    }

    async fn sync_push(&self, r: Request<pb::SyncPushRequest>) -> Result<Response<pb::SyncPushReply>, Status> {
        self.ready().await?;
        let items: Vec<SyncItem> = r.into_inner().items.into_iter().filter_map(from_pb).collect();
        let taken = self.store.apply(items, now_ms()) as u32;
        Ok(Response::new(pb::SyncPushReply { taken }))
    }

    async fn digest(&self, _r: Request<pb::DigestRequest>) -> Result<Response<pb::DigestReply>, Status> {
        self.gate().await?;
        let (buckets, entries, tombs) = self.store.digest();
        Ok(Response::new(pb::DigestReply {
            node_id: self.node_id,
            digest: combine(&buckets),
            entries: entries as u32,
            tombstones: tombs as u32,
            bucket_hashes: buckets,
            ready: self.store.is_ready(),
        }))
    }
}

// ---- the caller side -----------------------------------------------------------------------

/// What one round did (for the logs and the experiment CSV).
#[derive(Debug, Clone, Default)]
#[allow(dead_code)] // every field goes to the experiment log (queued after D-20)
pub struct RoundStats {
    pub peer: NodeId,
    pub buckets_compared: usize,
    pub buckets_differing: usize,
    pub pulled: usize,
    pub pushed: usize,
    pub took: Duration,
}

pub struct Syncer {
    store: Arc<MemoryFirstStore>,
    node_id: NodeId,
    peers: Vec<(NodeId, DirectorySyncClient<Channel>)>,
    /// The node's mute: a muted (cut-off) node starts no round and stops one under way.
    state: Option<Arc<NodeState>>,
    /// Experiment log: one row per round (`directory_metrics.rs`).
    log: Option<Arc<crate::directory_metrics::SyncLog>>,
}

impl Syncer {
    /// `peers`: the other nodes' (id, "ip:port"). Channels connect lazily.
    pub fn new(store: Arc<MemoryFirstStore>, node_id: NodeId, peers: &[(NodeId, String)]) -> anyhow::Result<Self> {
        let mut out = Vec::new();
        for (id, addr) in peers {
            let ch = Channel::from_shared(format!("http://{addr}"))?.connect_timeout(CALL_TIMEOUT).connect_lazy();
            out.push((*id, DirectorySyncClient::new(ch)));
        }
        Ok(Syncer { store, node_id, peers: out, state: None, log: None })
    }

    pub fn with_log(mut self, log: Arc<crate::directory_metrics::SyncLog>) -> Self {
        self.log = Some(log);
        self
    }

    fn log_round(&self, kind: &str, result: &Result<RoundStats, String>) {
        if let Some(log) = &self.log {
            log.round(kind, result);
        }
    }

    pub fn with_mute(mut self, state: Arc<NodeState>) -> Self {
        self.state = Some(state);
        self
    }

    fn muted(&self) -> Result<(), String> {
        match &self.state {
            Some(st) if st.is_muted() => Err("this node is muted".into()),
            _ => Ok(()),
        }
    }

    fn client(&self, peer: NodeId) -> Option<DirectorySyncClient<Channel>> {
        self.peers.iter().find(|(id, _)| *id == peer).map(|(_, c)| c.clone())
    }

    async fn ask_digest(&self, mut c: DirectorySyncClient<Channel>) -> Result<Vec<u32>, String> {
        self.muted()?;
        let hashes = self.store.digest().0;
        let req = pb::SyncDigestRequest { from_node: self.node_id, bucket_hashes: hashes };
        match tokio::time::timeout(CALL_TIMEOUT, c.sync_digest(req)).await {
            Ok(Ok(r)) => Ok(r.into_inner().differing),
            Ok(Err(s)) => Err(format!("{}: {}", s.code(), s.message())),
            Err(_) => Err("no answer in 2 s".into()),
        }
    }

    /// Steps 2-4 of a round, once the differing buckets are known.
    async fn finish(&self, peer: NodeId, differing: Vec<u32>, started: Instant) -> Result<RoundStats, String> {
        let mut stats = RoundStats { peer, buckets_compared: BUCKETS, buckets_differing: differing.len(), ..Default::default() };
        if differing.is_empty() {
            stats.took = started.elapsed();
            return Ok(stats);
        }
        self.muted()?;
        let mut c = self.client(peer).ok_or("unknown peer")?;
        let call = |e: Status| format!("{}: {}", e.code(), e.message());
        let theirs = tokio::time::timeout(CALL_TIMEOUT, c.sync_buckets(pb::SyncBucketsRequest { buckets: differing.clone() }))
            .await
            .map_err(|_| "SyncBuckets: no answer in 2 s".to_string())?
            .map_err(call)?
            .into_inner()
            .entries;
        let theirs: HashMap<ClientId, Summary> = theirs
            .into_iter()
            .map(|e| (e.client_id, Summary { client_id: e.client_id, epoch: e.epoch, suspect: e.suspect, tombstone: e.tombstone }))
            .collect();
        let ours: HashMap<ClientId, Summary> = self.store.summaries(&differing).into_iter().map(|s| (s.client_id, s)).collect();
        let mut want = Vec::new();
        let mut give = Vec::new();
        for (id, t) in &theirs {
            match ours.get(id) {
                Some(o) if o.rank() >= t.rank() => {}
                _ => want.push(*id),
            }
        }
        for (id, o) in &ours {
            match theirs.get(id) {
                Some(t) if t.rank() >= o.rank() => {}
                _ => give.push(*id),
            }
        }
        if !want.is_empty() {
            self.muted()?;
            let items = tokio::time::timeout(CALL_TIMEOUT, c.sync_fetch(pb::SyncFetchRequest { client_ids: want }))
                .await
                .map_err(|_| "SyncFetch: no answer in 2 s".to_string())?
                .map_err(call)?
                .into_inner()
                .items;
            stats.pulled = self.store.apply(items.into_iter().filter_map(from_pb).collect(), now_ms());
        }
        if !give.is_empty() {
            self.muted()?;
            let items: Vec<pb::SyncItem> = self.store.export(&give, now_ms()).into_iter().map(to_pb).collect();
            if !items.is_empty() {
                let taken = tokio::time::timeout(
                    CALL_TIMEOUT,
                    c.sync_push(pb::SyncPushRequest { from_node: self.node_id, items }),
                )
                .await
                .map_err(|_| "SyncPush: no answer in 2 s".to_string())?
                .map_err(call)?
                .into_inner()
                .taken;
                stats.pushed = taken as usize;
            }
        }
        stats.took = started.elapsed();
        Ok(stats)
    }

    /// One full round with `peer`.
    pub async fn round(&self, peer: NodeId) -> Result<RoundStats, String> {
        let started = Instant::now();
        let c = self.client(peer).ok_or("unknown peer")?;
        let differing = self.ask_digest(c).await?;
        self.finish(peer, differing, started).await
    }

    /// D-19 start-up: ask every peer at once; sync with the first that answers within 2 s.
    /// None = no peer answered: the storage copy alone is this node's copy.
    pub async fn startup(&self) -> Option<RoundStats> {
        let result = self.startup_round().await;
        self.log_round("start", &result);
        result.ok()
    }

    async fn startup_round(&self) -> Result<RoundStats, String> {
        let started = Instant::now();
        let mut asks = tokio::task::JoinSet::new();
        for (id, c) in &self.peers {
            let (id, c) = (*id, c.clone());
            let store = self.store.clone();
            let node_id = self.node_id;
            asks.spawn(async move {
                let me = Syncer { store, node_id, peers: Vec::new(), state: None, log: None };
                (id, me.ask_digest(c).await)
            });
        }
        let deadline = tokio::time::sleep(CALL_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                joined = asks.join_next() => match joined {
                    Some(Ok((peer, Ok(differing)))) => {
                        asks.abort_all();
                        let r = self.finish(peer, differing, started).await;
                        if let Err(e) = &r {
                            tracing::warn!(peer, %e, "directory sync at start: round failed");
                        }
                        return r;
                    }
                    Some(_) => continue, // that peer failed; wait for another
                    None => return Err("no_peer".into()),  // every peer failed
                },
                _ = &mut deadline => return Err("no_peer".into()),
            }
        }
    }

    /// Every `every`, one round with a random live peer (`alive` = the failure detector's view).
    pub fn spawn_periodic(self: Arc<Self>, every: Duration, alive: impl Fn() -> Vec<NodeId> + Send + 'static) {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.tick().await; // the start-up round just ran
            loop {
                tick.tick().await;
                if self.muted().is_err() {
                    continue; // cut off: no round
                }
                let live = alive();
                if live.is_empty() {
                    continue;
                }
                let peer = live[uuid::Uuid::new_v4().as_bytes()[0] as usize % live.len()];
                let result = self.round(peer).await;
                self.log_round("periodic", &result);
                match result {
                    Ok(s) if s.pulled + s.pushed > 0 => tracing::info!(
                        peer, differing = s.buckets_differing, pulled = s.pulled, pushed = s.pushed,
                        took_ms = s.took.as_millis() as u64, "directory anti-entropy round"),
                    Ok(_) => {}
                    Err(e) => tracing::debug!(peer, %e, "directory anti-entropy round failed"),
                }
            }
        });
    }
}

#[cfg(test)]
#[path = "directory_sync_tests.rs"]
mod tests;
