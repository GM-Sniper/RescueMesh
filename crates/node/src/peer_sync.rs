//! P4, D-08: every node keeps its own copy of committed records and refills it from a live
//! peer on rejoin (Bayou-style anti-entropy). Design and test results: docs/p4-peer-sync.md.
//!
//! # The store stays the referee
//! Nothing here decides a commit. A record enters the copies only after the store said
//! `Committed` (create-if-absent / D-13 decision record) or a resolve returned `Ok`. A lookup
//! the copy cannot answer goes to the store (today's path), so correctness never depends on
//! the copy being complete: a node that commits and dies before pushing loses nothing.
//!
//! # What is copied
//! Committed plans (`requests/`, with their incident) and resolutions (`resolutions/`).
//! Not claims, the pending queue or decision records: they stay store-only. Records are keyed
//! like the store (`requests/<id>`, `resolutions/<id>`). Both kinds are written once, so two
//! records with one key must be equal; [`Copy::apply`] keeps the first and counts a conflict.
//! Directory entries can be added as a third kind whose merge keeps the highest epoch.
//!
//! # Numbering
//! Each record a node commits gets `(origin node_id, incarnation, seq)`:
//! - the incarnation is claimed at startup with create-if-absent on
//!   `incarnations/<node_id>/<n>`, taking the next free `n`;
//! - `seq` starts at 1 per incarnation.
//!
//! A restarted node never reuses a number it may have given out before it died, even if no
//! live peer holds that record (see the incarnation test). Each node's version vector holds,
//! per `(origin, incarnation)`, the highest contiguous `seq` it has.
//!
//! # Messages
//! - After a successful commit the node pushes the record to every peer (`PushRecords`),
//!   through one ordered outbox per peer. Fire-and-forget: the commit reply never waits.
//! - A receiver that sees a gap (12 without 11) asks for that stream with `SyncSince`.
//! - Rejoin: before the node is ready it sends its vector to every peer at once and takes the
//!   first answer (`SyncSince`), then pushes back what that peer lacked and syncs with the
//!   others in the background. No answer within 2 s: it loads from the store instead.
//! - Every 10 s, one peer in turn: the same exchange (anti-entropy), which also repairs a
//!   lost last push that no later push would reveal as a gap.
//!
//! # D-08c: store-loaded records sync like any other
//! - A node that loads its copy from the store numbers every loaded record as its own,
//!   `(self, incarnation, next seq)` in key order, so ordinary `SyncSince` carries them.
//! - Lowest id loads, the others wait: a rejoining node syncs only from a peer whose copy is
//!   READY. With none, it waits for a lower-id node that will load for everyone: at most 5 s
//!   while that node is still STARTING, and while it is LOADING only as long as its
//!   `load_progress` keeps moving (5 s without progress ends the wait). Then it loads itself;
//!   the safety net absorbs the second load. The state travels in `SyncSinceReply.copy_state`.
//! - Safety net: a record under a new number whose key the node already holds, identical, is
//!   not stored again, but its number is recorded (the stream points at the record already
//!   held), so nothing is resent or seen as a gap. Different contents: a conflict, and the key
//!   is re-read from the store, which is the referee.
//! - Closed streams retire: once a later incarnation of the origin exists and every node's
//!   vector (heard after the stream closed) shows it whole, it leaves the vector and the
//!   origin's floor moves past it. Its records stay, numbers included, so a node that has not
//!   got them (one just restarted, with no floor) still receives them.
//! - The convergence hash covers every record, by key (`requests/<id>`, `resolutions/<id>`).
//!
//! # Hooks in other people's code (each marked `// P4 peer-sync hook (D-08)`)
//! (a) main.rs wraps the S3 store with [`PeerSync::wrap`]: every commit and resolve (Submit,
//!     dispatcher, Resolve) already goes through the store, so the push sits right after the
//!     store's `Committed` in [`PeerSyncStore`], in one place. main.rs also serves the RPCs.
//! (b) rejoin.rs: one extra readiness condition, [`rejoin_condition`]; NodeState holds the
//!     handle it reads (`peer_sync`).
//! (c) proto: the `PeerSync` service and its messages, new only.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use common::NodeId;
use common::config::{ClusterConfig, SharedStateConfig};
use common::conversions::{incident_from_pb, incident_to_pb, plan_from_pb, plan_to_pb};
use common::domain::{Incident, IncidentId, IncidentStatus, Plan, Snapshot};
use common::pb;
use common::pb::peer_sync_client::PeerSyncClient;
use common::pb::peer_sync_server::{PeerSync as PeerSyncRpc, PeerSyncServer};
use common::shared_state::{CommitOutcome, PendingIncident, SharedState, StateUnavailable};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use reqwest::{Client, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

use crate::s3_store::{RequestRecord, ResolutionRecord};
use crate::state::NodeState;

/// Rejoin: how long to wait for the first peer's answer before loading from the store.
pub const REJOIN_PEER_WAIT: Duration = Duration::from_secs(2);
/// One push batch to one peer. A dead peer costs its outbox this much per batch.
const PUSH_TIMEOUT: Duration = Duration::from_secs(1);
/// One `SyncSince` page after the first.
const PAGE_TIMEOUT: Duration = Duration::from_secs(5);
/// Background anti-entropy: one peer every this often.
pub const ANTI_ENTROPY_EVERY: Duration = Duration::from_secs(10);
/// Records per `SyncSince` reply (about 150 bytes each).
const PAGE_RECORDS: usize = 5_000;
/// Records per `PushRecords` call when an outbox has a backlog.
const MAX_PUSH_BATCH: usize = 500;
/// Pushes waiting for one peer. Full: the push is dropped and repaired later (gap/anti-entropy).
const OUTBOX_CAPACITY: usize = 10_000;
/// gRPC message limit for both RPCs (tonic's default is 4 MB).
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
/// Store fallback: parallel GETs.
const STORE_READS_AT_ONCE: usize = 32;
/// D-08c: how often a waiting node asks the lower-id loader whether its copy is ready.
const LOADER_POLL: Duration = Duration::from_millis(100);
/// D-08c: the longest a node waits for a lower-id node that is still STARTING (counted from
/// when it first saw it starting). A healthy node is READY or LOADING well within this; one
/// hung in its boot must not keep the others unready past the 20 s failure budget.
pub const STARTING_WAIT: Duration = Duration::from_secs(5);
/// D-08c: a LOADING lower-id node is waited for only while its `load_progress` moves; this
/// long without progress ends the wait.
pub const LOADING_STALL: Duration = Duration::from_secs(5);

/// One stream of numbers: `(origin node_id, incarnation)`.
pub type StreamId = (NodeId, u64);

/// A committed record's content. Its key is the store key it mirrors.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum Body {
    Plan {
        request_id: String,
        incident: Incident,
        plan: Plan,
    },
    Resolution {
        request_id: String,
        incident_id: IncidentId,
    },
}

impl Body {
    pub fn key(&self) -> String {
        match self {
            Body::Plan { request_id, .. } => format!("requests/{request_id}"),
            Body::Resolution { request_id, .. } => format!("resolutions/{request_id}"),
        }
    }
}

/// A record with its number.
#[derive(Debug, Clone)]
pub struct Numbered {
    pub origin: NodeId,
    pub incarnation: u64,
    pub seq: u64,
    pub body: Arc<Body>,
}

impl Numbered {
    fn stream(&self) -> StreamId {
        (self.origin, self.incarnation)
    }
}

// ---- The copy -----------------------------------------------------------------------------

#[derive(Default)]
struct StreamLog {
    /// Highest seq such that 1..=contig are all held: this stream's version-vector entry.
    contig: u64,
    /// Every record held, including any past a gap.
    recs: BTreeMap<u64, Arc<Body>>,
}

/// What this node last heard of a peer's vector (D-08c, for retiring closed streams).
struct View {
    at: Instant,
    vector: HashMap<StreamId, u64>,
    floors: HashMap<NodeId, u64>,
}

#[derive(Default)]
struct Copy {
    streams: BTreeMap<StreamId, StreamLog>,
    /// Every record by store key, one allocation each: what lookups read and the hash covers.
    /// A stream's entry for a record already held points at this same allocation.
    by_key: BTreeMap<String, Arc<Body>>,
    /// Last seq this node gave out in its current incarnation.
    next_seq: u64,
    /// Two different records under one number or one key. Must stay 0.
    conflicts: u64,
    /// D-08c safety net: numbers recorded for a record already held under another number.
    duplicates: u64,
    /// D-08c safety net: keys whose two versions differed, to re-read from the store.
    reread: Vec<String>,
    /// D-08c: per origin, every incarnation below this is retired here.
    floors: BTreeMap<NodeId, u64>,
    /// D-08c: when this node first knew each stream was closed.
    closed_at: HashMap<StreamId, Instant>,
    /// D-08c: each peer's vector as last heard.
    views: HashMap<NodeId, View>,
}

impl Copy {
    /// Adds `n` if its number is new. Returns true if it was.
    fn apply(&mut self, n: &Numbered) -> bool {
        if let Some(have) = self.streams.get(&n.stream()).and_then(|l| l.recs.get(&n.seq)) {
            if **have != *n.body {
                self.conflicts += 1;
                tracing::warn!(origin = n.origin, incarnation = n.incarnation, seq = n.seq, "peer-sync: two records with one number");
            }
            return false;
        }
        // Merge rule. Plans and resolutions are written once (create-if-absent in the store),
        // so a key has one value. (Directory entries: keep the higher epoch.)
        let key = n.body.key();
        let held = match self.by_key.get(&key) {
            // D-08c safety net: the same record under a second number (two nodes loaded it
            // from the store, or a store load met a pushed commit). Not stored again: the
            // number points at the record already held, so the vector records it.
            Some(old) if **old == *n.body => {
                self.duplicates += 1;
                old.clone()
            }
            Some(_) => {
                self.conflicts += 1;
                self.reread.push(key.clone());
                tracing::warn!(%key, "peer-sync: two records with one key; re-reading the store");
                n.body.clone()
            }
            None => {
                self.by_key.insert(key, n.body.clone());
                n.body.clone()
            }
        };
        let log = self.streams.entry(n.stream()).or_default();
        log.recs.insert(n.seq, held);
        while log.recs.contains_key(&(log.contig + 1)) {
            log.contig += 1;
        }
        true
    }

    fn floor(&self, origin: NodeId) -> u64 {
        self.floors.get(&origin).copied().unwrap_or(0)
    }

    fn retired(&self, (origin, incarnation): StreamId) -> bool {
        incarnation < self.floor(origin)
    }

    /// `Some(contig)` if `s` holds a record past a gap.
    fn gap(&self, s: StreamId) -> Option<u64> {
        if self.retired(s) {
            return None;
        }
        let log = self.streams.get(&s)?;
        let last = *log.recs.keys().next_back()?;
        (last > log.contig).then_some(log.contig)
    }

    /// The advertised vector: retired streams are left out (the floors cover them).
    fn vector(&self) -> Vec<pb::StreamPosition> {
        self.streams
            .iter()
            .filter(|(s, _)| !self.retired(**s))
            .map(|(&(origin, incarnation), log)| pb::StreamPosition {
                origin,
                incarnation,
                seq: log.contig,
            })
            .collect()
    }

    fn floors_pb(&self) -> Vec<pb::IncarnationFloor> {
        self.floors
            .iter()
            .map(|(&origin, &below)| pb::IncarnationFloor { origin, below })
            .collect()
    }

    /// The records a holder of `have` (and `floors`) lacks, at most `max`, in seq order per
    /// stream. `only_listed`: just the streams named in `have`. Streams the holder retired are
    /// skipped; streams only this node retired are still sent to a holder without that floor.
    fn missing_for(
        &self,
        have: &[pb::StreamPosition],
        floors: &[pb::IncarnationFloor],
        only_listed: bool,
        max: usize,
    ) -> (Vec<pb::SyncedRecord>, bool) {
        let have: HashMap<StreamId, u64> =
            have.iter().map(|p| ((p.origin, p.incarnation), p.seq)).collect();
        let floors: HashMap<NodeId, u64> = floors.iter().map(|f| (f.origin, f.below)).collect();
        let mut out = Vec::new();
        for (&stream, log) in &self.streams {
            if stream.1 < floors.get(&stream.0).copied().unwrap_or(0) {
                continue;
            }
            let theirs = match have.get(&stream) {
                Some(&seq) => seq,
                None if only_listed => continue,
                None => 0,
            };
            for (&seq, body) in log.recs.range(theirs + 1..) {
                if out.len() == max {
                    return (out, true);
                }
                out.push(to_pb(&Numbered {
                    origin: stream.0,
                    incarnation: stream.1,
                    seq,
                    body: body.clone(),
                }));
            }
        }
        (out, false)
    }

    /// Remembers what `peer` holds, from a full vector it just sent.
    fn note_view(&mut self, peer: NodeId, have: &[pb::StreamPosition], floors: &[pb::IncarnationFloor]) {
        self.views.insert(
            peer,
            View {
                at: Instant::now(),
                vector: have.iter().map(|p| ((p.origin, p.incarnation), p.seq)).collect(),
                floors: floors.iter().map(|f| (f.origin, f.below)).collect(),
            },
        );
    }

    /// D-08c: retires the closed streams every node holds whole. A stream `(o, i)` is closed
    /// once a later incarnation of `o` is known: the process that numbered it is gone, so its
    /// record set is final. It retires when this node holds it with no gap, every peer's view,
    /// heard *after* this node knew it closed, shows the same position (or a floor past it), and
    /// every earlier stream of `o` this node holds is retired (floors move in order).
    /// Returns how many streams it retired.
    fn retire_closed(&mut self, me: NodeId, my_incarnation: u64, peers: &[NodeId]) -> usize {
        let now = Instant::now();
        let mut latest: HashMap<NodeId, u64> = HashMap::new();
        let mut see = |o: NodeId, i: u64| {
            let e = latest.entry(o).or_insert(0);
            *e = (*e).max(i);
        };
        see(me, my_incarnation);
        for &(o, i) in self.streams.keys() {
            see(o, i);
        }
        for v in self.views.values() {
            for &(o, i) in v.vector.keys() {
                see(o, i);
            }
            for (&o, &below) in &v.floors {
                see(o, below);
            }
        }
        let closed: Vec<StreamId> = self
            .streams
            .keys()
            .copied()
            .filter(|&(o, i)| i < latest[&o] && !self.retired((o, i)))
            .collect();
        for s in &closed {
            self.closed_at.entry(*s).or_insert(now);
        }
        let mut retired = 0;
        let mut blocked: HashSet<NodeId> = HashSet::new();
        // `closed` is in (origin, incarnation) order: each origin's oldest stream first, so a
        // stream that cannot retire yet blocks the later ones of the same origin.
        for (o, i) in closed {
            if blocked.contains(&o) {
                continue;
            }
            let log = &self.streams[&(o, i)];
            let since = self.closed_at[&(o, i)];
            let whole = log.recs.keys().next_back().is_none_or(|&last| last == log.contig);
            let everyone = peers.iter().all(|p| {
                self.views.get(p).is_some_and(|v| {
                    v.at > since
                        && (v.vector.get(&(o, i)) == Some(&log.contig)
                            || v.floors.get(&o).is_some_and(|&f| f > i))
                })
            });
            if whole && everyone {
                self.floors.insert(o, i + 1);
                retired += 1;
            } else {
                blocked.insert(o);
            }
        }
        retired
    }

    /// FNV-1a 64 over every record, sorted by key: equal copies, equal hash.
    fn hash(&self) -> String {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mut feed = |bytes: &[u8]| {
            for &b in bytes {
                h ^= b as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        for (key, body) in &self.by_key {
            feed(key.as_bytes());
            feed(&[0]);
            feed(&serde_json::to_vec(&**body).unwrap_or_default());
            feed(b"\n");
        }
        format!("{h:016x}")
    }
}

// ---- Wire format --------------------------------------------------------------------------

fn to_pb(n: &Numbered) -> pb::SyncedRecord {
    use pb::synced_record::Body as B;
    let body = match &*n.body {
        Body::Plan {
            request_id,
            incident,
            plan,
        } => B::Plan(pb::CommittedPlan {
            request_id: request_id.clone(),
            incident: Some(incident_to_pb(incident)),
            plan: Some(plan_to_pb(plan)),
        }),
        Body::Resolution {
            request_id,
            incident_id,
        } => B::Resolution(pb::ResolvedIncident {
            request_id: request_id.clone(),
            incident_id: *incident_id,
        }),
    };
    pb::SyncedRecord {
        origin: n.origin,
        incarnation: n.incarnation,
        seq: n.seq,
        body: Some(body),
    }
}

fn from_pb(r: pb::SyncedRecord) -> Result<Numbered, String> {
    use pb::synced_record::Body as B;
    if r.seq == 0 || r.incarnation == 0 {
        return Err("seq and incarnation start at 1".into());
    }
    let body = match r.body.ok_or("record has no body")? {
        B::Plan(p) => Body::Plan {
            request_id: p.request_id,
            incident: incident_from_pb(p.incident.ok_or("plan record has no incident")?)?,
            plan: plan_from_pb(p.plan.ok_or("plan record has no plan")?),
        },
        B::Resolution(r) => Body::Resolution {
            request_id: r.request_id,
            incident_id: r.incident_id,
        },
    };
    Ok(Numbered {
        origin: r.origin,
        incarnation: r.incarnation,
        seq: r.seq,
        body: Arc::new(body),
    })
}

// ---- The store, for incarnations and the fallback path ------------------------------------

/// Plain HTTP to the S3 gateway (the same bucket S3Store uses), for the two things this module
/// needs that the `SharedState` interface does not offer.
pub struct Durable {
    http: Client,
    base: String,
    /// D-08c: keys listed + records read so far, reported while LOADING.
    progress: AtomicU64,
}

impl Durable {
    pub fn new(cfg: &SharedStateConfig, http: Client) -> Self {
        Durable {
            http,
            base: format!("{}/{}", cfg.endpoint.trim_end_matches('/'), cfg.bucket),
            progress: AtomicU64::new(0),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StateUnavailable> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = format!("{}?list-type=2&prefix={}&max-keys=1000", self.base, encode(prefix));
            if let Some(t) = &token {
                url.push_str("&continuation-token=");
                url.push_str(&encode(t));
            }
            let resp = self.http.get(&url).send().await.map_err(transport)?;
            if !resp.status().is_success() {
                return Err(unavailable(format!("LIST {prefix}: HTTP {}", resp.status())));
            }
            let body = resp.text().await.map_err(transport)?;
            let page = xml_values(&body, "Key");
            self.progress.fetch_add(page.len() as u64, Ordering::Relaxed);
            keys.extend(page);
            let truncated = xml_values(&body, "IsTruncated").first().is_some_and(|v| v == "true");
            match xml_values(&body, "NextContinuationToken").into_iter().next() {
                Some(t) if truncated => token = Some(t),
                _ => break,
            }
        }
        Ok(keys)
    }

    async fn get<T: DeserializeOwned>(&self, prefix: &str, id: &str) -> Result<Option<T>, StateUnavailable> {
        let url = format!("{}/{prefix}{}", self.base, encode(id));
        let resp = self.http.get(&url).send().await.map_err(transport)?;
        match resp.status() {
            StatusCode::NOT_FOUND => Ok(None),
            s if s.is_success() => {
                let bytes = resp.bytes().await.map_err(transport)?;
                self.progress.fetch_add(1, Ordering::Relaxed);
                serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|e| unavailable(format!("{prefix}{id}: unreadable JSON: {e}")))
            }
            s => Err(unavailable(format!("GET {prefix}{id}: HTTP {s}"))),
        }
    }

    /// The next free incarnation of `node`: create-if-absent on `incarnations/<node>/<n>`.
    pub async fn claim_incarnation(&self, node: NodeId) -> Result<u64, StateUnavailable> {
        let prefix = format!("incarnations/{node}/");
        let taken = self
            .list(&prefix)
            .await?
            .iter()
            .filter_map(|k| k.strip_prefix(&prefix)?.parse::<u64>().ok())
            .max()
            .unwrap_or(0);
        let mut n = taken + 1;
        loop {
            let body = serde_json::json!({ "node_id": node, "incarnation": n, "at_ms": now_ms() });
            let resp = self
                .http
                .put(format!("{}/{prefix}{n:010}", self.base))
                .header("If-None-Match", "*")
                .body(body.to_string())
                .send()
                .await
                .map_err(transport)?;
            match resp.status() {
                s if s.is_success() => return Ok(n),
                // Another start of the same node id got there first: take the next one.
                StatusCode::PRECONDITION_FAILED => n += 1,
                s => return Err(unavailable(format!("PUT {prefix}{n}: HTTP {s}"))),
            }
        }
    }

    /// D-08c safety net: one record as the store holds it (`requests/<id>` or `resolutions/<id>`).
    pub async fn get_body(&self, key: &str) -> Result<Option<Body>, StateUnavailable> {
        if let Some(id) = key.strip_prefix("requests/") {
            Ok(self.get::<RequestRecord>("requests/", id).await?.map(|rec| Body::Plan {
                request_id: id.to_string(),
                incident: rec.incident,
                plan: rec.plan,
            }))
        } else if let Some(id) = key.strip_prefix("resolutions/") {
            Ok(self.get::<ResolutionRecord>("resolutions/", id).await?.map(|rec| Body::Resolution {
                request_id: rec.request_id,
                incident_id: rec.incident_id,
            }))
        } else {
            Ok(None)
        }
    }

    /// Fallback path: every committed plan and resolution in the store.
    pub async fn load_committed(&self) -> Result<Vec<Body>, StateUnavailable> {
        let mut out = Vec::new();
        let ids = |keys: Vec<String>, prefix: &str| -> Vec<String> {
            keys.iter().filter_map(|k| k.strip_prefix(prefix).map(str::to_string)).collect()
        };
        let plans = ids(self.list("requests/").await?, "requests/");
        let reads: Vec<_> = futures_util::stream::iter(plans)
            .map(|id| async move {
                self.get::<RequestRecord>("requests/", &id).await.map(|r| (id, r))
            })
            .buffer_unordered(STORE_READS_AT_ONCE)
            .collect()
            .await;
        for r in reads {
            if let (request_id, Some(rec)) = r? {
                out.push(Body::Plan {
                    request_id,
                    incident: rec.incident,
                    plan: rec.plan,
                });
            }
        }
        let resolutions = ids(self.list("resolutions/").await?, "resolutions/");
        let reads: Vec<_> = futures_util::stream::iter(resolutions)
            .map(|id| async move { self.get::<ResolutionRecord>("resolutions/", &id).await })
            .buffer_unordered(STORE_READS_AT_ONCE)
            .collect()
            .await;
        for r in reads {
            if let Some(rec) = r? {
                out.push(Body::Resolution {
                    request_id: rec.request_id,
                    incident_id: rec.incident_id,
                });
            }
        }
        Ok(out)
    }
}

// ---- PeerSync -----------------------------------------------------------------------------

/// Counters, for the tests, the docs and the logs.
#[derive(Default, Debug)]
pub struct Stats {
    pub pushed: AtomicU64,
    pub received: AtomicU64,
    pub gap_requests: AtomicU64,
    pub gaps_filled: AtomicU64,
    pub outbox_full: AtomicU64,
    /// Records sent to peers in `SyncSince` replies and push-backs (D-08c: must go quiet).
    pub served: AtomicU64,
    /// D-08c: keys re-read from the store after two versions met.
    pub rereads: AtomicU64,
    /// D-08c: closed streams retired from this node's vector.
    pub retired: AtomicU64,
}

/// What one `pull` learned from the peer.
struct Pulled {
    applied: usize,
    has: Vec<pb::StreamPosition>,
    floors: Vec<pb::IncarnationFloor>,
    state: pb::CopyState,
}

/// D-08c: a copy that a rejoining node may sync from. A node without D-08c sends no state
/// (UNSPECIFIED) and keeps the old behaviour: it counts as ready.
fn is_ready(state: pb::CopyState) -> bool {
    matches!(state, pb::CopyState::Ready | pb::CopyState::Unspecified)
}

fn state_of(raw: i32) -> pb::CopyState {
    pb::CopyState::try_from(raw).unwrap_or(pb::CopyState::Unspecified)
}

/// Where the copy came from on the last rejoin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejoinSource {
    Peer(NodeId),
    Store,
}

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)] // `records` is read by the tests and the log line's Debug
pub struct RejoinOutcome {
    pub source: RejoinSource,
    /// Records applied (from the peer) or loaded (from the store).
    pub records: usize,
    pub took: Duration,
}

/// One node's copy of the committed records, and its side of the protocol.
pub struct PeerSync {
    me: NodeId,
    incarnation: u64,
    /// Tests only: number like a naive design (no incarnation; continue from the peers' seq).
    naive: bool,
    copy: Mutex<Copy>,
    peers: BTreeMap<NodeId, PeerSyncClient<Channel>>,
    outboxes: BTreeMap<NodeId, mpsc::Sender<Numbered>>,
    durable: Durable,
    /// Set by `attach`: read for the mute (a muted node sends and answers nothing).
    node: OnceLock<Weak<NodeState>>,
    /// Streams with a gap request in flight (one at a time per stream).
    repairing: Mutex<HashSet<StreamId>>,
    next_peer: AtomicUsize,
    last_rejoin: Mutex<Option<RejoinOutcome>>,
    /// D-08c: this copy's state (`pb::CopyState`), sent in every `SyncSince` reply. STARTING
    /// until the first rejoin finishes.
    state: AtomicU8,
    pub stats: Stats,
    /// Tests only: drop the pushes for which this returns true.
    #[cfg(test)]
    drop_push: Mutex<Option<Box<dyn Fn(NodeId, &Numbered) -> bool + Send + Sync>>>,
}

impl PeerSync {
    /// Production: claims this node's incarnation in the store, prepares lazy clients for the
    /// peers (dials nothing yet) and starts one outbox task per peer.
    pub async fn start(me: NodeId, cfg: &ClusterConfig) -> anyhow::Result<Arc<Self>> {
        let http = Client::builder()
            .timeout(Duration::from_millis(cfg.shared_state.request_timeout_ms))
            .no_proxy()
            .build()?;
        Self::start_with(me, cfg, http, false).await
    }

    pub(crate) async fn start_with(
        me: NodeId,
        cfg: &ClusterConfig,
        http: Client,
        naive: bool,
    ) -> anyhow::Result<Arc<Self>> {
        let durable = Durable::new(&cfg.shared_state, http);
        let incarnation = if naive { 1 } else { durable.claim_incarnation(me).await? };
        let mut peers = BTreeMap::new();
        let mut outboxes = BTreeMap::new();
        let mut receivers = Vec::new();
        for p in cfg.peers(me) {
            let endpoint = Endpoint::from_shared(format!("http://{}", p.addr))?
                .connect_timeout(cfg.timing.connect_timeout());
            let client = PeerSyncClient::new(endpoint.connect_lazy())
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            let (tx, rx) = mpsc::channel(OUTBOX_CAPACITY);
            peers.insert(p.id, client.clone());
            outboxes.insert(p.id, tx);
            receivers.push((p.id, client, rx));
        }
        let sync = Arc::new(PeerSync {
            me,
            incarnation,
            naive,
            copy: Mutex::new(Copy::default()),
            peers,
            outboxes,
            durable,
            node: OnceLock::new(),
            repairing: Mutex::new(HashSet::new()),
            next_peer: AtomicUsize::new(0),
            last_rejoin: Mutex::new(None),
            state: AtomicU8::new(pb::CopyState::Starting as u8),
            stats: Stats::default(),
            #[cfg(test)]
            drop_push: Mutex::new(None),
        });
        for (peer, client, rx) in receivers {
            tokio::spawn(run_outbox(Arc::downgrade(&sync), peer, client, rx));
        }
        tracing::info!(node = me, incarnation, "peer-sync: incarnation claimed");
        Ok(sync)
    }

    /// Hook (a): the store every handler uses, with the copy in front of it.
    // NOTE(P4 -> P1, P3, P5): main.rs wraps the S3 store with this, so commits and resolves are
    // pushed to peers. state.rs gets one field, rejoin.rs one call, the proto a new PeerSync service;
    // nothing existing changes. Only active with the S3 backend.
    pub fn wrap(self: &Arc<Self>, inner: Arc<dyn SharedState>) -> Arc<dyn SharedState> {
        Arc::new(PeerSyncStore {
            inner,
            sync: self.clone(),
        })
    }

    /// Links the copy to its node (mute, readiness handle) and starts anti-entropy.
    pub fn attach(self: &Arc<Self>, node: &Arc<NodeState>) {
        let _ = self.node.set(Arc::downgrade(node));
        let _ = node.peer_sync.set(self.clone());
        self.spawn_anti_entropy(ANTI_ENTROPY_EVERY);
    }

    /// The gRPC service for this copy, ready for `Server::add_service`.
    pub fn server(self: &Arc<Self>) -> PeerSyncServer<PeerSyncService> {
        PeerSyncService::new(Arc::new(RwLock::new(Some(self.clone())))).into_server()
    }

    #[allow(dead_code)] // tests
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    #[allow(dead_code)] // tests
    pub fn last_rejoin(&self) -> Option<RejoinOutcome> {
        *self.last_rejoin.lock().unwrap()
    }

    fn node(&self) -> Option<Arc<NodeState>> {
        self.node.get().and_then(Weak::upgrade)
    }

    fn muted(&self) -> bool {
        self.node().is_some_and(|n| n.is_muted())
    }

    fn numbered_count(&self) -> usize {
        self.copy.lock().unwrap().streams.values().map(|l| l.recs.len()).sum()
    }

    /// The debug call: (hash over the sorted records, number of records).
    pub fn copy_hash(&self) -> (String, usize) {
        let c = self.copy.lock().unwrap();
        (c.hash(), c.by_key.len())
    }

    /// Keys held (numbered records), sorted.
    #[allow(dead_code)] // tests
    pub fn keys(&self) -> Vec<String> {
        self.copy.lock().unwrap().by_key.keys().cloned().collect()
    }

    #[allow(dead_code)] // tests
    pub fn conflicts(&self) -> u64 {
        self.copy.lock().unwrap().conflicts
    }

    /// D-08c: numbers recorded for records already held under another number.
    #[allow(dead_code)] // tests
    pub fn duplicates(&self) -> u64 {
        self.copy.lock().unwrap().duplicates
    }

    /// D-08c: lines in the advertised vector (retired streams are not in it).
    #[allow(dead_code)] // tests
    pub fn vector_lines(&self) -> usize {
        self.copy.lock().unwrap().vector().len()
    }

    /// D-08c: per origin, the incarnations below this are retired here.
    #[allow(dead_code)] // tests
    pub fn floors(&self) -> BTreeMap<NodeId, u64> {
        self.copy.lock().unwrap().floors.clone()
    }

    pub fn copy_state(&self) -> pb::CopyState {
        state_of(self.state.load(Ordering::Relaxed) as i32)
    }

    fn set_state(&self, state: pb::CopyState) {
        self.state.store(state as u8, Ordering::Relaxed);
    }

    /// Tests: a node brought up without a rejoin (as if it had found an empty bucket).
    #[cfg(test)]
    pub fn mark_ready(&self) {
        self.set_state(pb::CopyState::Ready);
    }

    /// Tests: distinct record allocations held, over the key map and every stream. Equal to
    /// the number of keys when no record is stored twice.
    #[cfg(test)]
    pub fn distinct_bodies(&self) -> usize {
        let c = self.copy.lock().unwrap();
        let mut seen: HashSet<*const Body> = c.by_key.values().map(Arc::as_ptr).collect();
        for log in c.streams.values() {
            seen.extend(log.recs.values().map(Arc::as_ptr));
        }
        seen.len()
    }

    /// The plan stored for `request_id`, if the copy has it.
    pub fn lookup_plan(&self, request_id: &str) -> Option<Plan> {
        let c = self.copy.lock().unwrap();
        let key = format!("requests/{request_id}");
        match c.by_key.get(&key).map(|b| &**b) {
            Some(Body::Plan { plan, .. }) => Some(plan.clone()),
            _ => None,
        }
    }

    /// Numbers a record the store just committed, adds it to the copy and queues the push.
    fn record_committed(&self, body: Body) {
        let mut c = self.copy.lock().unwrap();
        // A resolve repeated on this node: already numbered once, nothing new to tell.
        if matches!(body, Body::Resolution { .. }) && c.by_key.get(&body.key()).is_some_and(|b| **b == body) {
            return;
        }
        c.next_seq += 1;
        let n = Numbered {
            origin: self.me,
            incarnation: self.incarnation,
            seq: c.next_seq,
            body: Arc::new(body),
        };
        c.apply(&n);
        // Under the lock, so every outbox gets the records in seq order. try_send never waits.
        for tx in self.outboxes.values() {
            if tx.try_send(n.clone()).is_err() {
                self.stats.outbox_full.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Applies records from a peer. Returns how many were new and which streams now have a gap.
    fn apply_records(self: &Arc<Self>, records: Vec<pb::SyncedRecord>) -> (usize, Vec<StreamId>) {
        let mut c = self.copy.lock().unwrap();
        let mut new = 0;
        let mut touched = HashSet::new();
        for r in records {
            match from_pb(r) {
                Ok(n) => {
                    touched.insert(n.stream());
                    if c.apply(&n) {
                        new += 1;
                    }
                }
                Err(why) => tracing::warn!(%why, "peer-sync: unreadable record skipped"),
            }
        }
        let gaps = touched.into_iter().filter(|&s| c.gap(s).is_some()).collect();
        let reread = std::mem::take(&mut c.reread);
        drop(c);
        self.reread_conflicts(reread);
        (new, gaps)
    }

    /// D-08c safety net: two versions of one key met. The store is the referee: re-read it.
    fn reread_conflicts(self: &Arc<Self>, keys: Vec<String>) {
        for key in keys {
            self.stats.rereads.fetch_add(1, Ordering::Relaxed);
            let me = self.clone();
            tokio::spawn(async move {
                match me.durable.get_body(&key).await {
                    Ok(Some(body)) => {
                        me.copy.lock().unwrap().by_key.insert(key, Arc::new(body));
                    }
                    Ok(None) => tracing::warn!(%key, "peer-sync: conflicting key is not in the store"),
                    Err(why) => tracing::warn!(%key, %why, "peer-sync: re-read failed"),
                }
            });
        }
    }

    /// D-08c: retires what can be retired, after a peer's vector was heard.
    fn retire(&self, c: &mut Copy) {
        let peers: Vec<NodeId> = self.peers.keys().copied().collect();
        let n = c.retire_closed(self.me, self.incarnation, &peers);
        if n > 0 {
            self.stats.retired.fetch_add(n as u64, Ordering::Relaxed);
            tracing::debug!(retired = n, floors = ?c.floors, "peer-sync: closed streams retired");
        }
    }

    /// D-08c: numbers every record loaded from the store as this node's own, in key order.
    fn number_loaded(self: &Arc<Self>, bodies: Vec<Body>) -> usize {
        let mut keyed: Vec<(String, Body)> = bodies.into_iter().map(|b| (b.key(), b)).collect();
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        let loaded = keyed.len();
        let mut c = self.copy.lock().unwrap();
        for (_, body) in keyed {
            c.next_seq += 1;
            let n = Numbered {
                origin: self.me,
                incarnation: self.incarnation,
                seq: c.next_seq,
                body: Arc::new(body),
            };
            c.apply(&n);
        }
        let reread = std::mem::take(&mut c.reread);
        drop(c);
        self.reread_conflicts(reread);
        loaded
    }

    fn vector(&self, only: Option<&[StreamId]>) -> Vec<pb::StreamPosition> {
        let c = self.copy.lock().unwrap();
        match only {
            None => c.vector(),
            Some(streams) => streams
                .iter()
                .map(|&(origin, incarnation)| pb::StreamPosition {
                    origin,
                    incarnation,
                    seq: c.streams.get(&(origin, incarnation)).map_or(0, |l| l.contig),
                })
                .collect(),
        }
    }

    /// Server side of `PushRecords`.
    pub fn handle_push(self: &Arc<Self>, req: pb::PushRecordsRequest) -> pb::PushRecordsReply {
        let (new, gaps) = self.apply_records(req.records);
        self.stats.received.fetch_add(new as u64, Ordering::Relaxed);
        for stream in gaps {
            self.repair(stream, req.from_node);
        }
        pb::PushRecordsReply { node_id: self.me }
    }

    /// Server side of `SyncSince`.
    pub fn handle_sync(&self, req: pb::SyncSinceRequest) -> pb::SyncSinceReply {
        let max = match req.max_records as usize {
            0 => PAGE_RECORDS,
            n => n.min(PAGE_RECORDS),
        };
        let mut c = self.copy.lock().unwrap();
        if !req.only_listed && self.peers.contains_key(&req.from_node) {
            c.note_view(req.from_node, &req.have, &req.floors);
            self.retire(&mut c);
        }
        let (records, more) = c.missing_for(&req.have, &req.floors, req.only_listed, max);
        self.stats.served.fetch_add(records.len() as u64, Ordering::Relaxed);
        pb::SyncSinceReply {
            node_id: self.me,
            records,
            has: c.vector(),
            more,
            copy_hash: c.hash(),
            copy_records: c.by_key.len() as u64,
            copy_state: self.copy_state() as i32,
            floors: c.floors_pb(),
            load_progress: self.durable.progress.load(Ordering::Relaxed),
        }
    }

    /// Asks `peer` for what this copy lacks (all streams, or only `only`), page by page.
    /// The first page must come within `first_wait`. Returns the records applied and what the
    /// peer said about itself (vector, floors, copy state).
    async fn pull(
        self: &Arc<Self>,
        peer: NodeId,
        only: Option<Vec<StreamId>>,
        first_wait: Duration,
    ) -> Result<Pulled, String> {
        let mut client = self.peers.get(&peer).cloned().ok_or("unknown peer")?;
        let mut applied = 0;
        let mut wait = first_wait;
        loop {
            if self.muted() {
                return Err("muted".into());
            }
            let req = pb::SyncSinceRequest {
                from_node: self.me,
                have: self.vector(only.as_deref()),
                only_listed: only.is_some(),
                max_records: 0,
                floors: self.copy.lock().unwrap().floors_pb(),
            };
            let reply = timeout(wait, client.sync_since(req))
                .await
                .map_err(|_| format!("node {peer}: no answer"))?
                .map_err(|s| format!("node {peer}: {}", s.message()))?
                .into_inner();
            let more = reply.more;
            let state = state_of(reply.copy_state);
            let (new, gaps) = self.apply_records(reply.records);
            applied += new;
            {
                let mut c = self.copy.lock().unwrap();
                c.note_view(peer, &reply.has, &reply.floors);
                self.retire(&mut c);
            }
            for stream in gaps {
                self.repair(stream, peer);
            }
            // `new == 0`: the peer's page held only records past a gap we cannot fill from it.
            if !more || new == 0 {
                return Ok(Pulled {
                    applied,
                    has: reply.has,
                    floors: reply.floors,
                    state,
                });
            }
            wait = PAGE_TIMEOUT;
        }
    }

    /// Sends `peer` the records its vector `has` says it lacks.
    fn push_back(self: &Arc<Self>, peer: NodeId, has: Vec<pb::StreamPosition>, floors: Vec<pb::IncarnationFloor>) {
        let (records, _) = self.copy.lock().unwrap().missing_for(&has, &floors, false, usize::MAX);
        if records.is_empty() {
            return;
        }
        self.stats.served.fetch_add(records.len() as u64, Ordering::Relaxed);
        let Some(mut client) = self.peers.get(&peer).cloned() else { return };
        let me = self.me;
        tokio::spawn(async move {
            let mut records = records;
            while !records.is_empty() {
                let rest = records.split_off(records.len().min(PAGE_RECORDS));
                let req = pb::PushRecordsRequest { from_node: me, records };
                if !matches!(timeout(PAGE_TIMEOUT, client.push_records(req)).await, Ok(Ok(_))) {
                    return;
                }
                records = rest;
            }
        });
    }

    /// One anti-entropy exchange with `peer`: pull what we lack, push back what it lacks.
    pub async fn sync_with(self: &Arc<Self>, peer: NodeId) -> Result<usize, String> {
        let p = self.pull(peer, None, PAGE_TIMEOUT).await?;
        self.push_back(peer, p.has, p.floors);
        Ok(p.applied)
    }

    /// Gap repair: ask the sender first, then the other peers, for `stream`.
    fn repair(self: &Arc<Self>, stream: StreamId, prefer: NodeId) {
        if !self.repairing.lock().unwrap().insert(stream) {
            return;
        }
        self.stats.gap_requests.fetch_add(1, Ordering::Relaxed);
        let me = self.clone();
        tokio::spawn(async move {
            let order: Vec<NodeId> = std::iter::once(prefer)
                .chain(me.peers.keys().copied().filter(|&p| p != prefer))
                .filter(|p| me.peers.contains_key(p))
                .collect();
            for peer in order {
                if me.pull(peer, Some(vec![stream]), PAGE_TIMEOUT).await.is_ok()
                    && me.copy.lock().unwrap().gap(stream).is_none()
                {
                    me.stats.gaps_filled.fetch_add(1, Ordering::Relaxed);
                    break;
                }
            }
            me.repairing.lock().unwrap().remove(&stream);
        });
    }

    /// Hook (b)'s work: refill the copy before the node is ready. Sends the vector to every
    /// peer at once and syncs from the first whose copy is READY. None ready (D-08c): if a
    /// lower-id node is still starting or loading, wait for it (see `wait_until_ready`) and
    /// sync from it; if it never gets there, or there is none, load from the store and number
    /// the records as this node's own.
    pub async fn rejoin_sync(self: &Arc<Self>) -> RejoinOutcome {
        let started = Instant::now();
        let held_before = self.numbered_count();
        self.set_state(pb::CopyState::Starting);
        // When each lower-id node was first seen still starting: the 5 s cap runs from there.
        let mut starting_since: HashMap<NodeId, Instant> = HashMap::new();
        loop {
            let mut calls: FuturesUnordered<_> = self
                .peers
                .keys()
                .map(|&peer| {
                    let me = self.clone();
                    async move { (peer, me.pull(peer, None, REJOIN_PEER_WAIT).await) }
                })
                .collect();
            let mut busy_lower: Option<NodeId> = None;
            let mut seen_starting: Vec<(NodeId, Instant)> = Vec::new(); // when the answer came
            while let Some((peer, result)) = calls.next().await {
                match result {
                    Ok(p) if is_ready(p.state) => {
                        drop(calls);
                        // Every pull applies what it gets, so count the copy's growth, not the
                        // winner's share.
                        let applied = self.numbered_count() - held_before;
                        if self.naive {
                            let mut c = self.copy.lock().unwrap();
                            c.next_seq = c.streams.get(&(self.me, 1)).map_or(0, |l| l.contig);
                        }
                        self.push_back(peer, p.has, p.floors);
                        // The others may hold what this peer did not: exchange with them too.
                        for &other in self.peers.keys().filter(|&&p| p != peer) {
                            let me = self.clone();
                            tokio::spawn(async move { me.sync_with(other).await });
                        }
                        self.set_state(pb::CopyState::Ready);
                        return self.finish_rejoin(RejoinSource::Peer(peer), applied, started);
                    }
                    // Answered, but its copy is still being filled (STARTING or LOADING).
                    Ok(p) if peer < self.me => {
                        busy_lower = Some(busy_lower.map_or(peer, |b| b.min(peer)));
                        if p.state == pb::CopyState::Starting {
                            seen_starting.push((peer, Instant::now()));
                        }
                    }
                    Ok(_) => {}
                    Err(why) => tracing::debug!(%why, "peer-sync: rejoin peer did not answer"),
                }
            }
            for (p, at) in seen_starting {
                starting_since.entry(p).or_insert(at);
            }
            let now = Instant::now();
            // D-08c: lowest id loads, the others wait for it and then sync from it. A wait that
            // ends without a ready copy goes straight to the store: no second round of waiting.
            match busy_lower {
                Some(lower) => {
                    let since = *starting_since.entry(lower).or_insert(now);
                    if !self.wait_until_ready(lower, since).await {
                        break;
                    }
                }
                None => break,
            }
        }
        // No ready copy, and no lower-id loader got there: load from the store, numbering
        // every record as this node's own so it syncs like any other (D-08c). If the lower
        // node loads too after all, the safety net records the second numbers.
        self.set_state(pb::CopyState::Loading);
        loop {
            match self.durable.load_committed().await {
                Ok(bodies) => {
                    let n = self.number_loaded(bodies);
                    self.set_state(pb::CopyState::Ready);
                    return self.finish_rejoin(RejoinSource::Store, n, started);
                }
                Err(why) => {
                    tracing::warn!(%why, "peer-sync: store fallback failed; retrying");
                    sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    /// D-08c: asks `peer` every 100 ms whether its copy is ready. True once it is. False, and
    /// the caller loads itself, when the peer:
    /// - stops answering;
    /// - is still STARTING `STARTING_WAIT` after `starting_since` (hung in its boot?);
    /// - is LOADING but its `load_progress` has not moved for `LOADING_STALL`.
    async fn wait_until_ready(&self, peer: NodeId, starting_since: Instant) -> bool {
        let Some(mut client) = self.peers.get(&peer).cloned() else { return false };
        tracing::info!(node = self.me, loader = peer, "peer-sync: waiting for a lower-id node's copy");
        let mut progress: Option<(u64, Instant)> = None; // last progress seen, and when it moved
        loop {
            let ask = pb::SyncSinceRequest {
                from_node: self.me,
                have: vec![],
                only_listed: true, // just the state, no records
                max_records: 0,
                floors: vec![],
            };
            let reply = match timeout(REJOIN_PEER_WAIT, client.sync_since(ask)).await {
                Ok(Ok(r)) => r.into_inner(),
                _ => return false,
            };
            let now = Instant::now();
            match state_of(reply.copy_state) {
                s if is_ready(s) => return true,
                pb::CopyState::Starting => {
                    if now.duration_since(starting_since) >= STARTING_WAIT {
                        tracing::warn!(loader = peer, "peer-sync: lower-id node still starting after 5 s; loading from the store");
                        return false;
                    }
                }
                _ => {
                    // LOADING: wait while it makes progress.
                    match progress {
                        Some((last, _)) if last == reply.load_progress => {}
                        _ => progress = Some((reply.load_progress, now)),
                    }
                    let (_, moved) = progress.unwrap();
                    if now.duration_since(moved) >= LOADING_STALL {
                        tracing::warn!(loader = peer, "peer-sync: lower-id node's store load stalled; loading from the store");
                        return false;
                    }
                }
            }
            sleep(LOADER_POLL).await;
        }
    }

    fn finish_rejoin(&self, source: RejoinSource, records: usize, started: Instant) -> RejoinOutcome {
        let out = RejoinOutcome {
            source,
            records,
            took: started.elapsed(),
        };
        *self.last_rejoin.lock().unwrap() = Some(out);
        let (hash, held) = self.copy_hash();
        tracing::info!(source = ?out.source, records, took_ms = out.took.as_millis() as u64, held, %hash, "peer-sync: copy refilled");
        out
    }

    /// Every `every`: one anti-entropy exchange with the next peer in turn.
    pub fn spawn_anti_entropy(self: &Arc<Self>, every: Duration) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                sleep(every).await;
                let Some(me) = weak.upgrade() else { return };
                if me.muted() || me.peers.is_empty() {
                    continue;
                }
                let ids: Vec<NodeId> = me.peers.keys().copied().collect();
                let peer = ids[me.next_peer.fetch_add(1, Ordering::Relaxed) % ids.len()];
                if let Err(why) = me.sync_with(peer).await {
                    tracing::debug!(%why, "peer-sync: anti-entropy round skipped");
                }
            }
        });
    }

    #[cfg(test)]
    fn test_drops(&self, peer: NodeId, batch: &mut Vec<Numbered>) {
        if let Some(drop) = &*self.drop_push.lock().unwrap() {
            batch.retain(|n| !drop(peer, n));
        }
    }

    #[cfg(not(test))]
    fn test_drops(&self, _peer: NodeId, _batch: &mut Vec<Numbered>) {}

    #[cfg(test)]
    pub fn set_drop_push(&self, f: Option<Box<dyn Fn(NodeId, &Numbered) -> bool + Send + Sync>>) {
        *self.drop_push.lock().unwrap() = f;
    }

    /// Tests: the same records as a store fallback would load (no wait for peers).
    #[cfg(test)]
    pub async fn load_from_store(&self) -> Result<Vec<Body>, StateUnavailable> {
        self.durable.load_committed().await
    }

}

/// One peer's outbox: sends pushes in seq order, batching a backlog. A failed batch is
/// dropped: the receiver repairs it on the next push (gap) or by anti-entropy.
async fn run_outbox(
    sync: Weak<PeerSync>,
    peer: NodeId,
    mut client: PeerSyncClient<Channel>,
    mut rx: mpsc::Receiver<Numbered>,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        while batch.len() < MAX_PUSH_BATCH {
            match rx.try_recv() {
                Ok(n) => batch.push(n),
                Err(_) => break,
            }
        }
        let req = {
            let Some(s) = sync.upgrade() else { return };
            if s.muted() {
                continue; // a silent node sends nothing
            }
            s.test_drops(peer, &mut batch);
            s.stats.pushed.fetch_add(batch.len() as u64, Ordering::Relaxed);
            pb::PushRecordsRequest {
                from_node: s.me,
                records: batch.iter().map(to_pb).collect(),
            }
        };
        if req.records.is_empty() {
            continue;
        }
        match timeout(PUSH_TIMEOUT, client.push_records(req)).await {
            Ok(Ok(_)) => {}
            Ok(Err(s)) => tracing::debug!(peer, why = %s.message(), "peer-sync: push failed"),
            Err(_) => tracing::debug!(peer, "peer-sync: push timed out"),
        }
    }
}

// ---- gRPC service -------------------------------------------------------------------------

/// Serves `PeerSync` for the copy in `target`. `None` = down (tests): calls are held like a
/// dead machine's, until the caller's own timeout ends them.
pub struct PeerSyncService {
    target: Arc<RwLock<Option<Arc<PeerSync>>>>,
}

impl PeerSyncService {
    pub(crate) fn new(target: Arc<RwLock<Option<Arc<PeerSync>>>>) -> Self {
        PeerSyncService { target }
    }

    pub(crate) fn into_server(self) -> PeerSyncServer<PeerSyncService> {
        PeerSyncServer::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }

    /// The copy, or the mute gate's answer: a muted node holds the call, then drops it.
    async fn copy(&self) -> Result<Arc<PeerSync>, Status> {
        loop {
            let current = self.target.read().unwrap().clone();
            match current {
                Some(sync) => {
                    if let Some(node) = sync.node().filter(|n| n.is_muted()) {
                        node.wait_while_muted().await;
                        return Err(Status::unavailable("dropped: node was muted"));
                    }
                    return Ok(sync);
                }
                None => sleep(Duration::from_millis(20)).await,
            }
        }
    }
}

#[tonic::async_trait]
impl PeerSyncRpc for PeerSyncService {
    async fn push_records(
        &self,
        req: Request<pb::PushRecordsRequest>,
    ) -> Result<Response<pb::PushRecordsReply>, Status> {
        let sync = self.copy().await?;
        Ok(Response::new(sync.handle_push(req.into_inner())))
    }

    async fn sync_since(
        &self,
        req: Request<pb::SyncSinceRequest>,
    ) -> Result<Response<pb::SyncSinceReply>, Status> {
        let sync = self.copy().await?;
        Ok(Response::new(sync.handle_sync(req.into_inner())))
    }
}

// ---- The store with the copy in front -----------------------------------------------------

/// The node's store with the copy in front of it. Commits and resolves go to the store; on
/// success the record is numbered and pushed. `lookup_request` reads the copy first and the
/// store on a miss (read-through). Everything else passes straight through.
pub struct PeerSyncStore {
    inner: Arc<dyn SharedState>,
    sync: Arc<PeerSync>,
}

#[async_trait]
impl SharedState for PeerSyncStore {
    async fn snapshot(&self) -> Result<Snapshot, StateUnavailable> {
        self.inner.snapshot().await
    }

    async fn commit(&self, request_id: &str, incident: Incident, plan: Plan) -> CommitOutcome {
        let outcome = self.inner.commit(request_id, incident.clone(), plan.clone()).await;
        // Hook (a): only the store's own "you won" lets a record into the copies.
        if matches!(outcome, CommitOutcome::Committed) {
            let mut incident = incident;
            incident.status = IncidentStatus::Assigned; // as the store keeps it
            self.sync.record_committed(Body::Plan {
                request_id: request_id.to_string(),
                incident,
                plan,
            });
        }
        outcome
    }

    async fn lookup_request(&self, request_id: &str) -> Result<Option<Plan>, StateUnavailable> {
        // A stored plan is final, so a copy hit is the store's answer. A miss proves nothing:
        // the commit may not have reached this copy (or was never pushed). Ask the store.
        if let Some(plan) = self.sync.lookup_plan(request_id) {
            return Ok(Some(plan));
        }
        self.inner.lookup_request(request_id).await
    }

    async fn resolve(&self, request_id: &str, incident_id: IncidentId) -> Result<(), StateUnavailable> {
        self.inner.resolve(request_id, incident_id).await?;
        self.sync.record_committed(Body::Resolution {
            request_id: request_id.to_string(),
            incident_id,
        });
        Ok(())
    }

    async fn expire_incident(&self, incident_id: IncidentId) -> Result<(), StateUnavailable> {
        self.inner.expire_incident(incident_id).await
    }

    async fn sweep_expired_incidents(&self) -> Result<usize, StateUnavailable> {
        self.inner.sweep_expired_incidents().await
    }

    async fn pending(&self, limit: usize) -> Result<Vec<PendingIncident>, StateUnavailable> {
        self.inner.pending(limit).await
    }

    async fn drop_pending(&self, entry: &PendingIncident) -> Result<(), StateUnavailable> {
        self.inner.drop_pending(entry).await
    }

    async fn reload(&self) -> Result<Snapshot, StateUnavailable> {
        self.inner.reload().await
    }
}

/// Hook (b): the extra readiness condition, "peer sync done or store fallback used".
/// Returns at once on a node without a copy (memory backend).
// NOTE(P4 -> P3, P6): after a mute, readiness also waits for this sync: usually about +40 ms, or
// +2 s plus a store load if no peer answers. This lengthens mute-end-to-ready times.
pub async fn rejoin_condition(state: &NodeState) {
    if let Some(sync) = state.peer_sync.get() {
        sync.rejoin_sync().await;
    }
}

// ---- Small helpers ------------------------------------------------------------------------

fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn xml_values(xml: &str, tag: &str) -> Vec<String> {
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(after[..end].replace("&amp;", "&"));
        rest = &after[end + close.len()..];
    }
    out
}

fn unavailable(reason: impl Into<String>) -> StateUnavailable {
    StateUnavailable { reason: reason.into() }
}

fn transport(e: reqwest::Error) -> StateUnavailable {
    unavailable(format!("gateway: {e}"))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "peer_sync_tests.rs"]
mod tests;
