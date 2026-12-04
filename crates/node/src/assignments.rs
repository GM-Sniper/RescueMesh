//! P4, decision D-20: the cloud's record of every lease (Contract, "The lease", "Assignment
//! updates to the cloud").
//!
//! D-29 (Dec 1): the message is P1's `AssignmentUpdate` (with `owner`), sent with P1's
//! `Directory.UpdateAssignment` (`directory_service.rs`, which calls `record` here). This file
//! keeps the store and the two read calls of the `Assignments` service: `ActiveAssignments`
//! (an owner's ACTIVE records) and `AuditAssignments` (every state: of one owner, or all).
//!
//! Each node keeps lease_id -> the highest-version AssignmentUpdate in memory, backed up at
//! `assignments/<lease_id>` in the storage, moving forward only by version (a stored record is
//! replaced only by a higher version), in the background: the owner never waits on the storage.
//! With the storage down the queue keeps one pending write per lease and retries every second.
//! At start the node loads the storage copy (no peer sync: owners send to all three nodes),
//! retrying until it succeeds. Until then the two read calls answer UNAVAILABLE, so an empty OK
//! always means "loaded, and nothing there". UpdateAssignment is taken meanwhile (memory and the
//! backup queue); the load never replaces a record with a lower or equal version.
//!
//! No record is ever deleted from the storage, whatever its state: it is only replaced by a
//! higher version (or, for a stored object that cannot be read as a valid record, by the next
//! valid update of its lease). Phase 2 fix 1 (docs/phase2-fixes-after-run.md): memory forgets a
//! lease 10 minutes after it ended (`FORGET_ENDED_AFTER`), and the planner reads only the ACTIVE
//! records, so a long run neither slows the planner down nor grows memory without bound.
//!
//! It is a record, not a decision: nothing here looks at `expires_at_ms`. "Active" means the
//! owner's last update said ACTIVE.

// NOTE(P4 -> P2): the cloud side is done; your lease manager (#58) still has to wire two things.
// (a) On every lease change (grant, renew, release, expire), send Directory.UpdateAssignment to
//     all 3 nodes, with owner = the owner's own client_id and a version that rises per lease_id
//     (starting at 1). An update without owner is refused (InvalidArgument).
// (b) After the owner restarts, call Assignments.AuditAssignments(owner) on all 3 nodes, use only
//     the OK replies (at least 2 of 3, else retry), merge them by lease_id (highest version), then
//     keep the ACTIVE ones.
// Details: docs/p4-directory.md, "Assignment records".

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::pb;
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

use crate::s3_store::{Cond, Put, S3Store};

const BACKUP_IN_FLIGHT: usize = 16;
const PREFIX: &str = "assignments/";
/// The pause before the load's second try, doubled each time up to the cap.
pub const LOAD_RETRY_FIRST: Duration = Duration::from_millis(200);
pub const LOAD_RETRY_CAP: Duration = Duration::from_secs(5);

fn key(lease_id: &str) -> String {
    let mut k = String::from(PREFIX);
    for b in lease_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            k.push(b as char);
        } else {
            k.push_str(&format!("%{b:02X}"));
        }
    }
    k
}

/// A key as the storage lists it, made safe to put in a URL again: `%`, `?` and `#` in a
/// lease_id come back as themselves in a listing.
fn url_path(listed: &str) -> String {
    listed.replace('%', "%25").replace('?', "%3F").replace('#', "%23")
}

/// One stored object. The load and the backup writer judge it the same way (`read`).
enum Stored {
    Good(pb::AssignmentUpdate),
    /// Not a record this node can serve: (lease_id as far as it can be told, reason).
    Bad(String, String),
}

/// Reads the object at `path` (a URL-safe key), with its ETag; `Ok(None)`: no such object.
/// `Err`: the storage did not answer. A body that cannot be served is `Bad`.
async fn read(s3: &S3Store, path: &str) -> Result<Option<(Stored, String)>, String> {
    let Some((body, etag)) = s3.get_raw(path).await.map_err(|e| e.reason)? else { return Ok(None) };
    Ok(Some((judge(path, &body), etag)))
}

fn judge(path: &str, body: &[u8]) -> Stored {
    let from_key = || path.trim_start_matches(PREFIX).to_string();
    let value: serde_json::Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return Stored::Bad(from_key(), format!("not JSON: {e}")),
    };
    let lease_id = value.get("lease_id").and_then(|v| v.as_str()).map_or_else(from_key, str::to_string);
    match serde_json::from_value::<AssignmentRecord>(value) {
        Err(e) => Stored::Bad(lease_id, format!("malformed record: {e}")),
        Ok(rec) => {
            let u = rec.to_pb();
            // The same rules as for an update, so an unknown state or an old format (no owner) fails.
            match check(&u) {
                Ok(()) => Stored::Good(u),
                Err(e) => Stored::Bad(lease_id, e.message().to_string()),
            }
        }
    }
}

/// The stored body: the Contract's fields. `owner` is new with D-29: a copy written before it
/// reads as owner 0, which the load refuses (no owner could reload it).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct AssignmentRecord {
    request_id: String,
    lease_id: String,
    resource_id: u64,
    #[serde(default)]
    owner: u32,
    holder: u32,
    incident_id: Option<u64>, // None = not tied to an incident (the proto's 0)
    version: u64,
    state: i32,
    created_at_ms: u64,
    expires_at_ms: u64,
    /// How many units the lease lends. A copy written before `units` existed reads as 1.
    #[serde(default = "one_unit")]
    units: u32,
}

fn one_unit() -> u32 {
    1
}

/// `units` as stored and served: 0 (an older sender, or unset) means 1.
fn units_or_one(units: u32) -> u32 {
    units.max(1)
}

impl AssignmentRecord {
    fn from_pb(u: &pb::AssignmentUpdate) -> Self {
        AssignmentRecord {
            request_id: u.request_id.clone(),
            lease_id: u.lease_id.clone(),
            resource_id: u.resource_id,
            owner: u.owner,
            holder: u.holder,
            incident_id: (u.incident_id != 0).then_some(u.incident_id),
            version: u.version,
            state: u.state,
            created_at_ms: u.created_at_ms,
            expires_at_ms: u.expires_at_ms,
            units: units_or_one(u.units),
        }
    }
    fn to_pb(&self) -> pb::AssignmentUpdate {
        pb::AssignmentUpdate {
            request_id: self.request_id.clone(),
            lease_id: self.lease_id.clone(),
            resource_id: self.resource_id,
            owner: self.owner,
            holder: self.holder,
            incident_id: self.incident_id.unwrap_or(0),
            version: self.version,
            state: self.state,
            created_at_ms: self.created_at_ms,
            expires_at_ms: self.expires_at_ms,
            units: units_or_one(self.units),
        }
    }
}

/// For the planner's view only: an ACTIVE record stops counting this long after its lease must
/// have ended, so a lost release does not hide a resource for good.
const LEASE_GRACE: Duration = Duration::from_secs(5);
/// The longest a record is counted; also used when its times say nothing.
const MAX_LEASE_COUNTED: Duration = Duration::from_secs(600);

/// How long after this node received `u` it still counts as lent: the lease's own length (the
/// difference of two times on the OWNER's clock, so clock skew does not matter) plus the grace.
/// After a renewal this over-estimates, which is the safe direction.
fn counted_for(u: &pb::AssignmentUpdate) -> Duration {
    match u.expires_at_ms.checked_sub(u.created_at_ms) {
        Some(ms) if ms > 0 => Duration::from_millis(ms).min(MAX_LEASE_COUNTED) + LEASE_GRACE,
        _ => MAX_LEASE_COUNTED,
    }
}

/// Phase 2 fix (docs/phase2-fixes-after-run.md, fix 1): a lease that ended (any state but
/// ACTIVE), or an ACTIVE record whose lease must have ended (`counted_for`), leaves this node's
/// memory this long after the node took its last version. The storage copy stays (the audit's
/// history). Safe: an owner resends an update only while its lease is active
/// (`cloud_assign::spawn_retries`), so no older version of a forgotten lease can arrive later.
pub const FORGET_ENDED_AFTER: Duration = Duration::from_secs(600);
/// How often the forgetting runs (`spawn_forget`).
const FORGET_EVERY: Duration = Duration::from_secs(60);

pub struct AssignmentStore {
    map: Mutex<HashMap<String, pb::AssignmentUpdate>>,
    /// lease_id -> when THIS node took the version in `map` (not stored: a reload restarts it).
    received: Mutex<HashMap<String, Instant>>,
    /// Phase 2 fix 1: the lease_ids whose record in `map` is ACTIVE. The planner (`active_units`)
    /// and the owner's reload (`active`) read only these, so their cost follows the leases lent
    /// right now, not every lease the node has ever seen. Changed only under `map`'s lock.
    active: Mutex<std::collections::HashSet<String>>,
    s3: Option<Arc<S3Store>>,
    queue: Mutex<HashMap<String, pb::AssignmentUpdate>>,
    wake: Notify,
    /// The storage copy has been read in full (at once without a storage). Nothing to do with
    /// the node's or the directory's readiness.
    loaded: AtomicBool,
}

impl AssignmentStore {
    /// Not loaded until `load_backup` succeeded (`spawn_load`).
    pub fn new(s3: Option<Arc<S3Store>>) -> Self {
        AssignmentStore {
            map: Mutex::new(HashMap::new()),
            received: Mutex::new(HashMap::new()),
            active: Mutex::new(std::collections::HashSet::new()),
            s3,
            queue: Mutex::new(HashMap::new()),
            wake: Notify::new(),
            loaded: AtomicBool::new(false),
        }
    }

    fn check_loaded(&self) -> Result<(), Status> {
        if self.loaded.load(Ordering::Acquire) { Ok(()) } else { Err(Status::unavailable("assignment backup not loaded")) }
    }

    /// Keeps `u` if its version is higher than the one held. Returns (taken, version now held).
    /// Taken before the backup is loaded too: the load keeps the higher version of the two.
    /// `units` 0 (an older sender) is kept as 1.
    pub fn record(&self, mut u: pb::AssignmentUpdate) -> (bool, u64) {
        u.units = units_or_one(u.units);
        let mut m = self.map.lock().unwrap();
        match m.get(&u.lease_id) {
            Some(cur) if cur.version >= u.version => return (false, cur.version), // same version = a retry
            _ => {
                self.keep(&mut m, u.clone(), Instant::now());
            }
        }
        let v = u.version;
        if self.s3.is_some() {
            // Still under the map's lock, so a lower version cannot replace a higher one in the queue.
            self.queue.lock().unwrap().insert(u.lease_id.clone(), u);
            self.wake.notify_one();
        }
        (true, v)
    }

    /// Stores `u` as the lease's record (the caller checked the version), stamps when this node
    /// took it, and keeps the ACTIVE list in step. Called with `map`'s lock held.
    fn keep(&self, m: &mut HashMap<String, pb::AssignmentUpdate>, u: pb::AssignmentUpdate, at: Instant) {
        self.received.lock().unwrap().insert(u.lease_id.clone(), at);
        let mut active = self.active.lock().unwrap();
        if u.state == pb::LeaseState::Active as i32 {
            active.insert(u.lease_id.clone());
        } else {
            active.remove(&u.lease_id);
        }
        m.insert(u.lease_id.clone(), u);
    }

    /// The records an owner reloads: state ACTIVE (as the owner last said), owned by `owner`.
    pub fn active(&self, owner: u32) -> Vec<pb::AssignmentUpdate> {
        let map = self.map.lock().unwrap();
        let active = self.active.lock().unwrap();
        let mut out: Vec<_> = active
            .iter()
            .filter_map(|id| map.get(id))
            .filter(|u| u.state == pb::LeaseState::Active as i32 && u.owner == owner)
            .cloned()
            .collect();
        drop(active);
        drop(map);
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    /// The storage copy has been read in full (`load_backup` succeeded).
    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// #97 (planner offers): units held by ACTIVE leases, per (owner, resource_id), summed over
    /// every owner in one pass. The owner's `expires_at_ms` is another machine's clock and is
    /// never compared with ours; a record whose lease must have ended by now (`counted_for`,
    /// from this node's receipt) is not counted, so a lost release cannot hide a resource for
    /// good. The owner's lease still decides every request. Units 0 count as 1.
    pub fn active_units(&self) -> HashMap<(u32, u64), u32> {
        self.active_units_at(Instant::now())
    }

    fn active_units_at(&self, now: Instant) -> HashMap<(u32, u64), u32> {
        let mut out: HashMap<(u32, u64), u32> = HashMap::new();
        let map = self.map.lock().unwrap();
        let received = self.received.lock().unwrap();
        let active = self.active.lock().unwrap();
        for u in active.iter().filter_map(|id| map.get(id)) {
            let live = received.get(&u.lease_id).is_none_or(|at| now.saturating_duration_since(*at) < counted_for(u));
            if live && u.state == pb::LeaseState::Active as i32 {
                let n = out.entry((u.owner, u.resource_id)).or_default();
                *n = n.saturating_add(units_or_one(u.units));
            }
        }
        out
    }

    /// Phase 2 fix 1: forgets (from memory only) every record whose lease is over and was last
    /// updated on this node at least `FORGET_ENDED_AFTER` before `now`: any state but ACTIVE, or
    /// an ACTIVE record past its `counted_for` (a lost release). Returns how many it forgot.
    pub fn forget_ended_at(&self, now: Instant) -> usize {
        let mut map = self.map.lock().unwrap();
        let mut received = self.received.lock().unwrap();
        let mut active = self.active.lock().unwrap();
        let old: Vec<String> = map
            .values()
            .filter(|u| {
                let Some(at) = received.get(&u.lease_id) else { return false };
                // An ended lease: from its last update. An ACTIVE one: from when it must have ended.
                let ended_for = if u.state == pb::LeaseState::Active as i32 { counted_for(u) } else { Duration::ZERO };
                now.saturating_duration_since(*at) >= ended_for + FORGET_ENDED_AFTER
            })
            .map(|u| u.lease_id.clone())
            .collect();
        for id in &old {
            map.remove(id);
            received.remove(id);
            active.remove(id);
        }
        old.len()
    }

    /// Runs `forget_ended_at` every `FORGET_EVERY`.
    pub fn spawn_forget(self: &Arc<Self>) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(FORGET_EVERY).await;
                let n = me.forget_ended_at(Instant::now());
                if n > 0 {
                    tracing::debug!(forgotten = n, "assignments: ended leases forgotten from memory (storage keeps them)");
                }
            }
        });
    }

    /// Records held in memory right now (tests and the soak check).
    pub fn len(&self) -> usize {
        self.map.lock().unwrap().len()
    }

    /// Every record in memory, whatever its state, sorted by lease_id (the audit). Since fix 1,
    /// leases that ended over `FORGET_ENDED_AFTER` ago are only in the storage copy.
    pub fn audit(&self) -> Vec<pb::AssignmentUpdate> {
        let mut out: Vec<_> = self.map.lock().unwrap().values().cloned().collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    /// Runs `load_backup` in the background until it succeeds: the first retry after `first`,
    /// the pause doubled each time, at most `cap`.
    pub fn spawn_load(self: &Arc<Self>, first: Duration, cap: Duration) {
        let me = self.clone();
        tokio::spawn(async move {
            let mut pause = first;
            loop {
                match me.load_backup().await {
                    Ok((loaded, skipped)) => {
                        tracing::info!(loaded, skipped, "assignments: loaded {loaded}, skipped {skipped}");
                        return;
                    }
                    Err(e) => tracing::warn!(%e, retry_in_ms = pause.as_millis() as u64,
                        "assignments: backup not loaded; the reads answer UNAVAILABLE until it is"),
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(cap);
            }
        });
    }

    /// Loads the storage copy, keeping the higher version where one is already held, and marks the
    /// store loaded. All or nothing: any storage error leaves it not loaded. A record that cannot
    /// be served is skipped with a warning and left in the storage. Returns (loaded, skipped).
    pub async fn load_backup(&self) -> Result<(usize, usize), String> {
        let (mut loaded, mut skipped) = (0, 0);
        if let Some(s3) = &self.s3 {
            let keys = s3.list_keys(PREFIX).await.map_err(|e| e.reason)?;
            let reads = stream::iter(keys)
                .map(|k| async move {
                    // Nothing deletes a record, so a listed one that is not there is reported.
                    Ok::<_, String>(match read(s3, &url_path(&k)).await? {
                        Some((stored, _)) => stored,
                        None => Stored::Bad(k.trim_start_matches(PREFIX).to_string(), "listed, but not found".into()),
                    })
                })
                .buffer_unordered(32)
                .collect::<Vec<_>>()
                .await;
            let reads = reads.into_iter().collect::<Result<Vec<_>, _>>()?;
            let mut m = self.map.lock().unwrap();
            for r in reads {
                match r {
                    Stored::Good(u) => {
                        loaded += 1;
                        if m.get(&u.lease_id).is_none_or(|cur| cur.version < u.version) {
                            self.keep(&mut m, u, Instant::now());
                        }
                    }
                    Stored::Bad(lease_id, reason) => {
                        skipped += 1;
                        tracing::warn!(%lease_id, %reason, "assignments: skipped a stored record");
                    }
                }
            }
        }
        self.loaded.store(true, Ordering::Release);
        Ok((loaded, skipped))
    }

    /// Moving forward only: writes `u` unless the stored copy has this or a higher version. A
    /// stored object the load would skip has no version to respect: `u` replaces it.
    async fn write(s3: &S3Store, u: &pb::AssignmentUpdate) -> Result<(), String> {
        let k = key(&u.lease_id);
        let body = AssignmentRecord::from_pb(u);
        for _ in 0..5 {
            let put = match read(s3, &k).await? {
                None => s3.put(&k, &body, Cond::IfAbsent).await,
                Some((Stored::Good(cur), _)) if cur.version >= u.version => return Ok(()),
                Some((Stored::Good(_), etag)) => s3.put(&k, &body, Cond::IfMatch(&etag)).await,
                Some((Stored::Bad(_, reason), etag)) => {
                    tracing::warn!(lease_id = %u.lease_id, %reason, version = u.version,
                        "assignments: replacing an unreadable stored record");
                    s3.put(&k, &body, Cond::IfMatch(&etag)).await
                }
            };
            if let Put::Done(_) = put.map_err(|e| e.reason)? {
                return Ok(());
            }
        }
        Err(format!("{k}: kept changing"))
    }

    pub fn spawn_backup(self: &Arc<Self>) {
        let Some(s3) = self.s3.clone() else { return };
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = me.wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                let ops: Vec<pb::AssignmentUpdate> = me.queue.lock().unwrap().drain().map(|(_, u)| u).collect();
                if ops.is_empty() {
                    continue;
                }
                let failed: Vec<pb::AssignmentUpdate> = stream::iter(ops)
                    .map(|u| {
                        let s3 = s3.clone();
                        async move { Self::write(&s3, &u).await.err().map(|_| u) }
                    })
                    .buffer_unordered(BACKUP_IN_FLIGHT)
                    .filter_map(|x| async move { x })
                    .collect()
                    .await;
                if !failed.is_empty() {
                    {
                        let mut q = me.queue.lock().unwrap();
                        for u in failed {
                            // A newer version queued meanwhile wins.
                            if q.get(&u.lease_id).is_none_or(|cur| cur.version < u.version) {
                                q.insert(u.lease_id.clone(), u);
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });
    }
}

/// What `Directory.UpdateAssignment` accepts (D-29).
// NOTE(P4 -> P2): this is what Directory.UpdateAssignment checks before `record` stores the
// update (highest version per lease_id wins; a lower or equal version is a no-op, still OK).
// Send owner = the owner's own client_id (0 is refused: InvalidArgument) and a version that
// rises per lease_id, from 1. Send it to all 3 nodes on every grant, renew, release and expire.
pub(crate) fn check(u: &pb::AssignmentUpdate) -> Result<(), Status> {
    if u.request_id.is_empty() || u.lease_id.is_empty() {
        return Err(Status::invalid_argument("AssignmentUpdate needs request_id and lease_id"));
    }
    if u.owner == 0 {
        // The owner's reload (ActiveAssignments) finds records by owner.
        return Err(Status::invalid_argument("AssignmentUpdate needs the owner"));
    }
    if u.version == 0 {
        return Err(Status::invalid_argument("AssignmentUpdate: version starts at 1"));
    }
    match pb::LeaseState::try_from(u.state) {
        Ok(pb::LeaseState::Unspecified) | Err(_) => Err(Status::invalid_argument("AssignmentUpdate: no valid state")),
        Ok(_) => Ok(()),
    }
}

pub struct AssignmentService {
    store: Arc<AssignmentStore>,
    /// The node's mute (Dec 1): a muted node holds the call until the mute ends, then drops it.
    state: Option<Arc<crate::state::NodeState>>,
    /// Experiment log: P1's directory log (`directory_log.rs`).
    log: Option<Arc<crate::directory_log::DirectoryLog>>,
}

impl AssignmentService {
    pub fn new(store: Arc<AssignmentStore>) -> Self {
        AssignmentService { store, state: None, log: None }
    }

    pub fn with_log(mut self, log: Arc<crate::directory_log::DirectoryLog>) -> Self {
        self.log = Some(log);
        self
    }

    fn log(&self, call: &'static str, request_id: &str, client_id: u32, version: Option<u64>, outcome: &str, took: std::time::Duration) {
        if let Some(log) = &self.log {
            log.record(crate::directory_log::DirectoryLogRow { call, request_id, client_id, epoch: version, outcome, took });
        }
    }

    pub fn with_mute(mut self, state: Arc<crate::state::NodeState>) -> Self {
        self.state = Some(state);
        self
    }

    async fn gate(&self) -> Result<(), Status> {
        match &self.state {
            Some(st) if st.is_muted() => {
                st.wait_while_muted().await;
                Err(Status::unavailable("dropped: node was muted"))
            }
            _ => Ok(()),
        }
    }
}

#[tonic::async_trait]
impl pb::assignments_server::Assignments for AssignmentService {
    // NOTE(P4 -> P2): send AssignmentUpdates with Directory.UpdateAssignment (D-29); they are stored
    // per lease_id, highest version kept. An owner recovers with AuditAssignments(owner = its own
    // client_id) on all 3 nodes (every state, so a release is seen).
    async fn active_assignments(&self, r: Request<pb::ActiveAssignmentsRequest>) -> Result<Response<pb::AssignmentRecords>, Status> {
        self.gate().await?;
        self.store.check_loaded()?;
        let start = std::time::Instant::now();
        let owner = r.into_inner().owner;
        if owner == 0 {
            return Err(Status::invalid_argument("ActiveAssignments needs the owner"));
        }
        let records = self.store.active(owner);
        self.log("active_assignments", "", owner, None, &format!("found:{}", records.len()), start.elapsed());
        Ok(Response::new(pb::AssignmentRecords { records }))
    }

    async fn audit_assignments(&self, r: Request<pb::AuditAssignmentsRequest>) -> Result<Response<pb::AssignmentRecords>, Status> {
        self.gate().await?;
        self.store.check_loaded()?;
        let start = std::time::Instant::now();
        let owner = r.into_inner().owner;
        let mut records = self.store.audit();
        if owner != 0 {
            records.retain(|u| u.owner == owner); // our copy of the list: the store keeps every record
        }
        self.log("audit_assignments", "", owner, None, &format!("found:{}", records.len()), start.elapsed());
        Ok(Response::new(pb::AssignmentRecords { records }))
    }
}

#[cfg(test)]
#[path = "assignments_tests.rs"]
mod tests;
