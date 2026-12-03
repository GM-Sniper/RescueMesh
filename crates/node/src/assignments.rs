//! P4, decision D-20: the cloud's record of every lease (Contract, "The lease", "Assignment
//! updates to the cloud").
//!
//! D-29 (Dec 1): the message is P1's `AssignmentUpdate` (with `owner`), sent with P1's
//! `Directory.UpdateAssignment` (`directory_service.rs`, which calls `record` here). This file
//! keeps the store and the two read calls of the `Assignments` service: `ActiveAssignments`
//! (active leases by owner) and `AuditAssignments` (all latest records, including terminal
//! tombstones, by owner).
//!
//! Each node keeps lease_id -> the highest-version AssignmentUpdate in memory, backed up at
//! `assignments/<lease_id>` in the storage, moving forward only by version (a stored record is
//! replaced only by a higher version), in the background: the owner never waits on the storage.
//! With the storage down the queue keeps one pending write per lease and retries every second.
//! At start the node loads the storage copy (no peer sync: owners send to all three nodes).
//!
//! It is a record, not a decision: nothing here looks at `expires_at_ms`. "Active" means the
//! owner's last update said ACTIVE.
//!
//! Limit (docs/p4-directory.md, "Guarantees and limits"): a node that restarts while the storage
//! is down misses the records until each owner's next update.

// NOTE(P4 -> P2): the cloud side is done; your lease manager (#58) still has to wire two things.
// (a) On every lease change (grant, renew, release, expire), send Directory.UpdateAssignment to
//     all 3 nodes, with owner = the owner's own client_id and a version that rises per lease_id
//     (starting at 1). An update without owner is refused (InvalidArgument).
// (b) After the owner restarts, call Assignments.ActiveAssignments(owner) to reload its active
//     leases. Nothing calls it yet.
// Details: docs/p4-directory.md, "Assignment records".

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::pb;
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

use crate::s3_store::{Cond, Put, S3Store};

const BACKUP_IN_FLIGHT: usize = 16;

fn key(lease_id: &str) -> String {
    let mut k = String::from("assignments/");
    for b in lease_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            k.push(b as char);
        } else {
            k.push_str(&format!("%{b:02X}"));
        }
    }
    k
}

/// The stored body: the Contract's fields. `owner` is new with D-29: a copy written before it
/// reads back as owner 0 (found by the audit, not by an owner's reload).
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
        }
    }
}

pub struct AssignmentStore {
    map: Mutex<HashMap<String, pb::AssignmentUpdate>>,
    s3: Option<Arc<S3Store>>,
    queue: Mutex<HashMap<String, pb::AssignmentUpdate>>,
    wake: Notify,
    ready: AtomicBool,
}

impl AssignmentStore {
    /// Not ready until startup loading completes and the caller invokes `set_ready`.
    pub fn new(s3: Option<Arc<S3Store>>) -> Self {
        AssignmentStore {
            map: Mutex::new(HashMap::new()),
            s3,
            queue: Mutex::new(HashMap::new()),
            wake: Notify::new(),
            ready: AtomicBool::new(false),
        }
    }

    pub fn set_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub(crate) fn check_ready(&self) -> Result<(), Status> {
        if self.ready.load(Ordering::Acquire) { Ok(()) } else { Err(Status::unavailable("assignments: still loading")) }
    }

    /// Keeps `u` if its version is higher than the one held. Returns (taken, version now held).
    pub fn record(&self, u: pb::AssignmentUpdate) -> (bool, u64) {
        let taken = {
            let mut m = self.map.lock().unwrap();
            match m.get(&u.lease_id) {
                Some(cur) if cur.version >= u.version => return (false, cur.version), // same version = a retry
                _ => {
                    m.insert(u.lease_id.clone(), u.clone());
                    true
                }
            }
        };
        let v = u.version;
        if self.s3.is_some() {
            self.queue.lock().unwrap().insert(u.lease_id.clone(), u);
            self.wake.notify_one();
        }
        (taken, v)
    }

    /// The records an owner reloads: state ACTIVE (as the owner last said), owned by `owner`.
    pub fn active(&self, owner: u32) -> Vec<pb::AssignmentUpdate> {
        let mut out: Vec<_> = self
            .map
            .lock()
            .unwrap()
            .values()
            .filter(|u| u.state == pb::LeaseState::Active as i32 && u.owner == owner)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    /// Every record, sorted by lease_id (the audit).
    pub fn audit(&self) -> Vec<pb::AssignmentUpdate> {
        let mut out: Vec<_> = self.map.lock().unwrap().values().cloned().collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    /// The latest record for each lease owned by `owner`, including terminal tombstones.
    pub fn audit_for(&self, owner: u32) -> Vec<pb::AssignmentUpdate> {
        let mut out: Vec<_> = self
            .map
            .lock()
            .unwrap()
            .values()
            .filter(|u| u.owner == owner)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    /// Loads the storage copy (keeps the higher version if one arrived meanwhile).
    pub async fn load_backup(&self) -> Result<usize, String> {
        let Some(s3) = &self.s3 else { return Ok(0) };
        let keys = s3.list_keys("assignments/").await.map_err(|e| e.reason)?;
        let reads = stream::iter(keys)
            .map(|k| async move { s3.get::<AssignmentRecord>(&k).await })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await;
        let mut n = 0;
        let mut m = self.map.lock().unwrap();
        for r in reads {
            if let Some((rec, _)) = r.map_err(|e| e.reason)? {
                let u = rec.to_pb();
                if m.get(&u.lease_id).is_none_or(|cur| cur.version < u.version) {
                    m.insert(u.lease_id.clone(), u);
                    n += 1;
                }
            }
        }
        Ok(n)
    }

    /// Moving forward only: writes `u` unless the stored copy has this or a higher version.
    async fn write(s3: &S3Store, u: &pb::AssignmentUpdate) -> Result<(), String> {
        let k = key(&u.lease_id);
        let body = AssignmentRecord::from_pb(u);
        for _ in 0..5 {
            let cur = s3.get::<AssignmentRecord>(&k).await.map_err(|e| e.reason)?;
            let put = match &cur {
                Some((rec, _)) if rec.version >= u.version => return Ok(()),
                Some((_, etag)) => s3.put(&k, &body, Cond::IfMatch(etag)).await,
                None => s3.put(&k, &body, Cond::IfAbsent).await,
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
    // AssignmentUpdates are stored per lease_id, highest version kept. ActiveAssignments is an
    // active-only view; recovery uses AuditAssignments(owner) to preserve terminal tombstones.
    async fn active_assignments(&self, r: Request<pb::ActiveAssignmentsRequest>) -> Result<Response<pb::AssignmentRecords>, Status> {
        self.gate().await?;
        self.store.check_ready()?;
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
        self.store.check_ready()?;
        let start = std::time::Instant::now();
        let owner = r.into_inner().owner;
        if owner == 0 {
            return Err(Status::invalid_argument("AuditAssignments needs the owner"));
        }
        let records = self.store.audit_for(owner);
        self.log("audit_assignments", "", owner, None, &format!("found:{}", records.len()), start.elapsed());
        Ok(Response::new(pb::AssignmentRecords { records }))
    }
}

#[cfg(test)]
#[path = "assignments_tests.rs"]
mod tests;
