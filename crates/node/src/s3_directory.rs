//! P4, Phase 2: the directory on SeaweedFS (decision D-10), behind P1's [`DirectoryStore`] trait.
//!
//! Storage only. Every rule (epochs, STALE, suspects, expiry, query filters and order, note
//! lifetime and cap) is in P1's `DirectoryRules` (directory.rs), the same code that runs over the
//! in-memory stand-in, so both stores answer alike. Full description: docs/p4-directory.md.
//!
//! | Key                          | Body (JSON)        | Written how                              |
//! |------------------------------|--------------------|------------------------------------------|
//! | `directory/<client_id>`      | [`DirectoryRecord`]| create `If-None-Match: *`, or `If-Match` on the ETag read |
//! | `notes/<client_id>/<note_id>`| [`NoteRecord`]     | create `If-None-Match: *` (dedup on note_id); ack = `If-Match` swap |
//!
//! `Version` = the object's ETag, as the gateway returns it.
//!
//! # write_id (ABA)
//! SeaweedFS ETags are content hashes: the same bytes give the same ETag. Without care, a record
//! changed A -> B -> A would match an `If-Match` taken while it was A, and a stale writer would
//! win. Every record written here carries a fresh random `write_id`, so no two writes ever have
//! the same bytes, and an old ETag never matches again.
//!
//! The reads and writes go through the node's [`S3Store`] (same bucket, HTTP client, connection
//! cap and conditional PUT as the shared state).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use common::shared_state::StateUnavailable;
use common::{ClientId, pb};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use crate::directory::{DEFAULT_TOMBSTONE_MS, DirectoryError, DirectoryStore, Live, StoredNote, Version};
use crate::s3_store::{Cond, Put, S3Store};

/// How many record reads a Query has in flight at once (on top of `S3Store`'s own cap).
const QUERY_READS_IN_FLIGHT: usize = 32;

/// One client's entry: the Contract's `Registration` fields, plus `registered_at_ms` and the
/// suspect as D-10 stores it, plus `write_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DirectoryRecord {
    pub client_id: ClientId,
    pub role: String,
    pub zone: Option<ZoneRec>,
    pub endpoint: String,
    pub offers: Vec<OfferRec>,
    pub epoch: u64,
    /// The writing node's clock + the registration lease.
    pub expires_at_ms: u64,
    /// The rules' clock (`now_ms`, the node's clock) when this epoch was first stored; kept by
    /// writes that keep the epoch (suspect marks).
    pub registered_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspect: Option<SuspectRec>,
    /// Fresh for every write, so no two writes have the same bytes (see "write_id").
    pub write_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ZoneRec {
    pub x: u32,
    pub y: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OfferRec {
    pub resource_id: u64,
    pub owner: ClientId,
    pub resource_type: i32,
    pub quantity: u32,
    pub available: bool,
    pub location: Option<ZoneRec>,
    pub lease_ms: u64,
}

/// D-04: who reported the client silent, for which of its epochs, and when (node clock).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SuspectRec {
    pub reporter: ClientId,
    pub reported_epoch: u64,
    pub at_ms: u64,
}

/// One note, and whether its recipient acked it (then it is a tombstone until it expires).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NoteRecord {
    pub note_id: String,
    pub to: ClientId,
    pub from: ClientId,
    pub kind: i32,
    pub resource_id: u64,
    pub lease_id: String,
    pub urgency: u32,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub acked: bool,
    pub write_id: String,
    /// PENDING_UPDATE only (P1's Note fields 10 and 11, D-29); absent in older copies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<ForwardRec>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub incident_id: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

/// A PENDING_UPDATE's `ForwardMessage`, as stored (the payload as hex: the node does not use prost).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForwardRec {
    pub message_id: String,
    pub origin: ClientId,
    pub kind: i32,
    pub zone_scope: Option<ZoneRec>,
    pub payload_hex: String,
    pub hops_left: u32,
    pub created_at_ms: u64,
}

impl ForwardRec {
    fn from_pb(m: &pb::ForwardMessage) -> Self {
        ForwardRec {
            message_id: m.message_id.clone(),
            origin: m.origin,
            kind: m.kind,
            zone_scope: zone_rec(m.zone_scope),
            payload_hex: m.payload.iter().map(|b| format!("{b:02x}")).collect(),
            hops_left: m.hops_left,
            created_at_ms: m.created_at_ms,
        }
    }

    fn to_pb(&self) -> pb::ForwardMessage {
        let h = self.payload_hex.as_bytes();
        let nib = |c: u8| (c as char).to_digit(16).unwrap_or(0) as u8;
        pb::ForwardMessage {
            message_id: self.message_id.clone(),
            origin: self.origin,
            kind: self.kind,
            zone_scope: zone_pb(self.zone_scope),
            payload: h.chunks(2).map(|p| (nib(p[0]) << 4) | p.get(1).map_or(0, |&c| nib(c))).collect(),
            hops_left: self.hops_left,
            created_at_ms: self.created_at_ms,
        }
    }
}

fn zone_rec(z: Option<pb::Zone>) -> Option<ZoneRec> {
    z.map(|z| ZoneRec { x: z.x, y: z.y })
}

fn zone_pb(z: Option<ZoneRec>) -> Option<pb::Zone> {
    z.map(|z| pb::Zone { x: z.x, y: z.y })
}

fn write_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl DirectoryRecord {
    fn from_pb(r: &pb::Registration, registered_at_ms: u64) -> Self {
        DirectoryRecord {
            client_id: r.client_id,
            role: r.role.clone(),
            zone: zone_rec(r.zone),
            endpoint: r.endpoint.clone(),
            offers: r
                .offers
                .iter()
                .map(|o| OfferRec {
                    resource_id: o.resource_id,
                    owner: o.owner,
                    resource_type: o.resource_type,
                    quantity: o.quantity,
                    available: o.available,
                    location: zone_rec(o.location),
                    lease_ms: o.lease_ms,
                })
                .collect(),
            epoch: r.epoch,
            expires_at_ms: r.expires_at_ms,
            registered_at_ms,
            suspect: r.suspect.map(|s| SuspectRec {
                reporter: s.reporter,
                reported_epoch: s.reported_epoch,
                at_ms: s.reported_at_ms,
            }),
            write_id: write_id(),
        }
    }

    pub fn to_pb(&self) -> pb::Registration {
        pb::Registration {
            client_id: self.client_id,
            role: self.role.clone(),
            zone: zone_pb(self.zone),
            endpoint: self.endpoint.clone(),
            offers: self
                .offers
                .iter()
                .map(|o| pb::Offer {
                    resource_id: o.resource_id,
                    owner: o.owner,
                    resource_type: o.resource_type,
                    quantity: o.quantity,
                    available: o.available,
                    location: zone_pb(o.location),
                    lease_ms: o.lease_ms,
                })
                .collect(),
            epoch: self.epoch,
            expires_at_ms: self.expires_at_ms,
            suspect: self.suspect.map(|s| pb::Suspect {
                reporter: s.reporter,
                reported_at_ms: s.at_ms,
                reported_epoch: s.reported_epoch,
            }),
        }
    }
}

impl NoteRecord {
    fn from_pb(n: &pb::Note, acked: bool) -> Self {
        NoteRecord {
            note_id: n.note_id.clone(),
            to: n.to,
            from: n.from,
            kind: n.kind,
            resource_id: n.resource_id,
            lease_id: n.lease_id.clone(),
            urgency: n.urgency,
            created_at_ms: n.created_at_ms,
            expires_at_ms: n.expires_at_ms,
            acked,
            write_id: write_id(),
            update: n.update.as_ref().map(ForwardRec::from_pb),
            incident_id: n.incident_id,
        }
    }

    fn to_stored(&self) -> StoredNote {
        StoredNote {
            note: pb::Note {
                note_id: self.note_id.clone(),
                to: self.to,
                from: self.from,
                kind: self.kind,
                resource_id: self.resource_id,
                lease_id: self.lease_id.clone(),
                urgency: self.urgency,
                created_at_ms: self.created_at_ms,
                expires_at_ms: self.expires_at_ms,
                update: self.update.as_ref().map(ForwardRec::to_pb),
                incident_id: self.incident_id,
            },
            acked: self.acked,
        }
    }
}

pub fn directory_key(client_id: ClientId) -> String {
    format!("directory/{client_id}")
}

fn notes_prefix(client_id: ClientId) -> String {
    format!("notes/{client_id}/")
}

/// `notes/<client_id>/<note_id>`; the note_id (a sender's UUID) kept to one path segment.
pub fn note_key(client_id: ClientId, note_id: &str) -> String {
    let mut key = notes_prefix(client_id);
    for b in note_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            key.push(b as char);
        } else {
            key.push_str(&format!("%{b:02X}"));
        }
    }
    key
}

fn down(e: StateUnavailable) -> DirectoryError {
    DirectoryError::Unavailable(e.reason)
}

/// The directory in the shared S3 bucket. See the module docs.
pub struct S3DirectoryStore {
    s3: Arc<S3Store>,
    /// Last record this node read or wrote per client: (ETag, epoch, registered_at_ms). Only
    /// saves a GET when a write keeps `registered_at_ms`; correctness never depends on it.
    seen: Mutex<HashMap<ClientId, (String, u64, u64)>>,
    /// Tests only (the node uses `MemoryFirstStore` on top of this store): presence views and
    /// tombstones, so P1's rules can also run straight on the storage in the storage tests.
    local: Mutex<(HashMap<ClientId, Live>, HashMap<ClientId, (u64, u64)>)>,
}

impl S3DirectoryStore {
    pub fn new(s3: Arc<S3Store>) -> Self {
        S3DirectoryStore {
            s3,
            seen: Mutex::new(HashMap::new()),
            local: Mutex::new((HashMap::new(), HashMap::new())),
        }
    }

    fn remember(&self, rec: &DirectoryRecord, etag: &str) {
        self.seen
            .lock()
            .unwrap()
            .insert(rec.client_id, (etag.to_string(), rec.epoch, rec.registered_at_ms));
    }

    /// `registered_at_ms` for a write that replaces version `expected`: kept if the epoch is
    /// unchanged (a suspect mark), else `now_ms`. `None` = `expected` is no longer the stored
    /// version, so the conditional write would fail anyway.
    async fn registered_at(
        &self,
        client_id: ClientId,
        epoch: u64,
        expected: &str,
        now_ms: u64,
    ) -> Result<Option<u64>, DirectoryError> {
        let cached = self.seen.lock().unwrap().get(&client_id).cloned();
        let (etag, old_epoch, old_at) = match cached {
            Some(c) if c.0 == expected => c,
            _ => match self
                .s3
                .get::<DirectoryRecord>(&directory_key(client_id))
                .await
                .map_err(down)?
            {
                Some((rec, etag)) => (etag, rec.epoch, rec.registered_at_ms),
                None => return Ok(None),
            },
        };
        if etag != expected {
            return Ok(None);
        }
        Ok(Some(if old_epoch == epoch { old_at } else { now_ms }))
    }

    /// D-06: every record, by a full scan of `directory/` (one listing, then the records read in
    /// parallel, at most `QUERY_READS_IN_FLIGHT` at once). The zone is a hint the scan ignores:
    /// the rules filter. A per-zone index can replace this one function later.
    async fn scan(&self, _zone_hint: Option<pb::Zone>) -> Result<Vec<pb::Registration>, DirectoryError> {
        let keys = self.s3.list_keys("directory/").await.map_err(down)?;
        let reads = stream::iter(keys)
            .map(|key| async move { self.s3.get::<DirectoryRecord>(&key).await })
            .buffer_unordered(QUERY_READS_IN_FLIGHT)
            .collect::<Vec<_>>()
            .await;
        let mut out = Vec::new();
        for r in reads {
            // Gone between the listing and the read: skip it.
            if let Some((rec, _)) = r.map_err(down)? {
                out.push(rec.to_pb());
            }
        }
        out.sort_by_key(|r| r.client_id);
        Ok(out)
    }
}

#[async_trait]
impl DirectoryStore for S3DirectoryStore {
    async fn get(
        &self,
        client_id: ClientId,
    ) -> Result<Option<(pb::Registration, Version)>, DirectoryError> {
        match self
            .s3
            .get::<DirectoryRecord>(&directory_key(client_id))
            .await
            .map_err(down)?
        {
            Some((rec, etag)) => {
                self.remember(&rec, &etag);
                Ok(Some((rec.to_pb(), etag)))
            }
            None => Ok(None),
        }
    }

    async fn put(
        &self,
        reg: pb::Registration,
        expected: Option<Version>,
        now_ms: u64,
    ) -> Result<bool, DirectoryError> {
        let key = directory_key(reg.client_id);
        let (registered_at_ms, cond) = match &expected {
            None => (now_ms, Cond::IfAbsent),
            Some(v) => match self.registered_at(reg.client_id, reg.epoch, v, now_ms).await? {
                Some(at) => (at, Cond::IfMatch(v)),
                None => return Ok(false), // someone wrote in between: the rules read again
            },
        };
        let rec = DirectoryRecord::from_pb(&reg, registered_at_ms);
        match self.s3.put(&key, &rec, cond).await.map_err(down)? {
            Put::Done(etag) => {
                self.remember(&rec, &etag);
                Ok(true)
            }
            Put::Lost => Ok(false),
        }
    }

    async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.scan(None).await
    }

    async fn list_candidates(
        &self,
        zone: Option<pb::Zone>,
    ) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.scan(zone).await
    }

    async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError> {
        let rec = NoteRecord::from_pb(&note, false);
        match self
            .s3
            .put(&note_key(note.to, &note.note_id), &rec, Cond::IfAbsent)
            .await
            .map_err(down)?
        {
            Put::Done(_) => Ok(true),
            Put::Lost => Ok(false), // same note_id already there (a retry), acked or not
        }
    }

    async fn notes_for(&self, client_id: ClientId) -> Result<Vec<StoredNote>, DirectoryError> {
        let keys = self.s3.list_keys(&notes_prefix(client_id)).await.map_err(down)?;
        let reads = stream::iter(keys)
            .map(|key| async move { self.s3.get::<NoteRecord>(&key).await })
            .buffer_unordered(QUERY_READS_IN_FLIGHT)
            .collect::<Vec<_>>()
            .await;
        let mut out = Vec::new();
        for r in reads {
            if let Some((rec, _)) = r.map_err(down)? {
                out.push(rec.to_stored());
            }
        }
        Ok(out)
    }

    async fn ack_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        let key = note_key(client_id, note_id);
        for _ in 0..5 {
            let Some((rec, etag)) = self.s3.get::<NoteRecord>(&key).await.map_err(down)? else {
                return Ok(()); // not there: fine
            };
            if rec.acked {
                return Ok(());
            }
            let acked = NoteRecord {
                acked: true,
                write_id: write_id(),
                ..rec
            };
            if let Put::Done(_) = self.s3.put(&key, &acked, Cond::IfMatch(&etag)).await.map_err(down)? {
                return Ok(());
            }
        }
        Err(DirectoryError::Unavailable(format!("{key} kept changing during ack")))
    }

    async fn delete_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        self.s3
            .delete_any(&note_key(client_id, note_id))
            .await
            .map_err(down)
    }

    fn live(&self, client_id: ClientId) -> Option<Live> {
        self.local.lock().unwrap().0.get(&client_id).copied()
    }

    fn set_live(&self, client_id: ClientId, live: Live) {
        self.local.lock().unwrap().0.insert(client_id, live);
    }

    fn tombstone(&self, client_id: ClientId, now_ms: u64) -> Option<u64> {
        let l = self.local.lock().unwrap();
        l.1.get(&client_id).filter(|(_, until)| *until > now_ms).map(|(e, _)| *e)
    }

    async fn remove(&self, client_id: ClientId, epoch: u64, now_ms: u64) -> Result<(), DirectoryError> {
        self.delete_if_not_newer(client_id, epoch).await?;
        let mut l = self.local.lock().unwrap();
        l.0.remove(&client_id);
        l.1.insert(client_id, (epoch, now_ms + DEFAULT_TOMBSTONE_MS));
        Ok(())
    }
}

/// P4 (D-17): the backup side of the memory-first directory (`memory_first.rs`).
impl S3DirectoryStore {
    /// A note that was left and acked before its first write reached the storage: write it
    /// already acked (create-if-absent), or ack the copy that is there. Either way the storage
    /// ends with an acked record for this note_id, so a reload treats a late retry as a duplicate.
    pub async fn add_note_acked(&self, note: pb::Note) -> Result<(), DirectoryError> {
        let rec = NoteRecord::from_pb(&note, true);
        match self.s3.put(&note_key(note.to, &note.note_id), &rec, Cond::IfAbsent).await.map_err(down)? {
            Put::Done(_) => Ok(()),
            Put::Lost => self.ack_note(note.to, &note.note_id).await,
        }
    }

    /// Writes `reg` only if the stored copy is older by (epoch, suspect flag), or absent:
    /// the backup only moves forward. A lost swap reads again (a few times).
    pub async fn put_if_newer(&self, reg: pb::Registration, now_ms: u64) -> Result<(), DirectoryError> {
        let rank = |r: &pb::Registration| (r.epoch, r.suspect.is_some());
        for _ in 0..5 {
            let current = self.get(reg.client_id).await?;
            let expected = match current {
                Some((cur, _)) if rank(&cur) >= rank(&reg) => return Ok(()), // the stored one is not older
                Some((_, v)) => Some(v),
                None => None,
            };
            if self.put(reg.clone(), expected, now_ms).await? {
                return Ok(());
            }
        }
        Err(DirectoryError::Unavailable(format!("directory/{}: kept changing", reg.client_id)))
    }

    /// Deletes the stored copy only if its epoch is at most `epoch` (D-18), and only the version
    /// read (If-Match), so a newer registration written meanwhile stays.
    pub async fn delete_if_not_newer(&self, client_id: ClientId, epoch: u64) -> Result<(), DirectoryError> {
        let key = directory_key(client_id);
        for _ in 0..5 {
            let Some((rec, etag)) = self.s3.get::<DirectoryRecord>(&key).await.map_err(down)? else {
                return Ok(()); // nothing stored
            };
            if rec.epoch > epoch {
                return Ok(()); // newer than what is being removed: keep it
            }
            if self.s3.try_delete_if_match(&key, &etag).await.map_err(down)? {
                self.seen.lock().unwrap().remove(&client_id);
                return Ok(());
            }
        }
        Err(DirectoryError::Unavailable(format!("{key}: kept changing during delete")))
    }

    /// Every stored note, for the memory-first reload: (recipient, note).
    pub async fn all_notes(&self) -> Result<Vec<(ClientId, StoredNote)>, DirectoryError> {
        let keys = self.s3.list_keys("notes/").await.map_err(down)?;
        let reads = stream::iter(keys)
            .map(|key| async move { self.s3.get::<NoteRecord>(&key).await })
            .buffer_unordered(QUERY_READS_IN_FLIGHT)
            .collect::<Vec<_>>()
            .await;
        let mut out = Vec::new();
        for r in reads {
            if let Some((rec, _)) = r.map_err(down)? {
                out.push((rec.to, rec.to_stored()));
            }
        }
        Ok(out)
    }
}


#[cfg(test)]
#[path = "s3_directory_tests.rs"]
mod tests;
