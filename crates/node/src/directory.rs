//! Discovery/Presence directory (P1, Phase 2): the rules behind the proto's `Directory` service.
//!
//! Three layers, so the storage can change without touching the rules:
//!
//! * [`DirectoryStore`]: storage only (get / version-checked put / list registrations; add / list /
//!   delete notes). [`MemoryDirectoryStore`] is the in-memory stand-in. P4's SeaweedFS version
//!   implements the same trait (version-checked put = S3 `If-Match` / `If-None-Match`).
//! * [`DirectoryRules`]: the Phase 2 Contract's rules, written once for any store: epoch order,
//!   expiry, query filters and order, suspects, note lifetime and cap.
//! * The gRPC service (next step) is a thin layer that calls the rules.
//!
//! Consistency across the 3 nodes (in-memory store): each node has its own table. Calls that
//! change state are sent by the client to all three nodes (as Submit in Phase 1), so the tables
//! receive the same updates without any node-to-node traffic (the professor's scope note).
//! Limit: a node that was muted or restarted missed the updates of that time until the client
//! registers again. The SeaweedFS store does not have this limit (one shared table).
//!
//! Every call is safe to repeat, so no request_id table is kept: Register follows the epoch,
//! LeaveNote is create-if-absent on note_id, AckNotes marks what is there as handled. A handled
//! note stays as a marker (tombstone) until its own expiry, so a late retry of its LeaveNote
//! finds it and does not bring it back.
//! Times are the node's clock in unix ms, passed in as `now_ms` so tests control the clock.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use common::config::{ClientIdentity, DirectoryConfig, FIRST_CLIENT_ID};
use common::conversions::zone_from_pb;
use common::domain::Zone;
use common::{ClientId, pb};

/// A stored registration's version: changes on every write, so a put can say
/// "only if nobody wrote since I read it". Opaque text, so the S3 store can use the ETag as is;
/// the in-memory store writes a counter.
pub type Version = String;

/// A stored note and whether the recipient already acked it. An acked note is a tombstone: never
/// delivered again, kept until its expiry only so a late retry of the same note_id is a duplicate.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredNote {
    pub note: pb::Note,
    pub acked: bool,
}

/// Why a directory call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectoryError {
    /// The request breaks a rule (bad id, zone, address, ...). Retrying the same request cannot help.
    Invalid(String),
    /// The storage could not be reached, or the entry kept changing. A retry may succeed.
    Unavailable(String),
}

/// Storage for the directory. Holds data only; every rule is in [`DirectoryRules`].
#[async_trait]
pub trait DirectoryStore: Send + Sync {
    /// The client's registration and its current version, if any.
    async fn get(
        &self,
        client_id: ClientId,
    ) -> Result<Option<(pb::Registration, Version)>, DirectoryError>;

    /// Writes `reg` only if the stored version is still `expected` (`None` = only if there is no
    /// entry yet). Returns false, writing nothing, if someone else wrote in between.
    /// `now_ms` is the rules' clock for this call (P4: the S3 store stamps `registered_at_ms` with
    /// it, so tests control it too); a store may ignore it.
    async fn put(
        &self,
        reg: pb::Registration,
        expected: Option<Version>,
        now_ms: u64,
    ) -> Result<bool, DirectoryError>;

    /// Every stored registration, expired ones included (the rules filter them).
    async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError>;

    /// P4 (D-06): the registrations a Query for `zone` must look at; a superset is fine, the
    /// rules filter. Default: everything (a full scan). A per-zone index replaces only this.
    async fn list_candidates(
        &self,
        _zone: Option<pb::Zone>,
    ) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.list().await
    }

    /// Stores `note` unless a note with the same (to, note_id) exists, acked or not. Returns false
    /// if it existed.
    async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError>;

    /// Every stored note for `client_id`, expired and acked ones included (the rules filter them).
    async fn notes_for(&self, client_id: ClientId) -> Result<Vec<StoredNote>, DirectoryError>;

    /// Marks one note as acked (a tombstone). A note that is not there is fine.
    async fn ack_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError>;

    /// Removes one note for good. A note that is not there is fine.
    async fn delete_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError>;

    /// P4 (D-17): this node's own presence view of the client (expiry and last heartbeat seq),
    /// counted from this node's receipt times. Never written to the storage.
    fn live(&self, client_id: ClientId) -> Option<Live>;

    /// P4 (D-17): sets this node's presence view of the client.
    fn set_live(&self, client_id: ClientId, live: Live);

    /// P4 (D-18): the epoch of an unexpired deleted marker (tombstone) for the client, if any.
    fn tombstone(&self, client_id: ClientId, now_ms: u64) -> Option<u64>;

    /// P4 (D-18): Deregister. Removes the entry (if its epoch is `epoch` or older) and this
    /// node's presence view, and keeps a tombstone (client_id, epoch) for the tombstone time, so
    /// a late copy of an older Register cannot bring the client back.
    async fn remove(&self, client_id: ClientId, epoch: u64, now_ms: u64) -> Result<(), DirectoryError>;
}

/// P4 (D-17): a client's presence on this node, in memory only (Contract: a heartbeat is never
/// written to the storage). Each node counts it from its own receipt time, so no clocks are
/// compared. Moved from P1's `DirectoryRules` into the store (Dec 1), so the store's table, its
/// sweep and its sync see one entry per client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Live {
    /// The registration it belongs to: a heartbeat for another epoch does not count.
    pub epoch: u64,
    /// The highest heartbeat seq seen for this epoch (0 = only the Register so far).
    pub seq: u64,
    /// This node's clock, unix ms: the entry is live until then.
    pub until_ms: u64,
}

/// P4 (D-18): how long a deleted marker is kept by default (Contract decision, 60 s).
pub const DEFAULT_TOMBSTONE_MS: u64 = 60_000;

/// The in-memory stand-in: P4 (D-17, Dec 1) the memory-first store without a storage backup, so
/// both backends run the same table, presence, tombstone, sweep and sync code.
#[allow(dead_code)] // the node builds the memory-first store directly; P1's tests use this name
pub type MemoryDirectoryStore = crate::memory_first::MemoryFirstStore;

/// What a call did. Goes into the node's directory log, so convergence can be measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Register: first entry for this client.
    Created,
    /// Register: a higher epoch replaced the entry (restart, zone move, offer change).
    Replaced,
    /// Register: same epoch (a retry); the stored answer is returned, nothing is written (D-09).
    Retry,
    /// Register: a lower epoch (an old, delayed message); nothing changed, the reply says STALE
    /// with the stored epoch (D-09).
    IgnoredOlder,
    /// ReportSuspect: the target is now marked.
    Marked,
    /// ReportSuspect: the target was already marked; nothing changed.
    AlreadySuspect,
    /// ReportSuspect: no live entry for the target; nothing changed.
    UnknownTarget,
    /// ReportSuspect: the reporter saw another epoch than the stored one (the target registered
    /// again since); nothing changed (D-04).
    StaleReport,
    /// LeaveNote: stored.
    NoteAdded,
    /// LeaveNote: the same note_id was already there (a retry); nothing changed.
    NoteDuplicate,
    /// LeaveNote: a PENDING_UPDATE already superseded by a newer one for the same incident and
    /// recipient (D-29, `superseded`): not kept. The sender still gets OK.
    NoteSuperseded,
    /// AckNotes: the listed notes are marked handled and never delivered again.
    Acked,
    /// AckNotes: every listed note was already acked or gone (a retry); nothing changed (#77).
    AckDuplicate,
    /// Heartbeat: the entry's in-memory expiry moved.
    Alive,
    /// Heartbeat: an older epoch or a seq not above the last one (a late copy); nothing changed.
    HeartbeatIgnored,
    /// Heartbeat: no live entry for this epoch on this node; the client registers again.
    Unknown,
    /// Deregister: the entry is gone (until a later Register).
    Deregistered,
    /// Deregister: there was no live entry anyway; nothing changed.
    AlreadyGone,
}

impl Outcome {
    /// The word written in the log.
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Created => "created",
            Outcome::Replaced => "replaced",
            Outcome::Retry => "retry",
            Outcome::IgnoredOlder => "ignored_older",
            Outcome::Marked => "marked",
            Outcome::AlreadySuspect => "already_suspect",
            Outcome::UnknownTarget => "unknown_target",
            Outcome::StaleReport => "stale_report",
            Outcome::NoteAdded => "note_added",
            Outcome::NoteDuplicate => "note_duplicate",
            Outcome::NoteSuperseded => "note_superseded",
            Outcome::Acked => "acked",
            Outcome::AckDuplicate => "ack_duplicate",
            Outcome::Alive => "alive",
            Outcome::HeartbeatIgnored => "heartbeat_ignored",
            Outcome::Unknown => "unknown",
            Outcome::Deregistered => "deregistered",
            Outcome::AlreadyGone => "already_gone",
        }
    }
}

/// A version-checked swap lost to another writer this many times in a row: give up and let the
/// client retry. With one entry per client, only the client's own retries race, so 8 is plenty.
const MAX_SWAP_ATTEMPTS: usize = 8;

/// The Contract's rules, on top of any [`DirectoryStore`].
pub struct DirectoryRules {
    store: Arc<dyn DirectoryStore>,
    cfg: DirectoryConfig,
    // P4 (D-17, Dec 1): P1's `presence` map moved into the store (`DirectoryStore::live`).
}

impl DirectoryRules {
    pub fn new(store: Arc<dyn DirectoryStore>, cfg: DirectoryConfig) -> Self {
        DirectoryRules { store, cfg }
    }

    /// When `reg` stops being live on this node: this node's presence view for its epoch.
    /// P4 (D-18, Dec 1): no fallback to the stored `expires_at_ms` (another machine's clock). The
    /// view comes from this node's own receipt time, the reload lease or a synced remaining lease;
    /// an entry without one counts as expired.
    fn expiry(&self, reg: &pb::Registration) -> u64 {
        match self.store.live(reg.client_id) {
            Some(live) if live.epoch == reg.epoch => live.until_ms,
            _ => 0,
        }
    }

    /// The entry is live (as Register or a heartbeat said) until `until_ms`. A newer epoch starts
    /// over at seq 0; the same epoch keeps its highest seq.
    fn set_live(&self, client_id: ClientId, epoch: u64, until_ms: u64) {
        let seq = match self.store.live(client_id) {
            Some(live) if live.epoch == epoch => live.seq,
            _ => 0,
        };
        self.store.set_live(client_id, Live { epoch, seq, until_ms });
    }

    /// Register: a higher epoch replaces the entry, clears the suspect flag and sets a new expiry;
    /// the same epoch is a retry: the stored answer, nothing written (P4, D-09: Register fans out to
    /// all 3 nodes, and a rewrite per retry made them contend on `If-Match`); a lower epoch is
    /// STALE: nothing written, and the reply carries the stored epoch so the client can register
    /// with stored + 1 (D-09). A client extends its lease with heartbeats (`heartbeat`), not by
    /// registering again; a same-epoch retry also moves this node's expiry, nothing written. An
    /// expired entry with the same epoch counts as absent: a fresh entry, without the old suspect
    /// flag. The reply carries every unexpired note.
    pub async fn register(
        &self,
        req: pb::RegisterRequest,
        now_ms: u64,
    ) -> Result<(pb::RegisterReply, Outcome), DirectoryError> {
        check_register(&req)?;
        let lease = self.cfg.registration_lease_ms;
        if let Some(dead) = self.store.tombstone(req.client_id, now_ms) {
            if req.epoch <= dead {
                // D-18: deregistered at epoch `dead`. A copy of that or an older Register is
                // STALE, so a late retry cannot bring the client back; a higher epoch registers.
                let reply = pb::RegisterReply {
                    expires_in_ms: 0,
                    notes: self.pending_notes(req.client_id, now_ms).await?,
                    stale: true,
                    stored_epoch: dead,
                };
                return Ok((reply, Outcome::IgnoredOlder));
            }
        }
        for _ in 0..MAX_SWAP_ATTEMPTS {
            let (new, expected, outcome) = match self.store.get(req.client_id).await? {
                None => (fresh(&req, now_ms + lease), None, Outcome::Created),
                Some((cur, v)) if req.epoch > cur.epoch => {
                    (fresh(&req, now_ms + lease), Some(v), Outcome::Replaced)
                }
                Some((cur, v)) if req.epoch == cur.epoch && self.expiry(&cur) <= now_ms => {
                    (fresh(&req, now_ms + lease), Some(v), Outcome::Created) // was gone: start over
                }
                Some((cur, _)) => {
                    // Same epoch (live): a retry. No write; this node's own expiry moves to its
                    // receipt time + lease (in memory only). Lower: STALE, nothing changes.
                    let stale = req.epoch < cur.epoch;
                    if !stale {
                        self.set_live(req.client_id, cur.epoch, now_ms + lease);
                    }
                    let reply = pb::RegisterReply {
                        expires_in_ms: self.expiry(&cur).saturating_sub(now_ms),
                        notes: self.pending_notes(req.client_id, now_ms).await?,
                        stale,
                        stored_epoch: cur.epoch,
                    };
                    let outcome = if stale { Outcome::IgnoredOlder } else { Outcome::Retry };
                    return Ok((reply, outcome));
                }
            };
            if self.store.put(new, expected, now_ms).await? {
                self.set_live(req.client_id, req.epoch, now_ms + lease);
                let reply = pb::RegisterReply {
                    expires_in_ms: lease,
                    notes: self.pending_notes(req.client_id, now_ms).await?,
                    stale: false,
                    stored_epoch: req.epoch,
                };
                return Ok((reply, outcome));
            }
            // Someone wrote in between (a retry of this client racing itself): read again.
        }
        Err(DirectoryError::Unavailable(format!(
            "client {}: entry kept changing during register",
            req.client_id
        )))
    }

    /// Query: live entries, optionally only in one zone (the client's registered zone) and/or with an
    /// offer of one resource type. Expired entries are always skipped; suspects are returned,
    /// marked, after everyone else (P4, D-11: `online_only` skips expired entries only, which every
    /// Query already does). Fixed order (not suspected first, then by client_id), limit applied
    /// after sorting, so the same table gives the same answer on every node.
    pub async fn query(
        &self,
        req: &pb::QueryRequest,
        now_ms: u64,
    ) -> Result<Vec<pb::Registration>, DirectoryError> {
        let zone = match req.zone {
            Some(z) => Some(zone_from_pb(z).map_err(DirectoryError::Invalid)?),
            None => None, // any zone
        };
        let capability = match pb::ResourceType::try_from(req.capability) {
            Ok(pb::ResourceType::Unspecified) => None, // any capability
            Ok(t) => Some(t as i32),
            Err(_) => {
                return Err(DirectoryError::Invalid(format!(
                    "unknown capability {}",
                    req.capability
                )));
            }
        };
        let candidates = if req.client_id != 0 {
            // One client (the endpoint lookup, on every subscription push): read that one entry
            // instead of all of them. On SeaweedFS that is one GET instead of one per client.
            need_client_id(req.client_id, "client_id")?;
            self.store.get(req.client_id).await?.map(|(r, _)| r).into_iter().collect()
        } else {
            self.store.list_candidates(req.zone).await? // 0 = any client; P4 (D-06): the zone's candidates
        };
        let mut found: Vec<pb::Registration> = candidates
            .into_iter()
            .map(|mut r| {
                r.expires_at_ms = self.expiry(&r); // this node's view, heartbeats included
                r
            })
            .filter(|r| r.expires_at_ms > now_ms)
            .filter(|r| zone.is_none_or(|z| r.zone.is_some_and(|rz| same_zone(rz, z))))
            .filter(|r| capability.is_none_or(|c| r.offers.iter().any(|o| o.resource_type == c)))
            .collect();
        found.sort_by_key(|r| (r.suspect.is_some(), r.client_id));
        if req.limit > 0 {
            found.truncate(req.limit as usize);
        }
        Ok(found)
    }

    /// ReportSuspect: mark the target as reported silent. A registration with a newer epoch clears it.
    /// P4 (D-04): only if the stored epoch is the one the reporter saw (`req.epoch`; 0 = flag the
    /// current entry), so a report about an old registration cannot flag a new one.
    pub async fn report_suspect(
        &self,
        req: &pb::ReportSuspectRequest,
        now_ms: u64,
    ) -> Result<Outcome, DirectoryError> {
        need_request_id(&req.request_id)?;
        need_client_id(req.reporter, "reporter")?;
        need_client_id(req.target, "target")?;
        if req.reporter == req.target {
            return Err(DirectoryError::Invalid(format!("client {} reported itself", req.target)));
        }
        for _ in 0..MAX_SWAP_ATTEMPTS {
            let Some((mut cur, v)) = self.store.get(req.target).await? else {
                return Ok(Outcome::UnknownTarget);
            };
            // P4 (D-17): one read of this node's presence view. If it already belongs to another
            // epoch, a Register replaced the entry after our read: read again.
            match self.store.live(req.target) {
                Some(l) if l.epoch != cur.epoch => continue,
                Some(l) if l.until_ms > now_ms => {}
                _ => return Ok(Outcome::UnknownTarget), // expired: Query already leaves it out
            }
            if req.epoch != 0 && req.epoch != cur.epoch {
                return Ok(Outcome::StaleReport); // about another registration than the stored one
            }
            if cur.suspect.is_some() {
                return Ok(Outcome::AlreadySuspect); // keep the first report's time
            }
            cur.suspect = Some(pb::Suspect {
                reporter: req.reporter,
                reported_at_ms: now_ms,
                reported_epoch: cur.epoch,
            });
            if self.store.put(cur, Some(v), now_ms).await? {
                return Ok(Outcome::Marked);
            }
        }
        Err(DirectoryError::Unavailable(format!(
            "client {}: entry kept changing during report",
            req.target
        )))
    }

    /// Presence heartbeat (Contract, "Presence: heartbeat and lease"). Moves this node's in-memory
    /// expiry to its own receipt time plus the lease; nothing is written to the storage.
    /// Every case, and what the client must do: docs/p4-directory.md, "Presence rules (read this
    /// if you write client code)".
    ///
    /// | Heartbeat | Answer |
    /// |---|---|
    /// | live entry, same epoch, seq above the last one | OK: the expiry moves |
    /// | older epoch, or seq not above the last one (a late or repeated copy) | IGNORED |
    /// | no entry, an expired one, or a newer epoch than stored (this node missed the Register) | UNKNOWN: the client registers again |
    pub async fn heartbeat(
        &self,
        req: &pb::PresenceHeartbeat,
        now_ms: u64,
    ) -> Result<(pb::PresenceReply, Outcome), DirectoryError> {
        need_client_id(req.client_id, "client_id")?;
        let reply = |status: pb::PresenceStatus, expires_in_ms: u64| pb::PresenceReply {
            status: status as i32,
            expires_in_ms,
        };
        let Some((cur, _)) = self.store.get(req.client_id).await? else {
            // D-18: no entry here (never registered, deregistered or swept): register again.
            return Ok((reply(pb::PresenceStatus::Unknown, 0), Outcome::Unknown));
        };
        if req.epoch < cur.epoch {
            // D-18: an older epoch is a late copy from before the client re-registered: ignored.
            return Ok((reply(pb::PresenceStatus::Ignored, 0), Outcome::HeartbeatIgnored));
        }
        if req.epoch > cur.epoch {
            // D-19a: newer epoch => UNKNOWN; this node missed a Register, the client re-registers.
            return Ok((reply(pb::PresenceStatus::Unknown, 0), Outcome::Unknown));
        }
        if self.expiry(&cur) <= now_ms {
            // D-18: expired here: UNKNOWN, the client registers again.
            return Ok((reply(pb::PresenceStatus::Unknown, 0), Outcome::Unknown));
        }
        let lease = self.cfg.registration_lease_ms;
        // A Deregister or the sweep can remove the view after expiry() above read it, and a
        // Register can replace it with another epoch's: either way this entry is gone here, so
        // UNKNOWN (the client registers again), and another epoch's view is left alone.
        let live = match self.store.live(req.client_id) {
            Some(live) if live.epoch == cur.epoch => live,
            _ => return Ok((reply(pb::PresenceStatus::Unknown, 0), Outcome::Unknown)),
        };
        if req.seq <= live.seq {
            // D-18: seq not above the last one = a late or repeated copy: ignored (so a client's
            // seq must count up per heartbeat).
            return Ok((reply(pb::PresenceStatus::Ignored, 0), Outcome::HeartbeatIgnored));
        }
        // D-18: same epoch, newer seq: live until this node's own receipt time + lease.
        self.store.set_live(req.client_id, Live { epoch: cur.epoch, seq: req.seq, until_ms: now_ms + lease });
        Ok((reply(pb::PresenceStatus::Ok, lease), Outcome::Alive))
    }

    /// Deregister: a clean exit (docs/p4-directory.md, "Presence rules"). P4 (D-18, Dec 1),
    /// replacing P1's soft delete: with an epoch at or above the stored one, the entry is removed
    /// and a tombstone (client_id, epoch) is kept for 60 s, so a late copy of an older Register
    /// cannot bring the client back; the storage copy is deleted in the background only if it is
    /// not newer. An older epoch is ignored, so a late Deregister cannot remove a newer
    /// registration. Safe to repeat. A node without the entry still keeps the tombstone.
    pub async fn deregister(
        &self,
        req: &pb::DeregisterRequest,
        now_ms: u64,
    ) -> Result<Outcome, DirectoryError> {
        need_request_id(&req.request_id)?;
        need_client_id(req.client_id, "client_id")?;
        let cur = self.store.get(req.client_id).await?.map(|(r, _)| r);
        if cur.as_ref().is_some_and(|c| req.epoch < c.epoch) {
            // D-18: older than the stored registration: a late Deregister, ignored.
            return Ok(Outcome::IgnoredOlder);
        }
        let was_live = cur.as_ref().is_some_and(|c| self.expiry(c) > now_ms);
        // D-18: epoch >= stored: removed, tombstone (client_id, epoch) for 60 s.
        self.store.remove(req.client_id, req.epoch, now_ms).await?;
        Ok(if was_live { Outcome::Deregistered } else { Outcome::AlreadyGone })
    }

    /// LeaveNote: store it unless the same note_id is there (a retry). The node stamps the times.
    /// Past `notes_per_client` for the recipient, the oldest notes are dropped.
    pub async fn leave_note(
        &self,
        req: pb::LeaveNoteRequest,
        now_ms: u64,
    ) -> Result<Outcome, DirectoryError> {
        need_request_id(&req.request_id)?;
        let Some(mut note) = req.note else {
            return Err(DirectoryError::Invalid("LeaveNote without a note".into()));
        };
        check_note(&note)?;
        note.created_at_ms = now_ms;
        note.expires_at_ms = now_ms + self.cfg.note_lifetime_ms;
        let to = note.to;
        let note_id = note.note_id.clone();
        if !self.store.add_note(note).await? {
            return Ok(Outcome::NoteDuplicate); // the first copy keeps its times
        }
        // D-29: a PENDING_UPDATE superseded by a newer one for the same incident and recipient
        // is deleted (the new note itself, if an older copy arrived late).
        let all = self.store.notes_for(to).await?;
        let old = superseded(&all, now_ms);
        for id in &old {
            self.store.delete_note(to, id).await?;
        }
        // Keep at most notes_per_client live notes: drop expired ones (tombstones too), then the
        // oldest. Tombstones do not count toward the cap.
        let mut notes = Vec::new();
        for s in all {
            if old.contains(&s.note.note_id) {
                continue;
            }
            if s.note.expires_at_ms <= now_ms {
                self.store.delete_note(to, &s.note.note_id).await?;
            } else if !s.acked {
                notes.push(s.note);
            }
        }
        notes.sort_by(|a, b| (a.created_at_ms, &a.note_id).cmp(&(b.created_at_ms, &b.note_id)));
        let extra = notes.len().saturating_sub(self.cfg.notes_per_client);
        for n in &notes[..extra] {
            self.store.delete_note(to, &n.note_id).await?;
        }
        Ok(if old.contains(&note_id) { Outcome::NoteSuperseded } else { Outcome::NoteAdded })
    }

    /// AckNotes: the client handled these notes; mark them so they are never delivered again
    /// (tombstones, removed at their expiry). Acking one already acked or gone is fine.
    pub async fn ack_notes(&self, req: &pb::AckNotesRequest) -> Result<Outcome, DirectoryError> {
        need_request_id(&req.request_id)?;
        need_client_id(req.client_id, "client_id")?;
        // #77: did this ack change anything? Only if one of the notes was still unacked here.
        let unacked: std::collections::HashSet<String> = self
            .store
            .notes_for(req.client_id)
            .await?
            .into_iter()
            .filter(|s| !s.acked)
            .map(|s| s.note.note_id)
            .collect();
        let changes = req.note_ids.iter().any(|id| unacked.contains(id));
        for id in &req.note_ids {
            self.store.ack_note(req.client_id, id).await?;
        }
        Ok(if changes { Outcome::Acked } else { Outcome::AckDuplicate })
    }

    /// Unexpired, unacked notes for `client_id`, oldest first. Expired ones (tombstones too) are
    /// deleted on the way (a note is about the current state: an old one is dropped, never replayed).
    async fn pending_notes(
        &self,
        client_id: ClientId,
        now_ms: u64,
    ) -> Result<Vec<pb::Note>, DirectoryError> {
        let all = self.store.notes_for(client_id).await?;
        // D-29: never deliver a superseded PENDING_UPDATE, whatever this node's copy holds (e.g.
        // both reloaded from a backup written before the delete).
        let old = superseded(&all, now_ms);
        let mut notes = Vec::new();
        for s in all {
            if s.note.expires_at_ms <= now_ms {
                self.store.delete_note(client_id, &s.note.note_id).await?;
            } else if !s.acked && !old.contains(&s.note.note_id) {
                notes.push(s.note);
            }
        }
        notes.sort_by(|a, b| (a.created_at_ms, &a.note_id).cmp(&(b.created_at_ms, &b.note_id)));
        Ok(notes)
    }
}

/// D-29: the unacked PENDING_UPDATE notes (note_ids) that a newer one replaces.
///
/// The rule (docs/p4-directory.md, "PENDING_UPDATE replacement"): two PENDING_UPDATEs for the same
/// recipient (`to`) and `incident_id` are compared only if their updates come from the same
/// `origin`; the newer is the one with the higher `update.created_at_ms` (the origin's own
/// clock), and it replaces the older. Updates from different origins, or with equal times, are
/// not comparable: both are kept. A same `update.message_id` is the same update: the copy with
/// the lower note_id is kept. The cloud's own `created_at_ms` (this node's arrival time) is never
/// used, so every node keeps the same note whatever order the copies arrived in.
///
/// An acked (delivered) newer note still replaces older ones: an older copy that arrives after
/// the newer one was delivered is not delivered. Unexpired notes only.
fn superseded(all: &[StoredNote], now_ms: u64) -> HashSet<String> {
    let pending: Vec<(&StoredNote, &pb::ForwardMessage)> = all
        .iter()
        .filter(|s| s.note.kind == pb::NoteKind::PendingUpdate as i32 && s.note.expires_at_ms > now_ms)
        .filter_map(|s| s.note.update.as_ref().map(|u| (s, u)))
        .collect();
    let mut out = HashSet::new();
    for &(old, ou) in &pending {
        if old.acked {
            continue; // already delivered: nothing to drop
        }
        let replaced = pending.iter().any(|&(new, nu)| {
            new.note.note_id != old.note.note_id
                && new.note.to == old.note.to
                && new.note.incident_id == old.note.incident_id
                && nu.origin == ou.origin
                && if nu.message_id == ou.message_id {
                    new.note.note_id < old.note.note_id // the same update twice: keep one
                } else {
                    nu.created_at_ms > ou.created_at_ms
                }
        });
        if replaced {
            out.insert(old.note.note_id.clone());
        }
    }
    out
}

/// A new entry from a Register: no suspect flag.
fn fresh(req: &pb::RegisterRequest, expires_at_ms: u64) -> pb::Registration {
    pb::Registration {
        client_id: req.client_id,
        role: req.role.clone(),
        zone: req.zone,
        endpoint: req.endpoint.clone(),
        offers: req.offers.clone(),
        epoch: req.epoch,
        expires_at_ms,
        suspect: None,
    }
}

fn same_zone(a: pb::Zone, b: Zone) -> bool {
    a.x == u32::from(b.x) && a.y == u32::from(b.y)
}

/// The same identity checks as a client's own config (`ClientIdentity`), plus the epoch and offers.
fn check_register(req: &pb::RegisterRequest) -> Result<(), DirectoryError> {
    need_request_id(&req.request_id)?;
    let zone = req
        .zone
        .ok_or_else(|| DirectoryError::Invalid(format!("client {}: no zone", req.client_id)))?;
    let zone = zone_from_pb(zone).map_err(DirectoryError::Invalid)?;
    ClientIdentity::new(req.client_id, req.role.clone(), zone, req.endpoint.clone())
        .map_err(|e| DirectoryError::Invalid(e.to_string()))?;
    if req.epoch == 0 {
        return Err(DirectoryError::Invalid(format!(
            "client {}: epoch is 0",
            req.client_id
        )));
    }
    for o in &req.offers {
        if o.owner != req.client_id {
            return Err(DirectoryError::Invalid(format!(
                "client {}: offer {} names owner {}",
                req.client_id, o.resource_id, o.owner
            )));
        }
        match pb::ResourceType::try_from(o.resource_type) {
            Ok(pb::ResourceType::Unspecified) | Err(_) => {
                return Err(DirectoryError::Invalid(format!(
                    "client {}: offer {} has no valid resource type",
                    req.client_id, o.resource_id
                )));
            }
            Ok(_) => {}
        }
        if o.quantity == 0 {
            return Err(DirectoryError::Invalid(format!(
                "client {}: offer {} has quantity 0",
                req.client_id, o.resource_id
            )));
        }
        let location = o.location.ok_or_else(|| {
            DirectoryError::Invalid(format!(
                "client {}: offer {} has no location",
                req.client_id, o.resource_id
            ))
        })?;
        zone_from_pb(location).map_err(DirectoryError::Invalid)?;
    }
    Ok(())
}

fn check_note(n: &pb::Note) -> Result<(), DirectoryError> {
    if n.note_id.is_empty() {
        return Err(DirectoryError::Invalid("note without note_id".into()));
    }
    need_client_id(n.to, "note.to")?;
    need_client_id(n.from, "note.from")?;
    match pb::NoteKind::try_from(n.kind) {
        Ok(pb::NoteKind::NeedResource) if !(1..=10).contains(&n.urgency) => Err(
            DirectoryError::Invalid(format!("note {}: urgency {} is not 1..10", n.note_id, n.urgency)),
        ),
        Ok(pb::NoteKind::ReturnResource) if n.lease_id.is_empty() => Err(DirectoryError::Invalid(
            format!("note {}: RETURN_RESOURCE needs a lease_id", n.note_id),
        )),
        Ok(pb::NoteKind::PendingUpdate) if n.update.is_none() || n.incident_id == 0 => {
            Err(DirectoryError::Invalid(format!(
                "note {}: PENDING_UPDATE needs the update and its incident_id",
                n.note_id
            )))
        }
        Ok(pb::NoteKind::NeedResource | pb::NoteKind::ReturnResource | pb::NoteKind::PendingUpdate) => Ok(()),
        _ => Err(DirectoryError::Invalid(format!(
            "note {}: no valid kind",
            n.note_id
        ))),
    }
}

fn need_request_id(id: &str) -> Result<(), DirectoryError> {
    if id.is_empty() {
        return Err(DirectoryError::Invalid("missing request_id".into()));
    }
    Ok(())
}

fn need_client_id(id: ClientId, what: &str) -> Result<(), DirectoryError> {
    if id < FIRST_CLIENT_ID {
        return Err(DirectoryError::Invalid(format!(
            "{what} {id} is not a client id (they start at {FIRST_CLIENT_ID})"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_764_513_600_000; // some fixed "node clock" time
    const LEASE: u64 = 30_000; // the default registration lease (Contract: 30 s)

    fn rules() -> DirectoryRules {
        DirectoryRules::new(Arc::new(MemoryDirectoryStore::new()), DirectoryConfig::default())
    }

    fn offer(owner: ClientId, id: u64, t: pb::ResourceType) -> pb::Offer {
        pb::Offer {
            resource_id: id,
            owner,
            resource_type: t as i32,
            quantity: 1,
            available: true,
            location: Some(pb::Zone { x: 1, y: 1 }),
            lease_ms: 10_000,
        }
    }

    fn reg(id: ClientId, x: u32, y: u32, epoch: u64) -> pb::RegisterRequest {
        pb::RegisterRequest {
            request_id: format!("r-{id}-{epoch}"),
            client_id: id,
            role: "hospital".into(),
            zone: Some(pb::Zone { x, y }),
            endpoint: format!("127.0.0.1:{}", 50_000 + id % 10_000),
            offers: vec![],
            epoch,
        }
    }

    fn query_all() -> pb::QueryRequest {
        pb::QueryRequest { zone: None, capability: 0, online_only: false, limit: 0, client_id: 0 }
    }

    fn ids(found: &[pb::Registration]) -> Vec<ClientId> {
        found.iter().map(|r| r.client_id).collect()
    }

    fn note(id: &str, to: ClientId) -> pb::LeaveNoteRequest {
        pb::LeaveNoteRequest {
            request_id: format!("req-{id}"),
            note: Some(pb::Note {
                note_id: id.into(),
                to,
                from: 10_009,
                kind: pb::NoteKind::NeedResource as i32,
                resource_id: 7,
                lease_id: String::new(),
                urgency: 5,
                created_at_ms: 0,
                expires_at_ms: 0,
                ..Default::default()
            }),
        }
    }

    /// A PENDING_UPDATE for client 10_001 about `incident`, from `origin`, made at `at` on the
    /// origin's clock.
    fn pending(id: &str, origin: ClientId, incident: u64, at: u64, message_id: &str) -> pb::LeaveNoteRequest {
        let mut req = note(id, 10_001);
        let n = req.note.as_mut().unwrap();
        n.kind = pb::NoteKind::PendingUpdate as i32;
        n.resource_id = 0;
        n.urgency = 0;
        n.from = origin;
        n.incident_id = incident;
        n.update = Some(pb::ForwardMessage {
            message_id: message_id.into(),
            origin,
            kind: pb::ForwardKind::IncidentSummary as i32,
            payload: vec![0, 1, 255],
            hops_left: 2,
            created_at_ms: at,
            ..Default::default()
        });
        req
    }

    async fn pending_ids(d: &DirectoryRules, now: u64) -> Vec<String> {
        let mut ids: Vec<String> = d.pending_notes(10_001, now).await.unwrap().into_iter().map(|n| n.note_id).collect();
        ids.sort();
        ids
    }

    /// D-29: a newer PENDING_UPDATE (same recipient, incident and origin; a higher origin time)
    /// replaces the older one, in every arrival order, so all nodes keep the same note.
    #[tokio::test]
    async fn a_newer_pending_update_replaces_the_older_in_any_arrival_order() {
        let copies = [("a", 100, "m1"), ("b", 300, "m3"), ("c", 200, "m2")];
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let d = rules();
            let mut outcomes = Vec::new();
            for i in order {
                let (id, at, m) = copies[i];
                outcomes.push(d.leave_note(pending(id, 10_002, 42, at, m), NOW).await.unwrap());
            }
            assert_eq!(pending_ids(&d, NOW).await, vec!["b"], "order {order:?}");
            // The newest is never refused; a copy older than one already stored is.
            assert_eq!(outcomes[order.iter().position(|&i| i == 1).unwrap()], Outcome::NoteAdded);
        }
    }

    /// D-29: what is not comparable is kept: another origin (another clock), another incident,
    /// another recipient, or the same time. Other kinds of notes are never touched.
    #[tokio::test]
    async fn pending_updates_that_cannot_be_compared_are_all_kept() {
        let d = rules();
        d.leave_note(pending("a", 10_002, 42, 200, "m1"), NOW).await.unwrap();
        d.leave_note(pending("b", 10_003, 42, 100, "m2"), NOW).await.unwrap(); // another origin, older clock
        d.leave_note(pending("c", 10_002, 43, 100, "m3"), NOW).await.unwrap(); // another incident
        d.leave_note(pending("d", 10_002, 42, 200, "m4"), NOW).await.unwrap(); // the same time
        d.leave_note(note("e", 10_001), NOW).await.unwrap(); // a NEED_RESOURCE
        let mut other = pending("f", 10_002, 42, 900, "m5");
        other.note.as_mut().unwrap().to = 10_005; // another recipient
        d.leave_note(other, NOW).await.unwrap();
        assert_eq!(pending_ids(&d, NOW).await, vec!["a", "b", "c", "d", "e"]);
    }

    /// D-29: the same update twice (same message_id, two note_ids) is kept once; an older copy
    /// arriving after the newer one was delivered (acked) is not delivered.
    #[tokio::test]
    async fn the_same_update_twice_is_kept_once_and_an_acked_newer_one_still_wins() {
        let d = rules();
        d.leave_note(pending("n2", 10_002, 42, 300, "m1"), NOW).await.unwrap();
        d.leave_note(pending("n1", 10_002, 42, 300, "m1"), NOW).await.unwrap();
        assert_eq!(pending_ids(&d, NOW).await, vec!["n1"], "lower note_id kept");
        let ack = pb::AckNotesRequest { request_id: "k".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
        d.ack_notes(&ack).await.unwrap();
        let late = d.leave_note(pending("n0", 10_002, 42, 100, "m0"), NOW).await.unwrap();
        assert_eq!(late, Outcome::NoteSuperseded);
        assert!(pending_ids(&d, NOW).await.is_empty());
    }

    #[tokio::test]
    async fn register_then_query_finds_it() {
        let d = rules();
        let (reply, outcome) = d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        assert_eq!(outcome, Outcome::Created);
        assert_eq!(reply.expires_in_ms, LEASE);
        assert!(reply.notes.is_empty());
        let found = d.query(&query_all(), NOW).await.unwrap();
        assert_eq!(ids(&found), vec![10_001]);
        assert_eq!(found[0].expires_at_ms, NOW + LEASE);
        assert_eq!(found[0].epoch, 100);
    }

    #[tokio::test]
    async fn higher_epoch_replaces_and_lower_is_ignored() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        // Zone move: a newer registration with a higher epoch.
        let (_, o) = d.register(reg(10_001, 4, 4, 200), NOW + 5).await.unwrap();
        assert_eq!(o, Outcome::Replaced);
        // The old "zone (2,3)" message arrives late: ignored, and STALE with the stored epoch.
        let (reply, o) = d.register(reg(10_001, 2, 3, 100), NOW + 10).await.unwrap();
        assert_eq!(o, Outcome::IgnoredOlder);
        assert_eq!(reply.expires_in_ms, LEASE - 5); // what is left of the stored entry
        assert!(reply.stale);
        assert_eq!(reply.stored_epoch, 200);
        let found = d.query(&query_all(), NOW + 10).await.unwrap();
        assert_eq!(found.len(), 1, "one entry per client");
        assert_eq!(found[0].zone, Some(pb::Zone { x: 4, y: 4 }));
    }

    #[tokio::test]
    async fn same_epoch_is_a_retry_answered_from_the_stored_entry() {
        // P4, D-09 as revised Dec 1: a retry writes nothing to the store, but this node's own
        // in-memory expiry moves to its receipt time + lease.
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        let (reply, o) = d.register(reg(10_001, 2, 3, 100), NOW + 1_000).await.unwrap();
        assert_eq!(o, Outcome::Retry);
        assert_eq!((reply.expires_in_ms, reply.stale, reply.stored_epoch), (LEASE, false, 100));
        let found = d.query(&query_all(), NOW + 1_000).await.unwrap();
        assert_eq!(found[0].expires_at_ms, NOW + 1_000 + LEASE, "this node's view");
    }

    #[tokio::test]
    async fn expired_registrations_are_not_returned() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        assert_eq!(d.query(&query_all(), NOW + LEASE - 1).await.unwrap().len(), 1);
        assert!(d.query(&query_all(), NOW + LEASE).await.unwrap().is_empty());
        // Registering again brings it back (a client that was away).
        d.register(reg(10_001, 2, 3, 300), NOW + LEASE + 1).await.unwrap();
        assert_eq!(d.query(&query_all(), NOW + LEASE + 1).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn query_filters_by_zone_and_capability_with_a_fixed_order() {
        let d = rules();
        let mut with_ambulance = reg(10_003, 2, 3, 1);
        with_ambulance.offers = vec![offer(10_003, 1, pb::ResourceType::Ambulance)];
        let mut with_truck = reg(10_002, 2, 3, 1);
        with_truck.offers = vec![offer(10_002, 2, pb::ResourceType::FireTruck)];
        d.register(with_ambulance, NOW).await.unwrap();
        d.register(with_truck, NOW).await.unwrap();
        d.register(reg(10_001, 0, 0, 1), NOW).await.unwrap();

        // Everyone, ordered by client_id.
        assert_eq!(ids(&d.query(&query_all(), NOW).await.unwrap()), vec![10_001, 10_002, 10_003]);
        // Zone (2,3) only.
        let mut q = query_all();
        q.zone = Some(pb::Zone { x: 2, y: 3 });
        assert_eq!(ids(&d.query(&q, NOW).await.unwrap()), vec![10_002, 10_003]);
        // Zone (2,3) and an ambulance.
        q.capability = pb::ResourceType::Ambulance as i32;
        assert_eq!(ids(&d.query(&q, NOW).await.unwrap()), vec![10_003]);
        // Limit.
        let mut q = query_all();
        q.limit = 2;
        assert_eq!(ids(&d.query(&q, NOW).await.unwrap()), vec![10_001, 10_002]);
        // One client by id (to find its endpoint); an unknown id finds nothing.
        let mut q = query_all();
        q.client_id = 10_002;
        assert_eq!(ids(&d.query(&q, NOW).await.unwrap()), vec![10_002]);
        q.client_id = 10_077;
        assert!(d.query(&q, NOW).await.unwrap().is_empty());
        // Bad filters are refused.
        let mut q = query_all();
        q.client_id = 42; // not a client id
        assert!(matches!(d.query(&q, NOW).await, Err(DirectoryError::Invalid(_))));
        let mut q = query_all();
        q.zone = Some(pb::Zone { x: 5, y: 0 });
        assert!(matches!(d.query(&q, NOW).await, Err(DirectoryError::Invalid(_))));
        let mut q = query_all();
        q.capability = 99;
        assert!(matches!(d.query(&q, NOW).await, Err(DirectoryError::Invalid(_))));
    }

    #[tokio::test]
    async fn suspects_go_last_are_still_returned_when_online_only_and_cleared_by_a_newer_epoch() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        d.register(reg(10_002, 2, 3, 100), NOW).await.unwrap();
        let report = pb::ReportSuspectRequest { request_id: "s1".into(), reporter: 10_002, target: 10_001, epoch: 100 };
        assert_eq!(d.report_suspect(&report, NOW + 1).await.unwrap(), Outcome::Marked);
        assert_eq!(d.report_suspect(&report, NOW + 2).await.unwrap(), Outcome::AlreadySuspect);

        let found = d.query(&query_all(), NOW + 3).await.unwrap();
        assert_eq!(ids(&found), vec![10_002, 10_001], "the suspect comes last");
        let s = found[1].suspect.unwrap();
        assert_eq!((s.reporter, s.reported_at_ms, s.reported_epoch), (10_002, NOW + 1, 100), "first report kept");
        // P4, D-11: online_only skips expired entries only; the suspect is still returned, last.
        let mut online = query_all();
        online.online_only = true;
        assert_eq!(ids(&d.query(&online, NOW + 3).await.unwrap()), vec![10_002, 10_001]);

        // A retry of the old registration does not clear it; a newer epoch does.
        d.register(reg(10_001, 2, 3, 100), NOW + 4).await.unwrap();
        assert!(d.query(&online, NOW + 4).await.unwrap()[1].suspect.is_some());
        d.register(reg(10_001, 2, 3, 200), NOW + 5).await.unwrap();
        let found = d.query(&online, NOW + 5).await.unwrap();
        assert_eq!(ids(&found), vec![10_001, 10_002]);
        assert!(found.iter().all(|r| r.suspect.is_none()));

        // Unknown or expired targets change nothing.
        let unknown = pb::ReportSuspectRequest { request_id: "s2".into(), reporter: 10_002, target: 10_077, epoch: 0 };
        assert_eq!(d.report_suspect(&unknown, NOW).await.unwrap(), Outcome::UnknownTarget);
        assert_eq!(d.report_suspect(&report, NOW + 5 + LEASE).await.unwrap(), Outcome::UnknownTarget);
    }

    #[tokio::test]
    async fn notes_arrive_in_the_register_reply_until_acked() {
        let d = rules();
        // Left while 10_001 is offline (not even registered yet).
        assert_eq!(d.leave_note(note("n1", 10_001), NOW).await.unwrap(), Outcome::NoteAdded);
        assert_eq!(d.leave_note(note("n2", 10_001), NOW + 1).await.unwrap(), Outcome::NoteAdded);
        // A retry of n1 later does not make a second note or move its times.
        assert_eq!(d.leave_note(note("n1", 10_001), NOW + 2).await.unwrap(), Outcome::NoteDuplicate);

        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 3).await.unwrap();
        let got: Vec<&str> = reply.notes.iter().map(|n| n.note_id.as_str()).collect();
        assert_eq!(got, vec!["n1", "n2"], "oldest first");
        assert_eq!(reply.notes[0].created_at_ms, NOW);
        assert_eq!(reply.notes[0].expires_at_ms, NOW + 120_000);

        // Ack n1: the next register reply has only n2. Acking twice is harmless.
        let ack = pb::AckNotesRequest { request_id: "a1".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
        d.ack_notes(&ack).await.unwrap();
        d.ack_notes(&ack).await.unwrap();
        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 4).await.unwrap();
        assert_eq!(reply.notes.len(), 1);
        assert_eq!(reply.notes[0].note_id, "n2");
    }

    #[tokio::test]
    async fn expired_notes_are_dropped_not_delivered() {
        let d = rules();
        d.leave_note(note("old", 10_001), NOW).await.unwrap();
        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 120_000).await.unwrap();
        assert!(reply.notes.is_empty());
    }

    #[tokio::test]
    async fn past_the_cap_the_oldest_notes_are_dropped() {
        let d = rules();
        for i in 0..25u64 {
            d.leave_note(note(&format!("n{i:02}"), 10_001), NOW + i).await.unwrap();
        }
        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 30).await.unwrap();
        assert_eq!(reply.notes.len(), 20);
        assert_eq!(reply.notes[0].note_id, "n05", "n00..n04 were the oldest");
        assert_eq!(reply.notes[19].note_id, "n24");
    }

    #[tokio::test]
    async fn bad_requests_are_refused() {
        let d = rules();
        let mut bad = vec![
            reg(9_999, 2, 3, 1),     // not a client id
            reg(10_001, 5, 0, 1),    // off the grid
            reg(10_001, 2, 3, 0),    // epoch 0
        ];
        let mut r = reg(10_001, 2, 3, 1);
        r.endpoint = "0.0.0.0:6000".into(); // nobody can dial it
        bad.push(r);
        let mut r = reg(10_001, 2, 3, 1);
        r.request_id.clear();
        bad.push(r);
        let mut r = reg(10_001, 2, 3, 1);
        r.offers = vec![offer(10_002, 1, pb::ResourceType::Ambulance)]; // someone else's offer
        bad.push(r);
        let mut r = reg(10_001, 2, 3, 1);
        r.offers = vec![offer(10_001, 1, pb::ResourceType::Unspecified)];
        bad.push(r);
        let mut r = reg(10_001, 2, 3, 1);
        let mut none = offer(10_001, 1, pb::ResourceType::Ambulance);
        none.quantity = 0;
        r.offers = vec![none];
        bad.push(r);
        for r in bad {
            assert!(matches!(d.register(r.clone(), NOW).await, Err(DirectoryError::Invalid(_))), "{r:?}");
        }
        assert!(d.query(&query_all(), NOW).await.unwrap().is_empty(), "nothing was stored");

        let mut n = note("n1", 10_001);
        n.note.as_mut().unwrap().kind = pb::NoteKind::Unspecified as i32;
        assert!(d.leave_note(n, NOW).await.is_err());
        let mut n = note("n1", 10_001);
        n.note.as_mut().unwrap().urgency = 0;
        assert!(d.leave_note(n, NOW).await.is_err());
        let mut n = note("n1", 10_001);
        n.note.as_mut().unwrap().kind = pb::NoteKind::ReturnResource as i32; // without a lease_id
        assert!(d.leave_note(n, NOW).await.is_err());
        let mut n = note("n1", 10_001);
        n.note.as_mut().unwrap().kind = pb::NoteKind::PendingUpdate as i32; // without the update
        assert!(d.leave_note(n, NOW).await.is_err());
        let mut n = note("n2", 10_001);
        let pending = n.note.as_mut().unwrap();
        pending.kind = pb::NoteKind::PendingUpdate as i32;
        pending.incident_id = 42;
        pending.update = Some(pb::ForwardMessage { message_id: "m1".into(), ..Default::default() });
        assert!(d.leave_note(n, NOW).await.is_ok(), "a full PENDING_UPDATE is stored");

        d.register(reg(10_001, 2, 3, 1), NOW).await.unwrap();
        let itself = pb::ReportSuspectRequest { request_id: "s".into(), reporter: 10_001, target: 10_001, epoch: 0 };
        assert!(matches!(d.report_suspect(&itself, NOW).await, Err(DirectoryError::Invalid(_))));
    }

    #[tokio::test]
    async fn a_late_retry_of_an_acked_note_does_not_bring_it_back() {
        let d = rules();
        d.leave_note(note("n1", 10_001), NOW).await.unwrap();
        let ack = pb::AckNotesRequest { request_id: "a1".into(), client_id: 10_001, note_ids: vec!["n1".into()] };
        d.ack_notes(&ack).await.unwrap();
        // The sender's slow retry of the same note arrives after the ack: a duplicate, not new.
        assert_eq!(d.leave_note(note("n1", 10_001), NOW + 5).await.unwrap(), Outcome::NoteDuplicate);
        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 6).await.unwrap();
        assert!(reply.notes.is_empty());
        // After the note's lifetime the tombstone is gone too.
        d.register(reg(10_001, 2, 3, 100), NOW + 120_000).await.unwrap();
        assert!(d.store.notes_for(10_001).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn tombstones_do_not_count_toward_the_cap() {
        let d = rules();
        for i in 0..20u64 {
            d.leave_note(note(&format!("a{i:02}"), 10_001), NOW + i).await.unwrap();
        }
        let ack = pb::AckNotesRequest {
            request_id: "a".into(),
            client_id: 10_001,
            note_ids: (0..20u64).map(|i| format!("a{i:02}")).collect(),
        };
        d.ack_notes(&ack).await.unwrap();
        for i in 0..20u64 {
            d.leave_note(note(&format!("b{i:02}"), 10_001), NOW + 100 + i).await.unwrap();
        }
        let (reply, _) = d.register(reg(10_001, 2, 3, 100), NOW + 200).await.unwrap();
        assert_eq!(reply.notes.len(), 20, "all 20 new notes kept");
        assert_eq!(reply.notes[0].note_id, "b00");
    }

    #[tokio::test]
    async fn an_expired_entry_registered_again_with_the_same_epoch_starts_fresh() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        d.register(reg(10_002, 2, 3, 100), NOW).await.unwrap();
        let report = pb::ReportSuspectRequest { request_id: "s1".into(), reporter: 10_002, target: 10_001, epoch: 0 };
        d.report_suspect(&report, NOW + 1).await.unwrap();
        // 10_001's entry expires, then the same client (same epoch) registers again.
        let (_, o) = d.register(reg(10_001, 2, 3, 100), NOW + LEASE + 1).await.unwrap();
        assert_eq!(o, Outcome::Created);
        let found = d.query(&query_all(), NOW + LEASE + 1).await.unwrap();
        assert_eq!(ids(&found), vec![10_001]);
        assert!(found[0].suspect.is_none(), "the old suspect flag is gone");
        // An older epoch is still ignored, even against an expired entry.
        d.register(reg(10_003, 2, 3, 200), NOW).await.unwrap();
        let (_, o) = d.register(reg(10_003, 2, 3, 100), NOW + LEASE + 1).await.unwrap();
        assert_eq!(o, Outcome::IgnoredOlder);
    }

    /// The in-memory store, counting full listings (each one is a read per client on SeaweedFS)
    /// and writes.
    #[derive(Default)]
    struct CountingStore {
        inner: MemoryDirectoryStore,
        lists: std::sync::atomic::AtomicUsize,
        puts: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl DirectoryStore for CountingStore {
        async fn get(&self, id: ClientId) -> Result<Option<(pb::Registration, Version)>, DirectoryError> {
            self.inner.get(id).await
        }
        async fn put(&self, reg: pb::Registration, expected: Option<Version>, now_ms: u64) -> Result<bool, DirectoryError> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.put(reg, expected, now_ms).await
        }
        async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
            self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.list().await
        }
        async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError> {
            self.inner.add_note(note).await
        }
        async fn notes_for(&self, id: ClientId) -> Result<Vec<StoredNote>, DirectoryError> {
            self.inner.notes_for(id).await
        }
        async fn ack_note(&self, id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
            self.inner.ack_note(id, note_id).await
        }
        async fn delete_note(&self, id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
            self.inner.delete_note(id, note_id).await
        }
        fn live(&self, id: ClientId) -> Option<Live> {
            self.inner.live(id)
        }
        fn set_live(&self, id: ClientId, live: Live) {
            self.inner.set_live(id, live)
        }
        fn tombstone(&self, id: ClientId, now_ms: u64) -> Option<u64> {
            self.inner.tombstone(id, now_ms)
        }
        async fn remove(&self, id: ClientId, epoch: u64, now_ms: u64) -> Result<(), DirectoryError> {
            self.inner.remove(id, epoch, now_ms).await
        }
    }

    #[tokio::test]
    async fn a_query_for_one_client_reads_only_that_entry() {
        let store = Arc::new(CountingStore::default());
        let d = DirectoryRules::new(store.clone(), DirectoryConfig::default());
        for id in 10_001..10_011 {
            d.register(reg(id, 2, 3, 100), NOW).await.unwrap();
        }
        let mut one = query_all();
        one.client_id = 10_004;
        assert_eq!(ids(&d.query(&one, NOW).await.unwrap()), vec![10_004]);
        // The other filters still apply to that one entry.
        one.zone = Some(pb::Zone { x: 0, y: 0 });
        assert!(d.query(&one, NOW).await.unwrap().is_empty(), "registered in (2,3), not (0,0)");
        assert_eq!(store.lists.load(std::sync::atomic::Ordering::SeqCst), 0, "no full listing");
        // Expired: not returned.
        let mut one = query_all();
        one.client_id = 10_004;
        assert!(d.query(&one, NOW + LEASE).await.unwrap().is_empty());
        // Any client: a full listing, as before.
        d.query(&query_all(), NOW).await.unwrap();
        assert_eq!(store.lists.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn hb(id: ClientId, epoch: u64, seq: u64) -> pb::PresenceHeartbeat {
        pb::PresenceHeartbeat { client_id: id, epoch, seq }
    }

    async fn status(d: &DirectoryRules, h: pb::PresenceHeartbeat, now: u64) -> (pb::PresenceStatus, Outcome) {
        let (reply, outcome) = d.heartbeat(&h, now).await.unwrap();
        (pb::PresenceStatus::try_from(reply.status).unwrap(), outcome)
    }

    #[tokio::test]
    async fn heartbeats_keep_an_entry_live_in_memory_without_writing_to_the_storage() {
        let store = Arc::new(CountingStore::default());
        let d = DirectoryRules::new(store.clone(), DirectoryConfig::default());
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        let writes = store.puts.load(std::sync::atomic::Ordering::SeqCst);
        // A heartbeat every 10 s for a minute: the entry stays live well past the 30 s lease.
        for i in 1..=6u64 {
            let at = NOW + i * 10_000;
            assert_eq!(status(&d, hb(10_001, 100, i), at).await, (pb::PresenceStatus::Ok, Outcome::Alive));
            assert_eq!(ids(&d.query(&query_all(), at).await.unwrap()), vec![10_001]);
        }
        assert_eq!(store.puts.load(std::sync::atomic::Ordering::SeqCst), writes, "nothing written");
        let found = d.query(&query_all(), NOW + 60_000).await.unwrap();
        assert_eq!(found[0].expires_at_ms, NOW + 60_000 + LEASE, "this node's in-memory expiry");
        // The heartbeats stop: 3 missed (30 s) and the entry expires.
        assert!(d.query(&query_all(), NOW + 60_000 + LEASE).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn late_old_and_unknown_heartbeats() {
        let d = rules();
        // No entry at all: register.
        assert_eq!(status(&d, hb(10_001, 100, 1), NOW).await, (pb::PresenceStatus::Unknown, Outcome::Unknown));
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        assert_eq!(status(&d, hb(10_001, 100, 5), NOW + 1).await.0, pb::PresenceStatus::Ok);
        // A late copy (seq not above 5) and an older epoch change nothing.
        let late = status(&d, hb(10_001, 100, 4), NOW + 2).await;
        assert_eq!(late, (pb::PresenceStatus::Ignored, Outcome::HeartbeatIgnored));
        assert_eq!(status(&d, hb(10_001, 99, 9), NOW + 3).await.0, pb::PresenceStatus::Ignored);
        // A newer epoch than stored: this node missed the Register.
        assert_eq!(status(&d, hb(10_001, 101, 1), NOW + 4).await.0, pb::PresenceStatus::Unknown);
        // Expired (no heartbeat for 30 s): unknown, and the client registers again.
        assert_eq!(status(&d, hb(10_001, 100, 6), NOW + 1 + LEASE).await.0, pb::PresenceStatus::Unknown);
        let (_, o) = d.register(reg(10_001, 2, 3, 100), NOW + 2 + LEASE).await.unwrap();
        assert_eq!(o, Outcome::Created, "back, same epoch, fresh entry");
        assert_eq!(status(&d, hb(10_001, 100, 7), NOW + 3 + LEASE).await.0, pb::PresenceStatus::Ok);
    }

    /// The in-memory store with a test hook on the presence view: once armed, the first `live()`
    /// read answers as usual and every later one answers `then` (None = a Deregister or the sweep
    /// removed the view; Some = a Register replaced it with another epoch's). Counts `set_live`.
    #[derive(Default)]
    struct ViewChangesStore {
        inner: MemoryDirectoryStore,
        armed: std::sync::atomic::AtomicBool,
        reads: std::sync::atomic::AtomicUsize,
        then: std::sync::Mutex<Option<Live>>,
        set_lives: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl DirectoryStore for ViewChangesStore {
        async fn get(&self, id: ClientId) -> Result<Option<(pb::Registration, Version)>, DirectoryError> {
            self.inner.get(id).await
        }
        async fn put(&self, reg: pb::Registration, expected: Option<Version>, now_ms: u64) -> Result<bool, DirectoryError> {
            self.inner.put(reg, expected, now_ms).await
        }
        async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
            self.inner.list().await
        }
        async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError> {
            self.inner.add_note(note).await
        }
        async fn notes_for(&self, id: ClientId) -> Result<Vec<StoredNote>, DirectoryError> {
            self.inner.notes_for(id).await
        }
        async fn ack_note(&self, id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
            self.inner.ack_note(id, note_id).await
        }
        async fn delete_note(&self, id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
            self.inner.delete_note(id, note_id).await
        }
        fn live(&self, id: ClientId) -> Option<Live> {
            use std::sync::atomic::Ordering::SeqCst;
            if self.armed.load(SeqCst) && self.reads.fetch_add(1, SeqCst) >= 1 {
                return *self.then.lock().unwrap();
            }
            self.inner.live(id)
        }
        fn set_live(&self, id: ClientId, live: Live) {
            self.set_lives.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.set_live(id, live)
        }
        fn tombstone(&self, id: ClientId, now_ms: u64) -> Option<u64> {
            self.inner.tombstone(id, now_ms)
        }
        async fn remove(&self, id: ClientId, epoch: u64, now_ms: u64) -> Result<(), DirectoryError> {
            self.inner.remove(id, epoch, now_ms).await
        }
    }

    /// P1's review of #54: the view can change between heartbeat()'s expiry() check and its second
    /// read. That used to panic ("a live entry has a presence view"); now it answers UNKNOWN and
    /// writes no view.
    #[tokio::test]
    async fn a_heartbeat_answers_unknown_if_the_view_changes_between_its_two_reads() {
        use std::sync::atomic::Ordering::SeqCst;
        let other_epoch = Live { epoch: 101, seq: 0, until_ms: NOW + LEASE };
        for then in [None, Some(other_epoch)] {
            let store = Arc::new(ViewChangesStore::default());
            let d = DirectoryRules::new(store.clone(), DirectoryConfig::default());
            d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
            *store.then.lock().unwrap() = then;
            store.armed.store(true, SeqCst);
            let set_lives = store.set_lives.load(SeqCst);
            let got = status(&d, hb(10_001, 100, 1), NOW + 1).await;
            assert_eq!(got, (pb::PresenceStatus::Unknown, Outcome::Unknown), "view then {then:?}");
            assert_eq!(store.reads.load(SeqCst), 2, "expiry() and the second read");
            assert_eq!(store.set_lives.load(SeqCst), set_lives, "no view written (view then {then:?})");
        }
    }

    #[tokio::test]
    async fn a_newer_epoch_starts_the_heartbeat_count_again() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        assert_eq!(status(&d, hb(10_001, 100, 50), NOW + 1).await.0, pb::PresenceStatus::Ok);
        d.register(reg(10_001, 2, 3, 200), NOW + 2).await.unwrap(); // a restart: seq starts over
        assert_eq!(status(&d, hb(10_001, 200, 1), NOW + 3).await.0, pb::PresenceStatus::Ok);
    }

    #[tokio::test]
    async fn deregister_removes_the_entry_until_a_later_register() {
        let d = rules();
        d.register(reg(10_001, 2, 3, 100), NOW).await.unwrap();
        d.register(reg(10_002, 2, 3, 100), NOW).await.unwrap();
        let bye = |epoch| pb::DeregisterRequest { request_id: format!("bye-{epoch}"), client_id: 10_001, epoch };
        assert_eq!(d.deregister(&bye(100), NOW + 1).await.unwrap(), Outcome::Deregistered);
        assert_eq!(ids(&d.query(&query_all(), NOW + 1).await.unwrap()), vec![10_002]);
        assert_eq!(d.deregister(&bye(100), NOW + 2).await.unwrap(), Outcome::AlreadyGone, "a retry is harmless");
        assert_eq!(status(&d, hb(10_001, 100, 9), NOW + 3).await.0, pb::PresenceStatus::Unknown);
        // It comes back with a Register (same epoch: fresh), and a late Deregister of an older
        // registration cannot remove a newer one.
        d.register(reg(10_001, 2, 3, 200), NOW + 4).await.unwrap();
        assert_eq!(d.deregister(&bye(100), NOW + 5).await.unwrap(), Outcome::IgnoredOlder);
        assert_eq!(ids(&d.query(&query_all(), NOW + 5).await.unwrap()), vec![10_001, 10_002]);
        // Unknown client, bad request.
        let ghost = pb::DeregisterRequest { request_id: "x".into(), client_id: 10_077, epoch: 1 };
        assert_eq!(d.deregister(&ghost, NOW).await.unwrap(), Outcome::AlreadyGone);
        let bad = pb::DeregisterRequest { request_id: String::new(), client_id: 10_001, epoch: 1 };
        assert!(matches!(d.deregister(&bad, NOW).await, Err(DirectoryError::Invalid(_))));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_registers_end_with_the_highest_epoch() {
        // The same client's registers arriving at once, in any order: the highest epoch must win.
        let d = Arc::new(rules());
        let mut tasks = tokio::task::JoinSet::new();
        for epoch in [5u64, 9, 1, 7, 3, 8, 2, 6, 4] {
            let d = d.clone();
            tasks.spawn(async move { d.register(reg(10_001, (epoch % 5) as u32, 0, epoch), NOW).await });
        }
        while let Some(r) = tasks.join_next().await {
            r.unwrap().unwrap();
        }
        let found = d.query(&query_all(), NOW).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].epoch, 9);
        assert_eq!(found[0].zone, Some(pb::Zone { x: 4, y: 0 }));
    }
}
