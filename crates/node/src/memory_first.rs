//! P4, decisions D-17 to D-19: the memory-first directory (Contract decision 6).
//!
//! Every node keeps the whole directory in memory: one entry per client (its registration, a
//! version for P1's version-checked swaps, and this node's own presence view: expiry and last
//! heartbeat seq), plus a tombstone per recently deregistered client. P1's `DirectoryRules` run
//! on top of it unchanged in shape: they read and swap here, and Query answers from here.
//! The storage (SeaweedFS) is only the backup:
//!
//! * every change is queued and written to the storage in the background, **moving forward
//!   only** (a stored record is replaced only by a higher (epoch, suspect flag)); a Register
//!   never waits on the storage. With the storage down, the queue keeps one pending write per
//!   client and retries every second until it answers;
//! * a deregistered or swept entry is deleted from the storage only if the stored copy is not
//!   newer than the epoch being removed;
//! * at start the node loads the storage (each entry gets one lease from the reload), then syncs
//!   with a peer (`directory_sync.rs`). Until then every directory call answers Unavailable.
//!
//! Without a backup (`backend = "memory"`) the same code runs, minus the storage.
//!
//! The 256 bucket hashes for anti-entropy (D-19) are kept here and updated on every change:
//! bucket = client_id mod 256, an item's hash covers (client_id, epoch, suspect flag, tombstone),
//! a bucket's hash is the XOR of its items. Expired entries leave the hashes when the sweep
//! removes them (every `directory_sweep_ms`, 1 s by default).
//!
//! Notes are memory-first too (Dec 1): kept here, backed up the same way, reloaded at start,
//! but not synced between nodes.
//!
//! Rules for client code: docs/p4-directory.md, "Presence rules (read this if you write client
//! code)".

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{ClientId, pb};
use futures_util::stream::{self, StreamExt};
use tokio::sync::Notify;

use crate::directory::{DEFAULT_TOMBSTONE_MS, DirectoryError, DirectoryStore, Live, StoredNote, Version};
use crate::s3_directory::S3DirectoryStore;

/// D-19: client_id mod 256.
pub const BUCKETS: usize = 256;

/// How many storage writes the backup queue runs at once.
const BACKUP_IN_FLIGHT: usize = 16;

/// The store's times (config: `[directory].registration_lease_ms`, `[shared_state]
/// directory_tombstone_ms`).
#[derive(Debug, Clone, Copy)]
pub struct Times {
    pub lease_ms: u64,
    pub tombstone_ms: u64,
}

impl Default for Times {
    fn default() -> Self {
        Times { lease_ms: 30_000, tombstone_ms: DEFAULT_TOMBSTONE_MS }
    }
}

/// Order of two items for the same client (D-19): the higher epoch wins; at the same epoch a
/// tombstone beats a suspect flag, which beats a plain entry.
pub type Rank = (u64, u8);

pub fn entry_rank(reg: &pb::Registration) -> Rank {
    (reg.epoch, u8::from(reg.suspect.is_some()))
}

pub fn tomb_rank(epoch: u64) -> Rank {
    (epoch, 2)
}

/// D-19: an item's hash. FNV-1a 64 over the fixed-width fields, then the splitmix64 finaliser,
/// so it is the same on every machine and build.
pub fn item_hash(client_id: ClientId, epoch: u64, suspect: bool, tombstone: bool) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |b: u8| {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    };
    client_id.to_le_bytes().into_iter().for_each(&mut eat);
    epoch.to_le_bytes().into_iter().for_each(&mut eat);
    eat(u8::from(suspect));
    eat(u8::from(tombstone));
    let mut z = h.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

pub fn bucket_of(client_id: ClientId) -> usize {
    client_id as usize % BUCKETS
}

/// One digest for all 256 buckets (for the lab's "do all 3 copies agree" check).
pub fn combine(buckets: &[u64]) -> u64 {
    buckets
        .iter()
        .enumerate()
        .fold(0u64, |acc, (i, b)| acc ^ item_hash(i as ClientId, *b, false, false))
}

struct Entry {
    reg: pb::Registration,
    version: u64,
    live: Option<Live>,
}

#[derive(Clone, Copy)]
struct Tomb {
    epoch: u64,
    until_ms: u64,
}

/// What the sync exchanges per client (D-19): the client's item and its rank.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Summary {
    pub client_id: ClientId,
    pub epoch: u64,
    pub suspect: bool,
    pub tombstone: bool,
}

impl Summary {
    pub fn rank(&self) -> Rank {
        if self.tombstone { tomb_rank(self.epoch) } else { (self.epoch, u8::from(self.suspect)) }
    }
}

/// A full item for the sync: an entry with its remaining lease, or a tombstone with its
/// remaining time. Remaining times are durations (D-19a): the receiver adds its own clock.
#[derive(Debug, Clone, PartialEq)]
pub enum SyncItem {
    Entry { reg: pb::Registration, remaining_ms: u64 },
    Tomb { client_id: ClientId, epoch: u64, remaining_ms: u64 },
}

struct Table {
    entries: HashMap<ClientId, Entry>,
    tombs: HashMap<ClientId, Tomb>,
    buckets: Vec<u64>,
    next_version: u64,
    notes: HashMap<ClientId, HashMap<String, StoredNote>>,
}

impl Default for Table {
    fn default() -> Self {
        Table {
            entries: HashMap::new(),
            tombs: HashMap::new(),
            buckets: vec![0; BUCKETS],
            next_version: 0,
            notes: HashMap::new(),
        }
    }
}

impl Table {
    fn flip(&mut self, client_id: ClientId, h: u64) {
        self.buckets[bucket_of(client_id)] ^= h;
    }

    fn entry_hash(reg: &pb::Registration) -> u64 {
        item_hash(reg.client_id, reg.epoch, reg.suspect.is_some(), false)
    }

    /// Inserts or replaces the entry (and drops a tombstone: callers only do this with a higher
    /// rank). Keeps the hashes in step.
    fn set_entry(&mut self, reg: pb::Registration, live: Option<Live>) {
        let id = reg.client_id;
        if let Some(old) = self.entries.remove(&id) {
            self.flip(id, Self::entry_hash(&old.reg));
        }
        if let Some(t) = self.tombs.remove(&id) {
            self.flip(id, item_hash(id, t.epoch, false, true));
        }
        self.flip(id, Self::entry_hash(&reg));
        self.next_version += 1;
        let version = self.next_version;
        self.entries.insert(id, Entry { reg, version, live });
    }

    fn drop_entry(&mut self, client_id: ClientId) -> Option<Entry> {
        let e = self.entries.remove(&client_id)?;
        self.flip(client_id, Self::entry_hash(&e.reg));
        Some(e)
    }

    /// Sets a tombstone (removing an entry that is not newer). Keeps the higher tombstone.
    fn set_tomb(&mut self, client_id: ClientId, epoch: u64, until_ms: u64) {
        if let Some(e) = self.entries.get(&client_id) {
            if e.reg.epoch > epoch {
                return; // a newer registration: the tombstone is about an older one
            }
        }
        self.drop_entry(client_id);
        if let Some(t) = self.tombs.get(&client_id).copied() {
            if t.epoch > epoch {
                return;
            }
            self.flip(client_id, item_hash(client_id, t.epoch, false, true));
        }
        self.flip(client_id, item_hash(client_id, epoch, false, true));
        self.tombs.insert(client_id, Tomb { epoch, until_ms });
    }

    fn drop_tomb(&mut self, client_id: ClientId) {
        if let Some(t) = self.tombs.remove(&client_id) {
            self.flip(client_id, item_hash(client_id, t.epoch, false, true));
        }
    }

    fn rank_of(&self, client_id: ClientId) -> Option<Rank> {
        if let Some(e) = self.entries.get(&client_id) {
            return Some(entry_rank(&e.reg));
        }
        self.tombs.get(&client_id).map(|t| tomb_rank(t.epoch))
    }
}

/// One pending storage write per client (the newest wins).
#[derive(Debug, Clone)]
enum Op {
    Put(pb::Registration),
    Delete(u64), // delete the stored copy if its epoch is at most this
}

/// One pending note write per (recipient, note_id).
#[derive(Debug, Clone)]
enum NoteOp {
    Add(pb::Note),
    /// Left and acked before the Add reached the storage: write the note already acked, so the
    /// storage keeps a "handled" record (a late LeaveNote retry after a restart is a duplicate).
    AddAcked(pb::Note),
    Ack,
    Delete,
}

impl NoteOp {
    /// `newer` arriving while `older` is still queued (or failed and goes back in the queue).
    /// Moving forward only: absent -> note -> acked -> deleted. An Add never replaces an Ack or a
    /// Delete, and an Ack on a queued Add keeps the note (as acked) instead of dropping it.
    fn merge(older: Option<NoteOp>, newer: NoteOp) -> NoteOp {
        match (older, newer) {
            (Some(old @ (NoteOp::Ack | NoteOp::AddAcked(_) | NoteOp::Delete)), NoteOp::Add(_)) => old,
            (Some(NoteOp::Add(n) | NoteOp::AddAcked(n)), NoteOp::Ack) => NoteOp::AddAcked(n),
            (_, newer) => newer,
        }
    }
}

/// Counters for the logs and tests.
#[derive(Default)]
pub struct Counters {
    pub backup_writes: AtomicU64,
    pub backup_failures: AtomicU64,
    pub swept: AtomicU64,
}

pub struct MemoryFirstStore {
    t: Mutex<Table>,
    times: Times,
    backup: Option<Arc<S3DirectoryStore>>,
    queue: Mutex<HashMap<ClientId, Op>>,
    note_queue: Mutex<HashMap<(ClientId, String), NoteOp>>,
    wake: Notify,
    ready: AtomicBool,
    /// Storage writes taken off the queues and not finished yet.
    in_flight: AtomicU64,
    pub counters: Counters,
}

impl Default for MemoryFirstStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryFirstStore {
    /// No backup, default times, ready at once: the in-memory stand-in (tests, P1's rules tests).
    pub fn new() -> Self {
        let s = Self::unready(None, Times::default());
        s.ready.store(true, Ordering::Release);
        s
    }

    /// The node's store: not ready until the rebuild (`load_backup` + a peer sync) is done.
    pub fn unready(backup: Option<Arc<S3DirectoryStore>>, times: Times) -> Self {
        MemoryFirstStore {
            t: Mutex::new(Table::default()),
            times,
            backup,
            queue: Mutex::new(HashMap::new()),
            note_queue: Mutex::new(HashMap::new()),
            wake: Notify::new(),
            ready: AtomicBool::new(false),
            in_flight: AtomicU64::new(0),
            counters: Counters::default(),
        }
    }

    pub fn set_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// #97 (planner offers): the registrations live on THIS node at `now_ms` and not suspected,
    /// sorted by client_id. Live = this node's own presence view for the stored epoch, until
    /// after `now_ms` (as `DirectoryRules::expiry`); never the stored `expires_at_ms` (another
    /// machine's clock). Read under one lock, so the epoch match cannot race. Empty while not ready.
    pub fn live_unsuspected(&self, now_ms: u64) -> Vec<pb::Registration> {
        if !self.is_ready() {
            return Vec::new();
        }
        let t = self.t.lock().unwrap();
        let mut out: Vec<pb::Registration> = t
            .entries
            .values()
            .filter(|e| e.reg.suspect.is_none())
            .filter(|e| e.live.is_some_and(|l| l.epoch == e.reg.epoch && l.until_ms > now_ms))
            .map(|e| e.reg.clone())
            .collect();
        out.sort_by_key(|r| r.client_id);
        out
    }

    #[allow(dead_code)] // tests and logs
    pub fn has_backup(&self) -> bool {
        self.backup.is_some()
    }

    fn check_ready(&self) -> Result<(), DirectoryError> {
        if self.is_ready() {
            Ok(())
        } else {
            Err(DirectoryError::Unavailable("directory: this node is still rebuilding its copy".into()))
        }
    }

    fn enqueue(&self, client_id: ClientId, op: Op) {
        if self.backup.is_some() {
            self.queue.lock().unwrap().insert(client_id, op);
            self.wake.notify_one();
        }
    }

    fn enqueue_note(&self, to: ClientId, note_id: &str, op: NoteOp) {
        if self.backup.is_some() {
            let mut q = self.note_queue.lock().unwrap();
            let key = (to, note_id.to_string());
            let merged = NoteOp::merge(q.remove(&key), op);
            q.insert(key, merged);
            self.wake.notify_one();
        }
    }

    /// Pending storage writes (directory + notes, queued or in flight), for tests and the logs.
    #[allow(dead_code)] // tests and logs
    pub fn pending_backup(&self) -> usize {
        // Lock order as in the backup loop, so a batch is counted once (queued or in flight).
        let q = self.queue.lock().unwrap();
        let nq = self.note_queue.lock().unwrap();
        q.len() + nq.len() + self.in_flight.load(Ordering::SeqCst) as usize
    }

    // ---- start-up -------------------------------------------------------------------------------

    /// D-19: loads the storage copy; every entry gets one lease from now (the reload). Notes too.
    /// Returns (registrations, notes) loaded. Without a backup: (0, 0).
    pub async fn load_backup(&self, now_ms: u64) -> Result<(usize, usize), DirectoryError> {
        let Some(b) = &self.backup else { return Ok((0, 0)) };
        let regs = b.list().await?;
        let notes = b.all_notes().await?;
        let mut t = self.t.lock().unwrap();
        let (mut n_regs, mut n_notes) = (0, 0);
        for reg in regs {
            let id = reg.client_id;
            if t.rank_of(id).is_some_and(|r| r >= entry_rank(&reg)) {
                continue; // something at least as new arrived meanwhile
            }
            let live = Live { epoch: reg.epoch, seq: 0, until_ms: now_ms + self.times.lease_ms };
            t.set_entry(reg, Some(live));
            n_regs += 1;
        }
        for (to, note) in notes {
            let mine = t.notes.entry(to).or_default();
            if !mine.contains_key(&note.note.note_id) {
                mine.insert(note.note.note_id.clone(), note);
                n_notes += 1;
            }
        }
        Ok((n_regs, n_notes))
    }

    /// Background tasks: the backup queue (if there is a backup) and the sweep.
    pub fn spawn_background(self: &Arc<Self>, sweep_every: Duration) {
        if self.backup.is_some() {
            let me = self.clone();
            tokio::spawn(async move { me.backup_loop().await });
        }
        let me = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(sweep_every);
            tick.tick().await; // the first tick is immediate: nothing can have expired yet
            loop {
                tick.tick().await;
                let n = me.sweep(crate::directory_service::now_ms());
                if n > 0 {
                    tracing::debug!(removed = n, "directory sweep");
                }
            }
        });
    }

    // ---- sweep (D-18) ---------------------------------------------------------------------------

    /// Removes entries expired on this node (and deletes their storage copy if it is not newer),
    /// and tombstones past their time. Returns the number of entries removed.
    pub fn sweep(&self, now_ms: u64) -> usize {
        let mut dead = Vec::new();
        {
            let mut t = self.t.lock().unwrap();
            let expired: Vec<(ClientId, u64)> = t
                .entries
                .values()
                .filter(|e| e.live.is_none_or(|l| l.epoch != e.reg.epoch || l.until_ms <= now_ms))
                .map(|e| (e.reg.client_id, e.reg.epoch))
                .collect();
            for (id, epoch) in expired {
                t.drop_entry(id);
                dead.push((id, epoch));
            }
            let old_tombs: Vec<ClientId> =
                t.tombs.iter().filter(|(_, tb)| tb.until_ms <= now_ms).map(|(id, _)| *id).collect();
            for id in old_tombs {
                t.drop_tomb(id);
            }
        }
        for &(id, epoch) in &dead {
            self.enqueue(id, Op::Delete(epoch));
        }
        self.counters.swept.fetch_add(dead.len() as u64, Ordering::Relaxed);
        dead.len()
    }

    // ---- backup queue (D-17) --------------------------------------------------------------------

    async fn backup_loop(self: Arc<Self>) {
        let b = self.backup.clone().expect("only started with a backup");
        loop {
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            let (ops, note_ops) = {
                let mut q = self.queue.lock().unwrap();
                let mut nq = self.note_queue.lock().unwrap();
                let ops: Vec<(ClientId, Op)> = q.drain().collect();
                let note_ops: Vec<((ClientId, String), NoteOp)> = nq.drain().collect();
                self.in_flight.store((ops.len() + note_ops.len()) as u64, Ordering::SeqCst);
                (ops, note_ops)
            };
            if ops.is_empty() && note_ops.is_empty() {
                continue;
            }
            let failed_regs: Vec<(ClientId, Op)> = stream::iter(ops)
                .map(|(id, op)| {
                    let b = b.clone();
                    async move {
                        let r = match &op {
                            Op::Put(reg) => b.put_if_newer(reg.clone(), crate::directory_service::now_ms()).await,
                            Op::Delete(epoch) => b.delete_if_not_newer(id, *epoch).await,
                        };
                        r.err().map(|_| (id, op))
                    }
                })
                .buffer_unordered(BACKUP_IN_FLIGHT)
                .filter_map(|x| async move { x })
                .collect()
                .await;
            let failed_notes: Vec<((ClientId, String), NoteOp)> = stream::iter(note_ops)
                .map(|(key, op)| {
                    let b = b.clone();
                    async move {
                        let r = match &op {
                            NoteOp::Add(n) => b.add_note(n.clone()).await.map(|_| ()),
                            NoteOp::AddAcked(n) => b.add_note_acked(n.clone()).await,
                            NoteOp::Ack => b.ack_note(key.0, &key.1).await,
                            NoteOp::Delete => b.delete_note(key.0, &key.1).await,
                        };
                        r.err().map(|_| (key, op))
                    }
                })
                .buffer_unordered(BACKUP_IN_FLIGHT)
                .filter_map(|x| async move { x })
                .collect()
                .await;
            let n_failed = failed_regs.len() + failed_notes.len();
            {
                let mut q = self.queue.lock().unwrap();
                let mut nq = self.note_queue.lock().unwrap();
                for (id, op) in failed_regs {
                    q.entry(id).or_insert(op); // a newer op queued meanwhile wins
                }
                for (key, op) in failed_notes {
                    // The failed op is older than anything queued for the note meanwhile.
                    let merged = match nq.remove(&key) {
                        Some(newer) => NoteOp::merge(Some(op), newer),
                        None => op,
                    };
                    nq.insert(key, merged);
                }
                self.in_flight.store(0, Ordering::SeqCst);
            }
            if n_failed > 0 {
                self.counters.backup_failures.fetch_add(n_failed as u64, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_secs(1)).await; // storage down: retry in 1 s
            } else {
                self.counters.backup_writes.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    // ---- sync API (D-19) ------------------------------------------------------------------------

    /// The 256 bucket hashes, the entry count and the tombstone count.
    pub fn digest(&self) -> (Vec<u64>, usize, usize) {
        let t = self.t.lock().unwrap();
        (t.buckets.clone(), t.entries.len(), t.tombs.len())
    }

    /// Buckets whose hash differs from `theirs` (256 values).
    pub fn differing(&self, theirs: &[u64]) -> Vec<u32> {
        let t = self.t.lock().unwrap();
        (0..BUCKETS)
            .filter(|&i| theirs.get(i).copied().unwrap_or(0) != t.buckets[i])
            .map(|i| i as u32)
            .collect()
    }

    /// Every item in these buckets.
    pub fn summaries(&self, buckets: &[u32]) -> Vec<Summary> {
        let want: HashSet<usize> = buckets.iter().map(|b| *b as usize).collect();
        let t = self.t.lock().unwrap();
        let mut out: Vec<Summary> = t
            .entries
            .values()
            .filter(|e| want.contains(&bucket_of(e.reg.client_id)))
            .map(|e| Summary {
                client_id: e.reg.client_id,
                epoch: e.reg.epoch,
                suspect: e.reg.suspect.is_some(),
                tombstone: false,
            })
            .chain(t.tombs.iter().filter(|(id, _)| want.contains(&bucket_of(**id))).map(|(id, tb)| Summary {
                client_id: *id,
                epoch: tb.epoch,
                suspect: false,
                tombstone: true,
            }))
            .collect();
        out.sort_by_key(|s| s.client_id);
        out
    }

    /// The full items for these clients, never an expired one (D-19a).
    pub fn export(&self, ids: &[ClientId], now_ms: u64) -> Vec<SyncItem> {
        let t = self.t.lock().unwrap();
        let mut out = Vec::new();
        for id in ids {
            if let Some(e) = t.entries.get(id) {
                let until = e.live.filter(|l| l.epoch == e.reg.epoch).map_or(0, |l| l.until_ms);
                if until > now_ms {
                    out.push(SyncItem::Entry { reg: e.reg.clone(), remaining_ms: until - now_ms });
                }
            } else if let Some(tb) = t.tombs.get(id) {
                if tb.until_ms > now_ms {
                    out.push(SyncItem::Tomb { client_id: *id, epoch: tb.epoch, remaining_ms: tb.until_ms - now_ms });
                }
            }
        }
        out
    }

    /// Applies items from a peer, keeping the higher one per client (D-19). A received entry is
    /// live until this node's clock + its remaining lease; its heartbeat seq starts at 0. Returns
    /// how many were taken.
    pub fn apply(&self, items: Vec<SyncItem>, now_ms: u64) -> usize {
        let mut taken = 0;
        let mut ops = Vec::new();
        {
            let mut t = self.t.lock().unwrap();
            for item in items {
                match item {
                    SyncItem::Entry { reg, remaining_ms } => {
                        if remaining_ms == 0 || t.rank_of(reg.client_id).is_some_and(|r| r >= entry_rank(&reg)) {
                            continue;
                        }
                        let live = Live { epoch: reg.epoch, seq: 0, until_ms: now_ms + remaining_ms };
                        ops.push((reg.client_id, Op::Put(reg.clone())));
                        t.set_entry(reg, Some(live));
                        taken += 1;
                    }
                    SyncItem::Tomb { client_id, epoch, remaining_ms } => {
                        if remaining_ms == 0 || t.rank_of(client_id).is_some_and(|r| r >= tomb_rank(epoch)) {
                            continue;
                        }
                        t.set_tomb(client_id, epoch, now_ms + remaining_ms);
                        ops.push((client_id, Op::Delete(epoch)));
                        taken += 1;
                    }
                }
            }
        }
        for (id, op) in ops {
            self.enqueue(id, op);
        }
        taken
    }
}

#[async_trait]
impl DirectoryStore for MemoryFirstStore {
    async fn get(&self, client_id: ClientId) -> Result<Option<(pb::Registration, Version)>, DirectoryError> {
        self.check_ready()?;
        let t = self.t.lock().unwrap();
        Ok(t.entries.get(&client_id).map(|e| (e.reg.clone(), e.version.to_string())))
    }

    // NOTE(P4 -> P1): DirectoryStore::put now takes now_ms (the caller's receipt time); a new
    // epoch's in-memory expiry on this node is counted from it.
    async fn put(&self, reg: pb::Registration, expected: Option<Version>, now_ms: u64) -> Result<bool, DirectoryError> {
        self.check_ready()?;
        {
            let mut t = self.t.lock().unwrap();
            let current = t.entries.get(&reg.client_id).map(|e| e.version.to_string());
            if current != expected {
                return Ok(false); // someone wrote in between: the caller reads again
            }
            let live = match t.entries.get(&reg.client_id).and_then(|e| e.live) {
                Some(l) if l.epoch == reg.epoch => Some(l),
                _ => Some(Live { epoch: reg.epoch, seq: 0, until_ms: now_ms + self.times.lease_ms }),
            };
            t.set_entry(reg.clone(), live);
        }
        self.enqueue(reg.client_id, Op::Put(reg)); // D-17: backup in the background
        Ok(true)
    }

    async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.check_ready()?;
        let t = self.t.lock().unwrap();
        let mut out: Vec<pb::Registration> = t.entries.values().map(|e| e.reg.clone()).collect();
        out.sort_by_key(|r| r.client_id);
        Ok(out)
    }

    async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError> {
        self.check_ready()?;
        let (to, id) = (note.to, note.note_id.clone());
        {
            let mut t = self.t.lock().unwrap();
            let mine = t.notes.entry(to).or_default();
            if mine.contains_key(&id) {
                return Ok(false);
            }
            mine.insert(id.clone(), StoredNote { note: note.clone(), acked: false });
        }
        self.enqueue_note(to, &id, NoteOp::Add(note));
        Ok(true)
    }

    async fn notes_for(&self, client_id: ClientId) -> Result<Vec<StoredNote>, DirectoryError> {
        self.check_ready()?;
        let t = self.t.lock().unwrap();
        Ok(t.notes.get(&client_id).map(|m| m.values().cloned().collect()).unwrap_or_default())
    }

    async fn ack_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        self.check_ready()?;
        let found = {
            let mut t = self.t.lock().unwrap();
            match t.notes.get_mut(&client_id).and_then(|m| m.get_mut(note_id)) {
                Some(n) => {
                    n.acked = true;
                    true
                }
                None => false,
            }
        };
        if found {
            self.enqueue_note(client_id, note_id, NoteOp::Ack);
        }
        Ok(())
    }

    async fn delete_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        self.check_ready()?;
        if let Some(mine) = self.t.lock().unwrap().notes.get_mut(&client_id) {
            mine.remove(note_id);
        }
        self.enqueue_note(client_id, note_id, NoteOp::Delete);
        Ok(())
    }

    fn live(&self, client_id: ClientId) -> Option<Live> {
        self.t.lock().unwrap().entries.get(&client_id).and_then(|e| e.live)
    }

    // NOTE(P4 -> P1): presence rule for the Contract: each node sets expiry = its own receipt time
    // + 30 s, and heartbeats only move it in memory; they are never stored. There is no fallback to
    // the stored expires_at_ms.
    fn set_live(&self, client_id: ClientId, live: Live) {
        if let Some(e) = self.t.lock().unwrap().entries.get_mut(&client_id) {
            // Only a view for the stored epoch: a late call from a Register that a newer one has
            // replaced in the meantime must not overwrite it. Not in the hash: expiry is each
            // node's own.
            if e.reg.epoch == live.epoch {
                e.live = Some(live);
            }
        }
    }

    fn tombstone(&self, client_id: ClientId, now_ms: u64) -> Option<u64> {
        let t = self.t.lock().unwrap();
        t.tombs.get(&client_id).filter(|tb| tb.until_ms > now_ms).map(|tb| tb.epoch)
    }

    // NOTE(P4 -> P1): rule for the Contract: Deregister(epoch) removes the entry only if epoch >= the
    // stored one, and leaves a 60 s tombstone; a Register at an epoch <= the tombstone's gets STALE
    // (with stored_epoch). This replaces the soft delete.
    async fn remove(&self, client_id: ClientId, epoch: u64, now_ms: u64) -> Result<(), DirectoryError> {
        self.check_ready()?;
        {
            let mut t = self.t.lock().unwrap();
            if t.entries.get(&client_id).is_some_and(|e| e.reg.epoch > epoch) {
                return Ok(()); // a newer registration: nothing to remove
            }
            t.set_tomb(client_id, epoch, now_ms + self.times.tombstone_ms);
        }
        self.enqueue(client_id, Op::Delete(epoch)); // D-18: only if the stored copy is not newer
        Ok(())
    }
}

#[cfg(test)]
#[path = "memory_first_tests.rs"]
mod tests;
