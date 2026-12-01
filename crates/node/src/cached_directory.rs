//! P4, decision D-16: serve the directory's Query from a write-through in-memory cache.
//!
//! [`CachedDirectoryStore`] wraps any [`DirectoryStore`] (in the node: the SeaweedFS one) and
//! implements the same trait, so P1's `DirectoryRules` are unchanged.
//!
//! | Call                          | Goes to                         | Cache                                   |
//! |-------------------------------|---------------------------------|-----------------------------------------|
//! | `get`                         | the store                       | not read, not changed                   |
//! | `put` (version-checked)       | the store                       | won: set to the written record; lost: set to a fresh store read (gone: removed) |
//! | `list` / `list_candidates`    | the cache                       | Unavailable until the first load is done |
//! | notes (add / list / ack / delete) | the store                   | never cached                            |
//!
//! Correctness still comes from the store's conditional writes: every Register and ReportSuspect
//! reads and swaps on the store, never on the cache. The cache only decides what a Query sees.
//!
//! # Lag (the trade-off)
//! A node's cache sees its own writes at once, but a write made through another node only when
//! one of these happens: this node writes the same entry (and loses, then re-reads), or the
//! repair scan runs. The repair scan reads the whole directory from the store every
//! `directory_repair_ms` (default 10 s) and replaces every entry that differs, adds missing ones
//! and removes deleted ones. So a Query can be up to about one repair interval (plus one scan)
//! behind the store. Clients send Register and ReportSuspect to all three nodes, so normally every
//! node writes (or loses and re-reads) and is up to date at once; the lag is for a node that
//! missed the call (muted, restarting, or a call that failed on it).
//!
//! # Write during a scan
//! A scan reads the store over some time. An entry this node wrote after the scan started may be
//! newer than what the scan read, so the scan leaves it alone: every cache change by a write
//! takes a sequence number, and a scan only touches entries last set at or before its start.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{ClientId, pb};

use crate::directory::{DirectoryError, DirectoryStore, StoredNote, Version};

/// One cached registration and the write sequence number that last set it (0 = set by a scan).
struct Entry {
    reg: pb::Registration,
    seq: u64,
}

#[derive(Default)]
struct Cache {
    entries: HashMap<ClientId, Entry>,
    /// Last sequence number given to a write.
    seq: u64,
}

pub struct CachedDirectoryStore {
    store: Arc<dyn DirectoryStore>,
    cache: Mutex<Cache>,
    loaded: AtomicBool,
    /// Entries a scan found different from the store (replaced, added or removed), since start.
    corrections: AtomicU64,
}

impl CachedDirectoryStore {
    /// An empty, not yet loaded cache: Query answers Unavailable until [`Self::load`] succeeds.
    pub fn new(store: Arc<dyn DirectoryStore>) -> Self {
        CachedDirectoryStore {
            store,
            cache: Mutex::new(Cache::default()),
            loaded: AtomicBool::new(false),
            corrections: AtomicU64::new(0),
        }
    }

    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// Total corrections made by repair scans since start (the first load is not counted).
    pub fn corrections(&self) -> u64 {
        self.corrections.load(Ordering::Relaxed)
    }

    /// The first full load. Returns the number of registrations loaded.
    pub async fn load(&self) -> Result<usize, DirectoryError> {
        self.scan_into_cache().await?;
        self.loaded.store(true, Ordering::Release);
        Ok(self.cache.lock().unwrap().entries.len())
    }

    /// One repair pass: makes the cache equal to the store, except entries written meanwhile.
    /// Returns the corrections made in this pass.
    pub async fn repair(&self) -> Result<u64, DirectoryError> {
        let n = self.scan_into_cache().await?;
        self.corrections.fetch_add(n, Ordering::Relaxed);
        Ok(n)
    }

    async fn scan_into_cache(&self) -> Result<u64, DirectoryError> {
        let start = self.cache.lock().unwrap().seq;
        let stored = self.store.list().await?;
        let mut cache = self.cache.lock().unwrap();
        let mut changes = 0u64;
        let mut seen = std::collections::HashSet::with_capacity(stored.len());
        for reg in stored {
            seen.insert(reg.client_id);
            match cache.entries.get(&reg.client_id) {
                Some(e) if e.seq > start => {} // written during the scan: newer than what we read
                Some(e) if e.reg == reg => {}
                _ => {
                    changes += 1;
                    cache.entries.insert(reg.client_id, Entry { reg, seq: 0 });
                }
            }
        }
        let before = cache.entries.len();
        cache.entries.retain(|id, e| e.seq > start || seen.contains(id));
        changes += (before - cache.entries.len()) as u64;
        Ok(changes)
    }

    fn set(&self, reg: pb::Registration) {
        let mut cache = self.cache.lock().unwrap();
        cache.seq += 1;
        let seq = cache.seq;
        cache.entries.insert(reg.client_id, Entry { reg, seq });
    }

    fn remove(&self, client_id: ClientId) {
        let mut cache = self.cache.lock().unwrap();
        cache.seq += 1;
        cache.entries.remove(&client_id);
    }

    fn snapshot(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
        if !self.is_loaded() {
            return Err(DirectoryError::Unavailable("directory cache still loading".into()));
        }
        let cache = self.cache.lock().unwrap();
        let mut out: Vec<pb::Registration> = cache.entries.values().map(|e| e.reg.clone()).collect();
        out.sort_by_key(|r| r.client_id); // the store's scan order
        Ok(out)
    }

    /// Starts the node's cache: the first load (retried every second until the store answers),
    /// then a repair scan every `every`.
    pub fn spawn(self: &Arc<Self>, every: Duration) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match me.load().await {
                    Ok(n) => {
                        tracing::info!(records = n, "directory cache loaded");
                        break;
                    }
                    Err(e) => {
                        tracing::warn!(?e, "directory cache: first load failed, retrying in 1 s");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
            let mut tick = tokio::time::interval(every);
            tick.tick().await; // the first tick is immediate; the load just ran
            loop {
                tick.tick().await;
                match me.repair().await {
                    Ok(0) => {}
                    Ok(n) => tracing::info!(corrections = n, total = me.corrections(), "directory cache repaired"),
                    Err(e) => tracing::debug!(?e, "directory cache: repair scan failed this round"),
                }
            }
        });
    }
}

#[async_trait]
impl DirectoryStore for CachedDirectoryStore {
    async fn get(
        &self,
        client_id: ClientId,
    ) -> Result<Option<(pb::Registration, Version)>, DirectoryError> {
        self.store.get(client_id).await
    }

    async fn put(
        &self,
        reg: pb::Registration,
        expected: Option<Version>,
        now_ms: u64,
    ) -> Result<bool, DirectoryError> {
        let client_id = reg.client_id;
        let won = self.store.put(reg.clone(), expected, now_ms).await?;
        if won {
            self.set(reg);
        } else {
            // Lost: someone else wrote in between. Take what the store holds now.
            match self.store.get(client_id).await {
                Ok(Some((cur, _))) => self.set(cur),
                Ok(None) => self.remove(client_id),
                Err(_) => {} // the store is unreachable: the repair scan fixes it later
            }
        }
        Ok(won)
    }

    async fn list(&self) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.snapshot()
    }

    async fn list_candidates(
        &self,
        _zone: Option<pb::Zone>,
    ) -> Result<Vec<pb::Registration>, DirectoryError> {
        self.snapshot()
    }

    async fn add_note(&self, note: pb::Note) -> Result<bool, DirectoryError> {
        self.store.add_note(note).await
    }

    async fn notes_for(&self, client_id: ClientId) -> Result<Vec<StoredNote>, DirectoryError> {
        self.store.notes_for(client_id).await
    }

    async fn ack_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        self.store.ack_note(client_id, note_id).await
    }

    async fn delete_note(&self, client_id: ClientId, note_id: &str) -> Result<(), DirectoryError> {
        self.store.delete_note(client_id, note_id).await
    }
}

#[cfg(test)]
#[path = "cached_directory_tests.rs"]
mod tests;
