//! Lease log (P2's `leases` file, docs/p6-phase2-log-format.md): one CSV row per owner decision,
//! written by `owner::TempOwner`, so every program that lends resources (the `peer` program and
//! the simulator) logs the same way. Nothing reads it back while running; it is the evidence for
//! the conflict count (`phase2`) and the no-double-hold audit (`scripts/lab/lease_audit.py`).
//!
//! Columns (the agreed eleven first, then four added for the audit and the replication check;
//! readers find columns by name):
//!
//! `run_id,owner,resource_id,lease_id,holder,version,event,conflict_type,urgency,message_id,wall_ts_us,units,capacity,owner_ms,ends_at_ms,current_version,update_id`
//!
//! | column | meaning |
//! |---|---|
//! | `holder` | the client the lease is for (or that asked, for a refusal) |
//! | `version` | the lease's version after this event; on `STALE` the version the caller sent |
//! | `event` | `GRANTED`, `REFUSED_BUSY`, `REFUSED_UNKNOWN`, `RENEWED`, `RELEASED`, `EXPIRED`, `REVOKED`, `STALE` |
//! | `conflict_type` | only on `STALE`: `stale_renew` / `stale_release` (an older version than the owner's), `ended_renew` / `ended_release` (the right version, but the lease had already ended on the owner's clock), `unknown_lease` (a lease this owner never granted, e.g. before its restart) |
//! | `urgency` | the request's urgency (`GRANTED` and `REFUSED_*` only) |
//! | `message_id` | the call's message_id (empty for `EXPIRED`, `REVOKED`) |
//! | `units`, `capacity` | units this lease holds; units the owner offers of this resource |
//! | `owner_ms` | the owner's clock when it decided (ms; its start wall time plus its own elapsed time) |
//! | `ends_at_ms` | the owner's clock when the lease runs out (live leases; the same clock as `owner_ms`) |
//! | `current_version` | on `STALE`: the owner's version of the lease (empty if it has none) |
//! | `update_id` | the `request_id` of the AssignmentUpdate this event sent to the 3 nodes: the nodes log it in `directory-node<N>.csv` (`call = assignment_update`), so a script can tell how many nodes have each report without comparing clocks |
//!
//! `owner_ms` and `ends_at_ms` come from one owner's clock only, so the audit compares a lease
//! only with the other leases of the same owner, never across machines.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Write to disk after this many rows, or this long after the last write (as the peer-call log).
const FLUSH_EVERY_ROWS: usize = 100;
const FLUSH_EVERY: Duration = Duration::from_secs(1);

pub const HEADER: &str = "run_id,owner,resource_id,lease_id,holder,version,event,conflict_type,urgency,message_id,wall_ts_us,units,capacity,owner_ms,ends_at_ms,current_version,update_id";

/// One row; see the module comment for the columns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeaseRow {
    pub owner: u32,
    pub resource_id: u64,
    pub lease_id: String,
    pub holder: u32,
    pub version: u64,
    pub event: &'static str,
    pub conflict_type: &'static str,
    pub urgency: Option<u32>,
    pub message_id: String,
    pub units: u32,
    pub capacity: u32,
    pub owner_ms: u64,
    pub ends_at_ms: Option<u64>,
    pub current_version: Option<u64>,
    pub update_id: String,
}

struct Writer {
    out: BufWriter<File>,
    unflushed: usize,
    last_flush: Instant,
}

/// Shared by every logical client of one process (the `owner` column tells them apart).
pub struct LeaseLog {
    run_id: String,
    out: Mutex<Option<Writer>>,
    /// Rows kept in memory too when enabled (tests).
    memory: Mutex<Option<Vec<LeaseRow>>>,
}

impl LeaseLog {
    /// Appends to `path`, writing the header first if the file is new or empty.
    pub fn open(path: impl AsRef<Path>, run_id: &str) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let empty = file.metadata()?.len() == 0;
        let mut out = BufWriter::new(file);
        if empty {
            writeln!(out, "{HEADER}")?;
            out.flush()?;
        }
        Ok(LeaseLog {
            run_id: run_id.to_string(),
            out: Mutex::new(Some(Writer { out, unflushed: 0, last_flush: Instant::now() })),
            memory: Mutex::new(None),
        })
    }

    /// No file; keeps rows in memory (tests).
    pub fn in_memory() -> Self {
        LeaseLog { run_id: String::new(), out: Mutex::new(None), memory: Mutex::new(Some(Vec::new())) }
    }

    pub fn record(&self, row: LeaseRow) {
        if let Some(w) = self.out.lock().unwrap().as_mut() {
            let wall_us = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0);
            let opt = |v: Option<u64>| v.map(|x| x.to_string()).unwrap_or_default();
            let line = format!(
                "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                clean(&self.run_id),
                row.owner,
                row.resource_id,
                clean(&row.lease_id),
                row.holder,
                row.version,
                row.event,
                row.conflict_type,
                row.urgency.map(|u| u.to_string()).unwrap_or_default(),
                clean(&row.message_id),
                wall_us,
                row.units,
                row.capacity,
                row.owner_ms,
                opt(row.ends_at_ms),
                opt(row.current_version),
                clean(&row.update_id),
            );
            // A full disk must not stop the owner; the rows are lost, the decisions are not.
            let _ = writeln!(w.out, "{line}");
            w.unflushed += 1;
            if w.unflushed >= FLUSH_EVERY_ROWS || w.last_flush.elapsed() >= FLUSH_EVERY {
                let _ = w.out.flush();
                w.unflushed = 0;
                w.last_flush = Instant::now();
            }
        }
        if let Some(rows) = self.memory.lock().unwrap().as_mut() {
            rows.push(row);
        }
    }

    /// Writes any rows still waiting to disk (call at the end of a run; dropping does it too).
    pub fn flush(&self) {
        if let Some(w) = self.out.lock().unwrap().as_mut() {
            let _ = w.out.flush();
            w.unflushed = 0;
            w.last_flush = Instant::now();
        }
    }

    /// The rows kept in memory (`in_memory` only).
    pub fn rows(&self) -> Vec<LeaseRow> {
        self.memory.lock().unwrap().clone().unwrap_or_default()
    }
}

impl Drop for LeaseLog {
    fn drop(&mut self) {
        self.flush();
    }
}

/// IDs never hold commas or newlines, but a field must never break the row.
fn clean(s: &str) -> String {
    s.replace([',', '\n', '\r'], " ")
}
