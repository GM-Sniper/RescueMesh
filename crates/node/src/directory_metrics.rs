//! P4: experiment logs for the memory-first directory (D-17..D-19), for P6's measurements only.
//! Nothing in the node reads them back. Same conventions as the other node logs (P6): one file
//! per node under `logs/`, a `run_id` column, `wall_ts_us` = wall clock in microseconds so rows
//! join by time across files, the header written once, columns found by name.
//!
//! NOTE(P4 -> P6): the sync and digest CSVs below are new; every column, and the outcome words of
//! P1's directory log (register `refreshed` is now `retry`; report_suspect has a new
//! `stale_report`), are in docs/p4-directory.md, "Experiment logs (for P6)". Update any parsing
//! that relies on the old words.
//!
//! `logs/directory-sync-node<ID>.csv`, one row per anti-entropy round (D-19):
//!
//!   run_id,node_id,kind,peer,buckets_compared,buckets_differing,pulled,pushed,duration_us,outcome,wall_ts_us
//!
//! | column | meaning |
//! |---|---|
//! | `kind` | `start` (the start-up round) or `periodic` (every `directory_sync_ms`) |
//! | `peer` | the peer synced with; 0 = none (`outcome` says why) |
//! | `buckets_compared` | 256 for a round that got the peer's answer, else 0 |
//! | `buckets_differing` | buckets whose hashes differed |
//! | `pulled` / `pushed` | entries taken from the peer / taken by the peer |
//! | `duration_us` | the round's time |
//! | `outcome` | `ok`, `no_peer` (start: nobody answered in 2 s), or `error:<reason>` |
//!
//! `logs/directory-digest-node<ID>.csv`, one row every 5 s:
//!
//!   run_id,node_id,digest,entries,tombstones,ready,wall_ts_us
//!
//! `digest` is the one value over the 256 bucket hashes (hex): equal on all three nodes = the
//! same copy. Presence-table convergence after a Register = the first digest sample at which all
//! three are equal (see `scripts/directory_metrics.py`).
//!
//! The directory calls themselves (Register, Heartbeat, Deregister, Query, ReportSuspect, notes,
//! and AssignmentUpdate) are in P1's `logs/directory-node<ID>.csv` (`directory_log.rs`).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::NodeId;

use crate::directory_sync::RoundStats;
use crate::memory_first::{MemoryFirstStore, combine};

const SYNC_HEADER: &str =
    "run_id,node_id,kind,peer,buckets_compared,buckets_differing,pulled,pushed,duration_us,outcome,wall_ts_us";
const DIGEST_HEADER: &str = "run_id,node_id,digest,entries,tombstones,ready,wall_ts_us";

fn wall_ts_us() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0)
}

/// One CSV file, appended to; the header only if the file is new or empty.
struct Csv {
    run_id: String,
    node_id: NodeId,
    file: Mutex<File>,
}

impl Csv {
    fn open(path: &Path, header: &str, node_id: NodeId, run_id: &str) -> std::io::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(file, "{header}")?;
        }
        Ok(Csv { run_id: run_id.to_string(), node_id, file: Mutex::new(file) })
    }

    fn row(&self, fields: &str) {
        let line = format!("{},{},{},{}\n", self.run_id, self.node_id, fields, wall_ts_us());
        let _ = self.file.lock().unwrap().write_all(line.as_bytes()); // a log must never stop the node
    }
}

/// `directory-sync-node<ID>.csv`.
pub struct SyncLog(Csv);

impl SyncLog {
    pub fn open(path: impl AsRef<Path>, node_id: NodeId, run_id: &str) -> std::io::Result<Self> {
        Csv::open(path.as_ref(), SYNC_HEADER, node_id, run_id).map(SyncLog)
    }

    /// A round's result. `kind` = "start" or "periodic".
    pub fn round(&self, kind: &str, result: &Result<RoundStats, String>) {
        match result {
            Ok(s) => self.0.row(&format!(
                "{kind},{},{},{},{},{},{},ok",
                s.peer, s.buckets_compared, s.buckets_differing, s.pulled, s.pushed, s.took.as_micros()
            )),
            Err(e) => {
                // One CSV field: no commas or line breaks.
                let why: String = e.chars().map(|c| if c == ',' || c == '\n' || c == '\r' { ' ' } else { c }).take(120).collect();
                let outcome = if why == "no_peer" { "no_peer".to_string() } else { format!("error:{why}") };
                self.0.row(&format!("{kind},0,0,0,0,0,0,{outcome}"))
            }
        }
    }
}

/// `directory-digest-node<ID>.csv`, written by [`spawn_digest_log`].
pub struct DigestLog(Csv);

impl DigestLog {
    pub fn open(path: impl AsRef<Path>, node_id: NodeId, run_id: &str) -> std::io::Result<Self> {
        Csv::open(path.as_ref(), DIGEST_HEADER, node_id, run_id).map(DigestLog)
    }

    pub fn sample(&self, store: &MemoryFirstStore) {
        let (buckets, entries, tombs) = store.digest();
        self.0.row(&format!("{:016x},{entries},{tombs},{}", combine(&buckets), store.is_ready()));
    }
}

/// One digest row every `every` (5 s in the node).
pub fn spawn_digest_log(log: Arc<DigestLog>, store: Arc<MemoryFirstStore>, every: Duration) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        loop {
            tick.tick().await;
            log.sample(&store);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_have_the_header_columns() {
        let dir = std::env::temp_dir().join(format!("dm-{}", wall_ts_us()));
        let sync = SyncLog::open(dir.join("logs/directory-sync-node2.csv"), 2, "r1").unwrap();
        sync.round("periodic", &Ok(RoundStats { peer: 3, buckets_compared: 256, buckets_differing: 4, pulled: 5, pushed: 1, took: Duration::from_micros(1234) }));
        sync.round("start", &Err("no_peer".into()));
        sync.round("periodic", &Err("SyncFetch: no answer, in 2 s".into()));
        let digest = DigestLog::open(dir.join("logs/directory-digest-node2.csv"), 2, "r1").unwrap();
        digest.sample(&MemoryFirstStore::new());
        let s = std::fs::read_to_string(dir.join("logs/directory-sync-node2.csv")).unwrap();
        let lines: Vec<&str> = s.lines().collect();
        assert_eq!(lines[0], SYNC_HEADER);
        for l in &lines[1..] {
            assert_eq!(l.split(',').count(), SYNC_HEADER.split(',').count(), "{l}");
        }
        assert!(lines[1].starts_with("r1,2,periodic,3,256,4,5,1,1234,ok,"));
        assert!(lines[2].starts_with("r1,2,start,0,0,0,0,0,0,no_peer,"));
        assert!(lines[3].contains(",error:SyncFetch: no answer  in 2 s,"));
        let d = std::fs::read_to_string(dir.join("logs/directory-digest-node2.csv")).unwrap();
        let row: Vec<&str> = d.lines().nth(1).unwrap().split(',').collect();
        assert_eq!((row[0], row[1], row[3], row[4], row[5]), ("r1", "2", "0", "0", "true"));
        assert_eq!(row[2].len(), 16);
    }
}
