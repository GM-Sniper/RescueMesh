//! Directory log (P1, Phase 2): one row per Directory call this node handled, for P6's
//! measurements only. Nothing in the node reads it back.
//!
//! Each node writes its own file, e.g. `logs/directory-node2.csv`. Rows:
//!
//!   run_id,node_id,call,request_id,client_id,epoch,outcome,duration_us,wall_ts_us
//!
//! | column        | meaning                                                                 |
//! |---------------|-------------------------------------------------------------------------|
//! | `call`        | `register`, `query`, `report_suspect`, `leave_note`, `ack_notes`, `heartbeat`, `deregister`; P4 (D-20): `assignment_update`, `active_assignments`, `audit_assignments` |
//! | `client_id`   | the client the call is about: register = the client, report_suspect = the target, leave_note = the recipient, ack_notes = the client; `assignment_update` = the holder (P4); 0 for query and the assignment reads |
//! | `epoch`       | register, heartbeat, deregister: the client's epoch; `assignment_update`: the lease's version (P4); empty otherwise |
//! | `outcome`     | what the call did (`created`, `replaced`, `retry`, `ignored_older`, `marked`, `note_added`, `ack_duplicate`, ... see `directory::Outcome`), `found:<n>` for a query, or `error:<code>` |
//! | `duration_us` | time spent handling the call on this node                               |
//! | `wall_ts_us`  | wall clock, so rows join by time with the other logs                    |
//!
//! Presence-table convergence for one registration: the rows with the same `client_id` and
//! `epoch` and outcome `created` or `replaced`, one per node; convergence = the last node's
//! `wall_ts_us` minus the first's (or minus the client's send time, from the client's own log).
//! Discovery query latency on the node side: `duration_us` of the `query` rows.
//! P4: sync rounds and the 5 s digest samples are in `directory_metrics.rs`; the script that
//! computes both measures is `scripts/directory_metrics.py`.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{ClientId, NodeId};

const HEADER: &str = "run_id,node_id,call,request_id,client_id,epoch,outcome,duration_us,wall_ts_us";

/// One row; see the module comment for the columns.
pub struct DirectoryLogRow<'a> {
    pub call: &'static str,
    pub request_id: &'a str,
    pub client_id: ClientId,
    pub epoch: Option<u64>,
    pub outcome: &'a str,
    pub took: Duration,
}

pub struct DirectoryLog {
    run_id: String,
    node_id: NodeId,
    /// Mutex: many calls can finish at the same moment.
    file: Mutex<File>,
}

impl DirectoryLog {
    /// Opens `path` for appending (creates it and its folder if needed). Writes the header only
    /// if the file is new or empty, like the request, fault and election logs.
    pub fn open(path: impl AsRef<Path>, node_id: NodeId, run_id: &str) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(file, "{HEADER}")?;
        }
        Ok(DirectoryLog {
            run_id: run_id.to_string(),
            node_id,
            file: Mutex::new(file),
        })
    }

    pub fn record(&self, row: DirectoryLogRow<'_>) {
        let line = format!(
            "{},{},{},{},{},{},{},{},{}\n",
            csv_field(&self.run_id),
            self.node_id,
            row.call,
            csv_field(row.request_id),
            row.client_id,
            row.epoch.map(|e| e.to_string()).unwrap_or_default(),
            csv_field(row.outcome),
            row.took.as_micros(),
            wall_us()
        );
        // A logging failure must never stop the node, so it is reported and ignored.
        // Flushed per row, like the request log: a node killed mid-run keeps its rows.
        let mut file = self.file.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(e) = file.write_all(line.as_bytes()).and_then(|()| file.flush()) {
            tracing::warn!(error = %e, "could not write to the directory log");
        }
    }
}

fn wall_us() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0)
}

/// Quotes a field if it contains a comma, quote or newline (standard CSV rule).
fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_the_header_once_and_one_row_per_call() {
        let mut path = std::env::temp_dir();
        path.push(format!("rescuemesh-test-{}-dirlog", std::process::id()));
        path.push("directory.csv");
        let _ = std::fs::remove_file(&path);

        for _ in 0..2 {
            // Opened twice: the second open must not write a second header.
            let log = DirectoryLog::open(&path, 2, "run7").unwrap();
            log.record(DirectoryLogRow {
                call: "register",
                request_id: "r1",
                client_id: 10_001,
                epoch: Some(100),
                outcome: "created",
                took: Duration::from_micros(42),
            });
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], HEADER);
        assert!(lines[1].starts_with("run7,2,register,r1,10001,100,created,42,"), "{}", lines[1]);
    }
}
