//! Peer-call log (P5, Phase 2): one CSV row per peer call, on both sides, with its latency.
//!
//! Columns (agree any change with P6, who computes the metrics from it):
//!
//! `run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us`
//!
//! * `direction`: `out` (this client called a peer) or `in` (a peer called this client).
//! * `peer_addr`: `out` = the endpoint called; `in` = the caller's socket address. Every
//!   `peer_addr` is a client listener or client socket, never a cloud node: this is the
//!   evidence that the cloud is off the data path.
//! * `result`: the reply status (`GRANTED`, `REFUSED_BUSY`, `STALE`, `OK`, ...) or, for `out`,
//!   `SILENT`, `DISCONNECTED`, `FAILED:<code>`.
//! * `repeat`: 1 if the message_id had been seen before (the stored reply was returned).
//!   For `Forward` rows this is the duplicate count P6 needs.
//! * `latency_us`: `out` = send to reply (or to the timeout); `in` = time spent handling.
//!
//! One log can be shared by every logical client in a process (`client_id` tells them apart).

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

const HEADER: &str =
    "run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us";

/// One row; see the module comment for the columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerLogRow {
    pub client_id: u32,
    pub direction: &'static str,
    pub call: &'static str,
    pub peer_client: u32, // 0 = not known (e.g. an incoming call that does not name its sender)
    pub peer_addr: String,
    pub message_id: String,
    pub result: String,
    pub repeat: bool,
    pub latency_us: u64,
}

pub struct PeerLog {
    run_id: String,
    out: Mutex<Option<BufWriter<File>>>,
    /// Rows kept in memory too when enabled (tests, and the demo panel's live view).
    memory: Mutex<Option<Vec<PeerLogRow>>>,
}

impl PeerLog {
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
        Ok(PeerLog {
            run_id: run_id.to_string(),
            out: Mutex::new(Some(out)),
            memory: Mutex::new(None),
        })
    }

    /// No file; keeps rows in memory.
    pub fn in_memory() -> Self {
        PeerLog {
            run_id: String::new(),
            out: Mutex::new(None),
            memory: Mutex::new(Some(Vec::new())),
        }
    }

    /// Logs nothing.
    pub fn disabled() -> Self {
        PeerLog {
            run_id: String::new(),
            out: Mutex::new(None),
            memory: Mutex::new(None),
        }
    }

    pub fn record(&self, row: PeerLogRow) {
        if let Some(out) = self.out.lock().unwrap().as_mut() {
            let wall_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_micros())
                .unwrap_or(0);
            let line = format!(
                "{},{},{},{},{},{},{},{},{},{},{}",
                csv(&self.run_id),
                row.client_id,
                row.direction,
                row.call,
                row.peer_client,
                csv(&row.peer_addr),
                csv(&row.message_id),
                csv(&row.result),
                u8::from(row.repeat),
                row.latency_us,
                wall_us
            );
            // A full disk must not stop the client; the row is lost, the call is not.
            let _ = writeln!(out, "{line}").and_then(|_| out.flush());
        }
        if let Some(rows) = self.memory.lock().unwrap().as_mut() {
            rows.push(row);
        }
    }

    /// Rows kept in memory (empty unless created with `in_memory`).
    pub fn rows(&self) -> Vec<PeerLogRow> {
        self.memory.lock().unwrap().clone().unwrap_or_default()
    }
}

/// Quotes a field that contains a comma or a quote.
fn csv(field: &str) -> String {
    if field.contains([',', '"', '\n']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str) -> PeerLogRow {
        PeerLogRow {
            client_id: 10001,
            direction: "out",
            call: "RequestResource",
            peer_client: 10002,
            peer_addr: "127.0.0.1:7000".into(),
            message_id: id.into(),
            result: "GRANTED".into(),
            repeat: false,
            latency_us: 1234,
        }
    }

    #[test]
    fn header_once_then_one_row_per_call() {
        let dir = std::env::temp_dir().join(format!("peerlog-{}", uuid::Uuid::new_v4()));
        let path = dir.join("peer-calls.csv");
        PeerLog::open(&path, "r1").unwrap().record(row("m1"));
        PeerLog::open(&path, "r1").unwrap().record(row("m,2"));
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], HEADER);
        assert_eq!(lines.len(), 3);
        assert!(lines[1].starts_with("r1,10001,out,RequestResource,10002,127.0.0.1:7000,m1,GRANTED,0,1234,"));
        assert!(lines[2].contains(",\"m,2\","));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn in_memory_keeps_rows_and_disabled_keeps_nothing() {
        let mem = PeerLog::in_memory();
        mem.record(row("a"));
        assert_eq!(mem.rows().len(), 1);
        let off = PeerLog::disabled();
        off.record(row("a"));
        assert!(off.rows().is_empty());
    }
}
