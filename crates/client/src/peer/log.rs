//! Peer-call log (P5, Phase 2): one CSV row per peer call, on both sides, with its latency.
//!
//! Columns (agree any change with P6, who computes the metrics from it):
//!
//! `run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us,attempt`
//!
//! * `direction`: `out` (this client called a peer) or `in` (a peer called this client).
//!   P1's middleware also writes `cloud` rows (a directory call to one node: `peer_client` is
//!   the node ID, `peer_addr` the node's address, `message_id` the request_id, `repeat` = a
//!   background resend); see `presence::Presence::set_log`.
//! * `peer_addr`: `out` = the endpoint called; `in` = the caller's socket address. Every
//!   `in`/`out` `peer_addr` is a client listener or client socket, never a cloud node: this is
//!   the evidence that the cloud is off the data path.
//! * `result`: the reply status (`GRANTED`, `REFUSED_BUSY`, `STALE`, `OK`, ...; for `cloud`
//!   LeaveNote and AckNotes, `OK_DUPLICATE` when the node had the call already; for `cloud`
//!   ReportSuspect, `OK_UNCHANGED` when it changed nothing, often a peer another client reported
//!   first; a resend is a `cloud` row with `repeat` = 1) or, for `out`,
//!   `SILENT`, `DISCONNECTED`, `FAILED:<code>`; for `in`, `HANDLER_FAILED` if the handler crashed.
//! * `repeat`: 1 if the message_id had been seen before (the stored reply was returned).
//!   For `Forward` rows this is the duplicate count P6 needs.
//! * `latency_us`: `out` = send to reply (or to the timeout); `in` = time spent handling.
//!   Measured before the row is written, so writing the log never adds to it.
//! * `attempt` (last, so older readers still work): `out` = the how-manyth time this client
//!   sent this message_id (1 = first send, 2+ = a retry under the same ID); `in` = the
//!   how-manyth time it received it. A call cut short by a failure and finished by a retry
//!   shows as rows with the same message_id and attempts 1, 2, ... ending in a reply.
//!   0 = not counted (P1's `cloud` rows).
//!
//! One log can be shared by every logical client in a process (`client_id` tells them apart).
//! Rows go to disk in batches: every `FLUSH_EVERY_ROWS` rows or every `FLUSH_EVERY`, whichever
//! comes first, and when the log is dropped. A crash can lose at most the last batch.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HEADER: &str =
    "run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us,attempt";

/// How long the attempt counters remember a message_id (the Contract's seen-message memory).
pub const ATTEMPT_MEMORY: Duration = Duration::from_secs(120);

/// Write to disk after this many rows...
pub const FLUSH_EVERY_ROWS: usize = 100;
/// ...or when this much time has passed since the last write to disk.
pub const FLUSH_EVERY: Duration = Duration::from_secs(1);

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
    /// 1 = first send (or receipt) of this message_id, 2+ = again; 0 = not counted.
    pub attempt: u32,
}

/// Counts how often each message_id was sent (or received) by one client, for the `attempt`
/// column. Forgets an ID `memory` after it was first counted, at most one sweep a second.
pub struct AttemptCounter {
    memory: Duration,
    inner: Mutex<(std::collections::HashMap<String, (Instant, u32)>, Instant)>,
}

impl AttemptCounter {
    pub fn new(memory: Duration) -> Self {
        AttemptCounter {
            memory,
            inner: Mutex::new((std::collections::HashMap::new(), Instant::now())),
        }
    }

    /// Counts one more send (or receipt) of `message_id` and returns its number (1, 2, ...).
    pub fn next(&self, message_id: &str) -> u32 {
        let mut guard = self.inner.lock().unwrap();
        let (seen, last_sweep) = &mut *guard;
        let now = Instant::now();
        if now.duration_since(*last_sweep) >= Duration::from_secs(1) {
            *last_sweep = now;
            let memory = self.memory;
            seen.retain(|_, (first, _)| now.duration_since(*first) < memory);
        }
        let entry = seen.entry(message_id.to_string()).or_insert((now, 0));
        entry.1 += 1;
        entry.1
    }
}

struct Writer {
    out: BufWriter<File>,
    unflushed: usize,
    last_flush: Instant,
}

impl Writer {
    fn flush(&mut self) {
        // A full disk must not stop the client; the rows are lost, the calls are not.
        let _ = self.out.flush();
        self.unflushed = 0;
        self.last_flush = Instant::now();
    }
}

pub struct PeerLog {
    run_id: String,
    out: Mutex<Option<Writer>>,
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
            out: Mutex::new(Some(Writer {
                out,
                unflushed: 0,
                last_flush: Instant::now(),
            })),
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
        if let Some(w) = self.out.lock().unwrap().as_mut() {
            let wall_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_micros())
                .unwrap_or(0);
            let line = format!(
                "{},{},{},{},{},{},{},{},{},{},{},{}",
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
                wall_us,
                row.attempt
            );
            let _ = writeln!(w.out, "{line}");
            w.unflushed += 1;
            if w.unflushed >= FLUSH_EVERY_ROWS || w.last_flush.elapsed() >= FLUSH_EVERY {
                w.flush();
            }
        }
        if let Some(rows) = self.memory.lock().unwrap().as_mut() {
            rows.push(row);
        }
    }

    /// Writes any rows still waiting to disk (call at the end of a run; dropping does it too).
    pub fn flush(&self) {
        if let Some(w) = self.out.lock().unwrap().as_mut() {
            w.flush();
        }
    }

    /// Rows kept in memory (empty unless created with `in_memory`).
    pub fn rows(&self) -> Vec<PeerLogRow> {
        self.memory.lock().unwrap().clone().unwrap_or_default()
    }
}

impl Drop for PeerLog {
    fn drop(&mut self) {
        self.flush();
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
            attempt: 1,
        }
    }

    fn temp_path() -> (std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("peerlog-{}", uuid::Uuid::new_v4()));
        let path = dir.join("peer-calls.csv");
        (dir, path)
    }

    fn lines(path: &Path) -> Vec<String> {
        std::fs::read_to_string(path).unwrap().lines().map(String::from).collect()
    }

    #[test]
    fn header_once_then_one_row_per_call() {
        let (dir, path) = temp_path();
        PeerLog::open(&path, "r1").unwrap().record(row("m1")); // dropped at once: flushed
        PeerLog::open(&path, "r1").unwrap().record(row("m,2"));
        let lines = lines(&path);
        assert_eq!(lines[0], HEADER);
        assert_eq!(lines.len(), 3);
        assert!(lines[1].starts_with("r1,10001,out,RequestResource,10002,127.0.0.1:7000,m1,GRANTED,0,1234,"));
        assert!(lines[1].ends_with(",1"), "attempt is the last column");
        assert!(lines[2].contains(",\"m,2\","));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rows_reach_the_disk_in_batches_not_one_by_one() {
        let (dir, path) = temp_path();
        let log = PeerLog::open(&path, "r1").unwrap();
        for i in 0..5 {
            log.record(row(&format!("m{i}")));
        }
        assert_eq!(lines(&path).len(), 1, "5 rows are still waiting (only the header is on disk)");
        log.flush();
        assert_eq!(lines(&path).len(), 6);

        for i in 0..FLUSH_EVERY_ROWS {
            log.record(row(&format!("n{i}")));
        }
        assert_eq!(lines(&path).len(), 1 + 5 + FLUSH_EVERY_ROWS, "a full batch is written by itself");

        log.record(row("last"));
        drop(log);
        assert_eq!(lines(&path).len(), 1 + 5 + FLUSH_EVERY_ROWS + 1, "dropping the log writes the rest");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_quiet_log_is_written_after_a_second() {
        let (dir, path) = temp_path();
        let log = PeerLog::open(&path, "r1").unwrap();
        log.record(row("a"));
        std::thread::sleep(FLUSH_EVERY + Duration::from_millis(50));
        log.record(row("b")); // the next row finds the batch older than a second
        assert_eq!(lines(&path).len(), 3);
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn attempts_count_per_message_id_and_are_forgotten_after_the_memory() {
        let c = AttemptCounter::new(Duration::from_millis(50));
        assert_eq!(c.next("a"), 1);
        assert_eq!(c.next("a"), 2);
        assert_eq!(c.next("b"), 1);
        assert_eq!(c.next("a"), 3);
        std::thread::sleep(Duration::from_millis(1_100)); // past the memory and the 1 s sweep spacing
        assert_eq!(c.next("a"), 1, "an old ID counts as new");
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
