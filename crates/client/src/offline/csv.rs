//! The offline CSV log (P3, Phase 2): one row per offline event, so a run shows the whole story
//! in order, and P6 can compute the offline metrics from it.
//!
//! Columns: P6's format (`docs/p6-phase2-log-format.md`, file `offline`):
//!
//! `run_id,client_id,event,item_id,peer_client,kind,verdict,detail,wall_ts_us`
//!
//! | event | When | item_id | peer_client | kind | verdict | detail |
//! |---|---|---|---|---|---|---|
//! | `logged_offline` | the client acted on a lease while disconnected | action number | the lease's owner | `USED` / `RELEASED` | | `speculative`, the lease, what it did |
//! | `note_delivered` | a delivered note was handled | note_id | the sender | the note's kind | | what it did, the lease and resource |
//! | `reconnected` | the reconnect check starts | | | | | |
//! | `copy_dropped` | the check dropped a lease copy | lease_id | | | | the reason |
//! | `decided` | the check decided a logged action | action number | the lease's owner | as `logged_offline` | `kept`, `dropped`, `IN_RECONCILIATION`, `pending` | reason label, the lease, the explanation |
//!
//! * No field contains a comma (P6's rule): one in free text becomes `;`.
//! * `detail` fields are separated by `; `. On `decided`, the first one is the label to count by:
//!   `taken_back`, `lease_ended` or `stale_version` (IN_RECONCILIATION), `obsolete`, `replaced` or
//!   `nothing_to_release` (dropped), `owner_silent` (pending), empty when kept.
//! * `wall_ts_us`: this client's clock. Compare only rows of the same client.
//!
// FLAG(P6 Habiba): three things differ from your format. (1) `copy_dropped` and the verdict
// `pending` are added. (2) `reconnected` is written when the check starts, after Register and the
// notes: `note_delivered` rows come before it, and the delay to the last `decided` leaves out the
// Register (its rows are in `peer-calls`, direction `cloud`). (3) `note_left` and `note_acked`
// happen in P1's presence.rs and `note_expired` on the node, so P3 cannot write them.
//!
//! One log can be shared by every logical client in a process (`client_id` tells them apart).
//! Offline events are rare (a few per reconnect), so each row goes to disk at once.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use super::inbox::{HandledNote, NoteOutcome, kind_name};
use super::log::{ActionKind, LoggedAction};
use super::reconnect::Verdict;

const HEADER: &str = "run_id,client_id,event,item_id,peer_client,kind,verdict,detail,wall_ts_us";

/// One row; see the module comment for the columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvRow {
    pub client_id: u32,
    pub event: &'static str,
    pub item_id: String,
    pub peer_client: Option<u32>,
    pub kind: &'static str,
    pub verdict: &'static str,
    pub detail: String,
    pub wall_ts_us: u64,
}

impl CsvRow {
    /// An action taken while disconnected (it was just logged as speculative).
    pub fn logged_offline(me: u32, a: &LoggedAction) -> Self {
        let detail = format!("speculative; {}; {}", lease_of(a), a.what);
        CsvRow { detail, ..Self::about(me, "logged_offline", a) }
    }

    /// A delivered note, once handled.
    pub fn note_delivered(me: u32, lease_id: &str, resource_id: u64, done: &HandledNote) -> Self {
        let outcome = match &done.outcome {
            NoteOutcome::LeaseDropped { .. } => "lease_dropped".to_string(),
            NoteOutcome::LeaseAlreadyGone { .. } => "lease_already_gone".to_string(),
            NoteOutcome::NotFromOwner { owner, .. } => format!("not_from_owner; owner {owner}"),
            NoteOutcome::NeedResourceShown { .. } => "need_resource_shown".to_string(),
            NoteOutcome::NotMine { .. } => "not_mine".to_string(),
            NoteOutcome::UpdatePassedOn { incident_id, origin } => {
                format!("update_passed_on; incident {incident_id} origin {origin}")
            }
            NoteOutcome::UpdateSuperseded { incident_id, origin } => {
                format!("update_superseded; incident {incident_id} origin {origin}")
            }
            NoteOutcome::AlreadyHandled => "already_handled".to_string(),
            NoteOutcome::Ignored(why) => format!("ignored; {why}"),
        };
        let lease = if lease_id.is_empty() { String::new() } else { format!("lease {lease_id} ") };
        CsvRow {
            item_id: done.note_id.clone(),
            peer_client: Some(done.from),
            kind: kind_name(done.kind),
            detail: format!("{outcome}; {lease}resource {resource_id}"),
            ..Self::empty(me, "note_delivered")
        }
    }

    /// The reconnect check starts.
    pub fn reconnected(me: u32) -> Self {
        Self::empty(me, "reconnected")
    }

    /// The reconnect check dropped a lease copy.
    pub fn copy_dropped(me: u32, lease_id: &str, why: &str) -> Self {
        CsvRow { item_id: lease_id.to_string(), detail: why.to_string(), ..Self::empty(me, "copy_dropped") }
    }

    /// The reconnect check's verdict on a logged action.
    pub fn decided(me: u32, a: &LoggedAction, v: &Verdict) -> Self {
        let (verdict, why) = match v {
            Verdict::Kept => ("kept", ""),
            Verdict::Dropped(why) => ("dropped", why.as_str()),
            Verdict::InReconciliation(why) => ("IN_RECONCILIATION", why.as_str()),
            Verdict::StillPending => ("pending", "owner_silent"),
        };
        // A reason is "label: explanation".
        let (label, text) = why.split_once(": ").unwrap_or((why, ""));
        let detail = format!("{label}; {}; {text}", lease_of(a));
        CsvRow { verdict, detail, ..Self::about(me, "decided", a) }
    }

    fn about(me: u32, event: &'static str, a: &LoggedAction) -> Self {
        CsvRow {
            item_id: a.seq.to_string(),
            peer_client: Some(a.owner),
            kind: match a.kind {
                ActionKind::Used => "USED",
                ActionKind::Released => "RELEASED",
            },
            ..Self::empty(me, event)
        }
    }

    fn empty(me: u32, event: &'static str) -> Self {
        CsvRow {
            client_id: me,
            event,
            item_id: String::new(),
            peer_client: None,
            kind: "",
            verdict: "",
            detail: String::new(),
            wall_ts_us: SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros() as u64).unwrap_or(0),
        }
    }

    fn line(&self, run_id: &str) -> String {
        format!(
            "{},{},{},{},{},{},{},{},{}",
            csv(run_id),
            self.client_id,
            self.event,
            csv(&self.item_id),
            self.peer_client.map(|p| p.to_string()).unwrap_or_default(),
            self.kind,
            self.verdict,
            csv(&self.detail),
            self.wall_ts_us
        )
    }
}

fn lease_of(a: &LoggedAction) -> String {
    format!("lease {} v{} resource {}", a.lease_id, a.version, a.resource_id)
}

pub struct OfflineCsv {
    run_id: String,
    out: Mutex<Option<File>>,
    /// Rows kept in memory instead (tests).
    memory: Mutex<Option<Vec<CsvRow>>>,
}

impl OfflineCsv {
    /// Appends to `path`, writing the header first if the file is new or empty.
    pub fn open(path: impl AsRef<Path>, run_id: &str) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(file, "{HEADER}")?;
        }
        Ok(OfflineCsv { run_id: run_id.to_string(), out: Mutex::new(Some(file)), memory: Mutex::new(None) })
    }

    /// Keeps the rows in memory only (tests).
    pub fn in_memory() -> Self {
        OfflineCsv { run_id: "test".into(), out: Mutex::new(None), memory: Mutex::new(Some(Vec::new())) }
    }

    pub fn record(&self, row: CsvRow) {
        if let Some(out) = self.out.lock().unwrap().as_mut() {
            // A full disk must not stop the client: the row is lost, the client goes on.
            let _ = out.write_all(format!("{}\n", row.line(&self.run_id)).as_bytes());
        }
        if let Some(rows) = self.memory.lock().unwrap().as_mut() {
            rows.push(row);
        }
    }

    /// The rows kept in memory (empty unless built with `in_memory`).
    pub fn rows(&self) -> Vec<CsvRow> {
        self.memory.lock().unwrap().clone().unwrap_or_default()
    }
}

/// P6's rule: no field contains a comma (free text uses `;`), so a row is split on commas alone.
fn csv(field: &str) -> String {
    field.replace(',', ";").replace('"', "'").replace(['\n', '\r'], " ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn action() -> LoggedAction {
        LoggedAction {
            seq: 3,
            at_ms: 1_000,
            kind: ActionKind::Used,
            owner: 20_002,
            resource_id: 5,
            lease_id: "L1".into(),
            version: 1,
            lease_until: Instant::now(),
            what: "sent to incident 42".into(),
            speculative: true,
            terminal: false,
        }
    }

    #[test]
    fn the_file_has_p6s_columns_one_header_and_no_comma_in_a_field() {
        let dir = std::env::temp_dir().join(format!("offline-csv-{}", uuid::Uuid::new_v4()));
        let path = dir.join("offline.csv");
        let v = Verdict::InReconciliation("stale_version: owner holds version 2, the client acted on version 1".into());
        let used = LoggedAction { what: "sent to incident 42, \"fire\"\nzone 2".into(), ..action() };
        OfflineCsv::open(&path, "run-7").unwrap().record(CsvRow::logged_offline(10_001, &used));
        // Opened again (a restart): appends, no second header.
        OfflineCsv::open(&path, "run-7").unwrap().record(CsvRow::decided(10_001, &action(), &v));
        let text = std::fs::read_to_string(&path).unwrap();
        let _ = std::fs::remove_dir_all(dir);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], "run_id,client_id,event,item_id,peer_client,kind,verdict,detail,wall_ts_us");
        assert!(lines.iter().all(|l| l.split(',').count() == 9), "nine columns, split on commas alone");
        let no_time = |l: &str| l.rsplit_once(',').unwrap().0.to_string();
        assert_eq!(
            no_time(lines[1]),
            "run-7,10001,logged_offline,3,20002,USED,,speculative; lease L1 v1 resource 5; sent to incident 42; 'fire' zone 2"
        );
        assert_eq!(
            no_time(lines[2]),
            "run-7,10001,decided,3,20002,USED,IN_RECONCILIATION,stale_version; lease L1 v1 resource 5; owner holds version 2; the client acted on version 1"
        );
    }

    #[test]
    fn the_first_detail_of_a_decided_row_is_the_label() {
        let label = |v: &Verdict| {
            let row = CsvRow::decided(10_001, &action(), v);
            (row.verdict, row.detail.split("; ").next().unwrap().to_string())
        };
        assert_eq!(label(&Verdict::Kept), ("kept", String::new()));
        assert_eq!(label(&Verdict::Dropped("obsolete: older than 120 s".into())), ("dropped", "obsolete".into()));
        assert_eq!(label(&Verdict::StillPending), ("pending", "owner_silent".into()));
    }
}
