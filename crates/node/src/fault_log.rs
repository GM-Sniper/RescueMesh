//! Fault log (P5): one CSV row per fault event, so P6 can line failures up
//! against latency plots.
//!
//! Each node writes its own file, e.g. `logs/faults-node2.csv`. Rows:
//!
//!   run_id,node_id,event,fault_id,peer_id,duration_ms,wall_ts_us,in_flight,won_in_flight,won_request_ids
//!
//! | event        | Written by                       | fault_id | peer_id | duration_ms |
//! |--------------|----------------------------------|----------|---------|-------------|
//! | `MUTE_START` | the muted node, when it goes silent | set   | empty   | set         |
//! | `MUTE_END`   | the muted node, when it wakes up    | set   | empty   | empty       |
//! | `READY`      | the muted node, when P3's rejoin rule passes (rejoin.rs) | set | empty | empty |
//! | `PEER_DOWN`  | each other node, when its detector suspects a peer | empty | set | empty |
//! | `PEER_UP`    | each other node, when that peer is heard again     | empty | set | empty |
//!
//! The last three columns (Phase 1 feedback N4) are filled on `MUTE_START` rows only, empty
//! otherwise. They say what the node was doing when it went silent:
//!
//! * `in_flight`: client requests it was still handling (its in-progress table).
//! * `won_in_flight`: how many of those it had won the election for. These are the requests
//!   the fault interrupts: the client gets no plan from this node and retries under the same
//!   request_id, and a survivor answers (P1's failover; N5 traces each one).
//! * `won_request_ids`: their request IDs, separated by `;` (no commas, so the CSV stays simple).
//!
//! The readers (`reliability`, `failover`) find columns by name, so the added columns change
//! nothing for them; the injector runner's `faults-runner.csv` keeps the first seven only.
//!
//! `PEER_DOWN` / `PEER_UP` have no fault_id on purpose: the other nodes must not
//! know about the fault, only notice the silence. Join the files by time.
//!
//! `wall_ts_us` is the wall clock (microseconds since 1970), because rows from
//! different machines are compared. Keep the machines' clocks synced (chrony/NTP).
//!
//! Who calls what (wired by P1 in task 7d):
//!   - P1's mute hook (task 4): `mute_start_in_flight` (with `requests_in_flight`, taken just
//!     before the mute) after sending the FaultAck, `mute_end` when the timer ends.
//!   - The detector ticker (task 5): `peer_down` / `peer_up` for each event from `tick()`.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use common::NodeId;

const HEADER: &str =
    "run_id,node_id,event,fault_id,peer_id,duration_ms,wall_ts_us,in_flight,won_in_flight,won_request_ids";

/// What a node was handling when it was muted (N4): its client requests in progress, and the
/// ones among them whose election it had won.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InFlight {
    pub total: usize,
    /// Request IDs this node had won and was still handling, sorted.
    pub won: Vec<String>,
}

/// Reads `state` right now: requests in progress, and which of them this node had won.
/// Copies the in-progress IDs first, then looks at the election table, so the two locks are
/// never held together.
pub fn requests_in_flight(state: &crate::state::NodeState) -> InFlight {
    let ids: Vec<String> = state.in_progress.lock().unwrap().keys().cloned().collect();
    let table = state.election.lock().unwrap();
    let mut won: Vec<String> = ids
        .iter()
        .filter(|id| table.winner(id) == Some(state.id))
        .cloned()
        .collect();
    won.sort();
    InFlight { total: ids.len(), won }
}

pub struct FaultLog {
    run_id: String,
    node_id: NodeId,
    /// Mutex: the mute handler and the detector ticker may write at the same moment.
    file: Mutex<File>,
}

impl FaultLog {
    /// Opens `path` for appending (creates it and its folder if needed).
    /// Writes the header only if the file is new or empty, so restarts add rows
    /// to the same file instead of repeating the header.
    pub fn open(path: impl AsRef<Path>, node_id: NodeId, run_id: &str) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(file, "{HEADER}")?;
        }
        Ok(FaultLog {
            run_id: run_id.to_string(),
            node_id,
            file: Mutex::new(file),
        })
    }

    /// This node just went silent because of `fault_id`, for `duration_ms`
    /// (in-flight columns left empty; the mute hook uses `mute_start_in_flight`).
    /// Only the tests still call it, so it is compiled for tests only.
    #[cfg(test)]
    pub fn mute_start(&self, fault_id: &str, duration_ms: u64) {
        self.write("MUTE_START", fault_id, None, Some(duration_ms), None);
    }

    /// As `mute_start`, plus what the node was handling when it went silent (N4).
    pub fn mute_start_in_flight(&self, fault_id: &str, duration_ms: u64, in_flight: &InFlight) {
        self.write("MUTE_START", fault_id, None, Some(duration_ms), Some(in_flight));
    }

    /// This node's silence for `fault_id` just ended.
    pub fn mute_end(&self, fault_id: &str) {
        self.write("MUTE_END", fault_id, None, None, None);
    }

    /// P3: after the mute for `fault_id`, the rejoin rule passed and this node may win
    /// elections again. Recovery time = this row's time - the MUTE_END row's time.
    pub fn ready(&self, fault_id: &str) {
        self.write("READY", fault_id, None, None, None);
    }

    /// The failure detector just suspected `peer`.
    pub fn peer_down(&self, peer: NodeId) {
        self.write("PEER_DOWN", "", Some(peer), None, None);
    }

    /// The failure detector just heard from `peer` again.
    pub fn peer_up(&self, peer: NodeId) {
        self.write("PEER_UP", "", Some(peer), None, None);
    }

    fn write(&self, event: &str, fault_id: &str, peer: Option<NodeId>, duration_ms: Option<u64>, in_flight: Option<&InFlight>) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros())
            .unwrap_or(0);
        let (total, won, won_ids) = match in_flight {
            Some(f) => (f.total.to_string(), f.won.len().to_string(), f.won.join(";")),
            None => (String::new(), String::new(), String::new()),
        };
        let line = format!(
            "{},{},{event},{},{},{},{ts},{total},{won},{}\n",
            csv_field(&self.run_id),
            self.node_id,
            csv_field(fault_id),
            peer.map(|p| p.to_string()).unwrap_or_default(),
            duration_ms.map(|d| d.to_string()).unwrap_or_default(),
            csv_field(&won_ids),
        );
        // One write_all per row, then flush: a crash loses at most the row in progress.
        // A logging failure must never stop the node, so it is reported and ignored.
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(e) = file.write_all(line.as_bytes()).and_then(|()| file.flush()) {
            tracing::warn!(error = %e, "could not write to the fault log");
        }
    }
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
    use std::path::PathBuf;

    use super::*;

    /// A fresh file path in the system temp folder, unique per test.
    fn temp_path(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("rescuemesh-test-{}-{name}", std::process::id()));
        p.push("faults.csv");
        let _ = std::fs::remove_file(&p);
        p
    }

    fn read_lines(p: &Path) -> Vec<String> {
        std::fs::read_to_string(p)
            .unwrap()
            .lines()
            .map(String::from)
            .collect()
    }

    #[test]
    fn writes_header_then_one_row_per_event() {
        let p = temp_path("rows");
        let log = FaultLog::open(&p, 2, "run-7").unwrap();
        log.mute_start("abc", 10_000);
        log.mute_end("abc");
        log.peer_down(3);
        log.peer_up(3);

        let lines = read_lines(&p);
        assert_eq!(lines[0], HEADER);
        assert_eq!(lines.len(), 5);
        let cols = |i: usize| lines[i].split(',').map(String::from).collect::<Vec<_>>();
        assert_eq!(
            cols(1)[..6],
            ["run-7", "2", "MUTE_START", "abc", "", "10000"]
        );
        assert_eq!(cols(2)[..6], ["run-7", "2", "MUTE_END", "abc", "", ""]);
        assert_eq!(cols(3)[..6], ["run-7", "2", "PEER_DOWN", "", "3", ""]);
        assert_eq!(cols(4)[..6], ["run-7", "2", "PEER_UP", "", "3", ""]);
        // Every row has all 10 columns and a real timestamp; mute_start leaves N4's empty.
        assert_eq!(cols(1)[7..], ["", "", ""]);
        for i in 1..5 {
            assert_eq!(cols(i).len(), 10);
            assert!(cols(i)[6].parse::<u128>().unwrap() > 0);
        }
    }

    #[test]
    fn reopening_does_not_repeat_the_header() {
        let p = temp_path("reopen");
        FaultLog::open(&p, 1, "r").unwrap().peer_down(2);
        FaultLog::open(&p, 1, "r").unwrap().peer_up(2);
        let lines = read_lines(&p);
        assert_eq!(lines.iter().filter(|l| *l == HEADER).count(), 1);
        assert_eq!(lines.len(), 3);
    }

    #[test]
    fn timestamps_never_go_backwards_within_a_run() {
        let p = temp_path("order");
        let log = FaultLog::open(&p, 1, "r").unwrap();
        log.mute_start("x", 1000);
        log.mute_end("x");
        let lines = read_lines(&p);
        let ts = |i: usize| lines[i].split(',').nth(6).unwrap().parse::<u128>().unwrap();
        assert!(ts(2) >= ts(1));
    }

    #[test]
    fn quotes_fields_with_commas() {
        assert_eq!(csv_field("plain"), "plain");
        assert_eq!(csv_field("a,b"), "\"a,b\"");
        assert_eq!(csv_field("say \"hi\""), "\"say \"\"hi\"\"\"");
    }

    // ---- N4: what the muted node had won and was still handling.

    use std::sync::Arc;

    use common::config::ClusterConfig;
    use common::pb::FaultCommand;
    use tokio::sync::watch;

    use crate::election::Bid;
    use crate::peers::Peers;
    use crate::state::NodeState;

    /// Node 1 with three requests in progress: one it won, one node 2 won, one undecided.
    fn node_with_requests(log: Option<FaultLog>) -> Arc<NodeState> {
        let cfg = ClusterConfig::parse(
            "[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n[[nodes]]\nid = 2\naddr = \"127.0.0.1:50052\"\n",
        )
        .unwrap();
        let peers = Peers::new(&cfg, 1).unwrap();
        let mut state = NodeState::new(1, cfg, peers);
        if let Some(log) = log {
            state = state.with_fault_log(log);
        }
        let bid = |node_id, load_score| Bid { node_id, load_score, ready: true };
        {
            let mut running = state.in_progress.lock().unwrap();
            for id in ["r-won", "r-lost", "r-undecided"] {
                running.insert(id.to_string(), watch::channel(None).1);
            }
            let mut table = state.election.lock().unwrap();
            table.my_bid("r-won", || bid(1, 0.1));
            table.decide("r-won"); // node 1 alone: it wins
            table.my_bid("r-lost", || bid(1, 0.9));
            table.record_bid("r-lost", 0, bid(2, 0.1));
            table.decide("r-lost"); // node 2 is less loaded: it wins
            table.my_bid("r-undecided", || bid(1, 0.1)); // bids still coming in
        }
        Arc::new(state)
    }

    // Node 1 has a peer here, and `Peers::new` opens its (lazy) channel to it, which needs a
    // Tokio runtime: hence `tokio::test`.
    #[tokio::test]
    async fn only_requests_this_node_won_count_as_won() {
        let state = node_with_requests(None);
        assert_eq!(
            requests_in_flight(&state),
            InFlight { total: 3, won: vec!["r-won".to_string()] }
        );
    }

    #[test]
    fn an_idle_node_has_nothing_in_flight() {
        let cfg = ClusterConfig::parse("[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n").unwrap();
        let peers = Peers::new(&cfg, 1).unwrap();
        assert_eq!(requests_in_flight(&NodeState::new(1, cfg, peers)), InFlight::default());
    }

    #[tokio::test]
    async fn the_mute_start_row_lists_the_won_requests_in_flight() {
        let p = temp_path("in-flight");
        let log = FaultLog::open(&p, 1, "run-n4").unwrap();
        let state = node_with_requests(Some(log));
        let cmd = FaultCommand {
            fault_id: "auto-s42-r3-0".into(),
            target_node: 1,
            duration_ms: 50,
            issuer_node: 1,
            term: 3,
        };
        crate::service::handle_inject_fault(&state, cmd).await.unwrap();

        let lines = read_lines(&p);
        let start = lines.iter().find(|l| l.contains(",MUTE_START,")).expect("a MUTE_START row");
        let cols: Vec<&str> = start.split(',').collect();
        assert_eq!(cols[..6], ["run-n4", "1", "MUTE_START", "auto-s42-r3-0", "", "50"]);
        assert_eq!(cols[7..], ["3", "1", "r-won"], "3 in progress, 1 won: r-won");
    }

    #[test]
    fn several_won_requests_are_joined_with_semicolons() {
        let p = temp_path("joined");
        let log = FaultLog::open(&p, 1, "r").unwrap();
        let f = InFlight { total: 5, won: vec!["a".into(), "b".into()] };
        log.mute_start_in_flight("f", 1000, &f);
        let lines = read_lines(&p);
        assert!(lines[1].ends_with(",5,2,a;b"), "{}", lines[1]);
    }
}
