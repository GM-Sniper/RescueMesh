//! node_metrics log (P6): once per second, each node writes down how busy it is, so
//! latency spikes in loadgen's CSV can be lined up with what the node was going through.
//!
//! Each node writes its own file, e.g. `logs/node_metrics-node2.csv`. Rows:
//!
//!   node_id,wall_ts_us,queue_len,cpu_pct,service_ms,load_score,mem_mb,net_rx_kbps,net_tx_kbps
//!
//! | column        | meaning                                                         |
//! |---------------|-----------------------------------------------------------------|
//! | `queue_len`   | requests this node is working on right now                      |
//! | `cpu_pct`     | whole-machine CPU use, 0-100                                    |
//! | `service_ms`  | average time per request (EWMA), 0 before the first request    |
//! | `load_score`  | P3's single "how busy am I" number: 0 = idle, 1 = fully loaded |
//! | `mem_mb`      | this node process's memory (resident set), in MB (Phase 2)      |
//! | `net_rx_kbps` | the machine's network receive rate since the last row, kbit/s, all interfaces (Phase 2) |
//! | `net_tx_kbps` | the same for sending (Phase 2)                                  |
//!
//! The first four come from P3's `NodeState::load_report()` (see load.rs); this file only writes
//! them. Memory and network are read here, with sysinfo, for the spec's "CPU, memory, network and
//! queue use". The network rate is the whole machine's, so on a lab PC it also counts its
//! SeaweedFS traffic; loopback is counted where the OS reports it (Linux does, Windows does not).
//! `wall_ts_us` is the wall clock in microseconds since 1970, like P5's fault log, so rows can be
//! joined by time with other nodes' files and with loadgen's CSV (its `timestamp` is in ms).

use std::fs::{File, OpenOptions}; // open the log file for appending
use std::io::{BufRead, BufReader, Write}; // write_all and flush; reading an old file's header
use std::path::Path;
use std::sync::Arc; // the thread shares NodeState with the rest of the node
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH}; // Instant = schedule, SystemTime = timestamp

use common::NodeId;
use common::load::LoadReport; // P3: queue_len, cpu_pct, service_ms, load_score
use sysinfo::{Networks, Pid, ProcessRefreshKind, ProcessesToUpdate, System};

use crate::state::NodeState;

const HEADER: &str = "node_id,wall_ts_us,queue_len,cpu_pct,service_ms,load_score,mem_mb,net_rx_kbps,net_tx_kbps";
const INTERVAL: Duration = Duration::from_secs(1); // one row per second (Step A plan)

/// Opens the log at `path` and starts a thread that writes one row per second until the node stops.
/// Opening happens here, before the thread starts, so a bad path stops the node at startup
/// instead of failing silently later.
///
/// A plain thread, not a tokio task, for the same reason as P3's sampler: if the planner keeps the
/// async runtime busy, a tokio task would write late, exactly when the node is most loaded.
pub fn spawn(state: Arc<NodeState>, path: impl AsRef<Path>) -> std::io::Result<()> {
    let mut file = open(path.as_ref())?;
    std::thread::Builder::new()
        .name("node-metrics".into()) // shows up by name in debuggers and crash reports
        .spawn(move || {
            let mut machine = MachineSampler::new(); // memory and network, read on this thread
            let mut next = Instant::now() + INTERVAL; // when the next row is due
            loop {
                std::thread::sleep(next.saturating_duration_since(Instant::now())); // wait until it's due
                // Fixed schedule: rows stay 1 s apart even if a write took a while.
                // If we fell far behind (e.g. the laptop slept), restart the schedule instead of catching up.
                next = (next + INTERVAL).max(Instant::now());
                let use_now = machine.sample();
                let line = row(state.id, wall_ts_us(), &state.load_report(), &use_now); // P3's numbers + memory and network, right now
                // One write per row, then flush: a crash loses at most the row in progress.
                // A logging failure must never stop the node, so it is reported and ignored.
                if let Err(e) = file.write_all(line.as_bytes()).and_then(|()| file.flush()) {
                    tracing::warn!(error = %e, "could not write to the node_metrics log");
                }
            }
        })?;
    Ok(())
}

/// Opens `path` for appending (creates it and its folder if needed). Writes the header only if the
/// file is new or empty, so a restarted node adds rows to the same file instead of repeating the header.
/// A file with a different header (one written before the Phase 2 columns) is renamed to
/// `<name>.old-<unix seconds>.csv`, never deleted, and a new file is started: rows under the wrong
/// header would be read wrongly by every script.
fn open(path: &Path) -> std::io::Result<File> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?; // e.g. make logs/ on first run
    }
    if let Ok(old) = File::open(path) {
        let mut first = String::new();
        BufReader::new(old).read_line(&mut first)?;
        if !first.is_empty() && first.trim_end() != HEADER {
            let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
            let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("node_metrics");
            std::fs::rename(path, path.with_file_name(format!("{stem}.old-{secs}.csv")))?;
        }
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    if file.metadata()?.len() == 0 {
        writeln!(file, "{HEADER}")?;
    }
    Ok(file)
}

/// The machine's side of a row: this process's memory and the network rate.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct MachineUse {
    mem_mb: f64,
    net_rx_kbps: f64,
    net_tx_kbps: f64,
}

/// Reads this process's memory and the machine's network counters. The network rate is the bytes
/// counted since the previous sample, over the time since then.
struct MachineSampler {
    sys: System,
    pid: Option<Pid>,
    networks: Networks,
    last: Instant,
}

impl MachineSampler {
    fn new() -> Self {
        MachineSampler {
            sys: System::new(),
            pid: sysinfo::get_current_pid().ok(),
            networks: Networks::new_with_refreshed_list(), // the first refresh: the next one gives a difference
            last: Instant::now(),
        }
    }

    fn sample(&mut self) -> MachineUse {
        let mem_mb = match self.pid {
            Some(pid) => {
                self.sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, ProcessRefreshKind::nothing().with_memory());
                self.sys.process(pid).map_or(0.0, |p| p.memory() as f64 / 1_048_576.0)
            }
            None => 0.0, // the OS would not say who we are: memory unknown, logged as 0
        };
        self.networks.refresh(true); // `received()` / `transmitted()` = bytes since the last refresh
        let secs = self.last.elapsed().as_secs_f64().max(1e-3);
        self.last = Instant::now();
        let (rx, tx) = self.networks.values().fold((0u64, 0u64), |(r, t), n| (r + n.received(), t + n.transmitted()));
        MachineUse {
            mem_mb,
            net_rx_kbps: rx as f64 * 8.0 / 1000.0 / secs,
            net_tx_kbps: tx as f64 * 8.0 / 1000.0 / secs,
        }
    }
}

/// One CSV row (with its newline). Rounded so the file stays readable: CPU to 0.1 %,
/// service time to 0.01 ms, load score to 3 decimals, memory and network to 0.1.
fn row(node_id: NodeId, wall_ts_us: u128, r: &LoadReport, m: &MachineUse) -> String {
    format!(
        "{node_id},{wall_ts_us},{},{:.1},{:.2},{:.3},{:.1},{:.1},{:.1}\n",
        r.queue_len, r.cpu_pct, r.service_ms, r.load_score, m.mem_mb, m.net_rx_kbps, m.net_tx_kbps
    )
}

/// Wall-clock time in microseconds since 1970. Used to join files by time, never to measure durations.
fn wall_ts_us() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// A fresh file path in the system temp folder, unique per test.
    fn temp_path(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("rescuemesh-test-{}-{name}", std::process::id()));
        p.push("node_metrics.csv");
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn row_has_every_column_rounded() {
        let r = LoadReport { queue_len: 4, cpu_pct: 50.04, service_ms: 20.0, load_score: 0.39 };
        let m = MachineUse { mem_mb: 41.27, net_rx_kbps: 812.04, net_tx_kbps: 0.0 };
        assert_eq!(row(2, 1_700_000_000_000_000, &r, &m), "2,1700000000000000,4,50.0,20.00,0.390,41.3,812.0,0.0\n");
        assert_eq!(row(2, 1, &r, &m).trim_end().split(',').count(), HEADER.split(',').count());
    }

    #[test]
    fn reopening_does_not_repeat_the_header() {
        let p = temp_path("reopen");
        let r = LoadReport { queue_len: 0, cpu_pct: 0.0, service_ms: 0.0, load_score: 0.0 };
        let m = MachineUse::default();
        open(&p).unwrap().write_all(row(1, 1, &r, &m).as_bytes()).unwrap(); // first start
        open(&p).unwrap().write_all(row(1, 2, &r, &m).as_bytes()).unwrap(); // restart
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(text.lines().filter(|l| *l == HEADER).count(), 1);
        assert_eq!(text.lines().count(), 3); // header + 2 rows
    }

    /// A file from before the Phase 2 columns is kept under another name, not appended to.
    #[test]
    fn an_old_file_with_fewer_columns_is_moved_aside() {
        let p = temp_path("old-header");
        let old = "node_id,wall_ts_us,queue_len,cpu_pct,service_ms,load_score\n2,1,0,0.0,0.00,0.000\n";
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, old).unwrap();
        open(&p).unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), format!("{HEADER}\n")); // a new file
        let dir = p.parent().unwrap();
        let kept: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("node_metrics.old-"))
            .collect();
        assert_eq!(kept.len(), 1, "the old file should be kept once");
        assert_eq!(std::fs::read_to_string(kept[0].path()).unwrap(), old);
        let _ = std::fs::remove_file(kept[0].path());
    }

    /// Real readings: this test process uses some memory, and two samples give sane rates.
    #[test]
    fn the_sampler_reads_memory_and_a_network_rate() {
        let mut s = MachineSampler::new();
        std::thread::sleep(Duration::from_millis(50));
        let m = s.sample();
        assert!(m.mem_mb > 1.0, "memory {} MB", m.mem_mb);
        assert!(m.net_rx_kbps >= 0.0 && m.net_tx_kbps >= 0.0 && m.net_rx_kbps.is_finite());
    }
}
