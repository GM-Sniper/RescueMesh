//! Phase 2 metrics (owner: P6): reads the logs of one or more runs and prints the Phase 2 metrics
//! defined in docs/p6-phase2-log-format.md, per run and, for 2 runs or more, the mean and the
//! standard deviation across runs (grading: every measured scenario runs at least 3 times).
//!
//!   cargo run --release -p loadgen --bin phase2 -- results/sim-r1 results/sim-r2 results/sim-r3
//!
//! A run folder holds every log of that run, from every PC and node, in any subfolders (copy each
//! node's `logs/` into it, e.g. `results/sim-r1/node1/logs/`). Files are found by name:
//!   peer-calls*.csv          P5 and P1: peer calls (`in` / `out`) and cloud calls (`cloud`)
//!   dissemination*.csv       P6: messages started and received
//!   sim-*.csv                P6's simulator: one row per need
//!   leases*.csv              P2: owner-side lease events (when P2 writes it)
//!   offline*.csv             P3: notes and reconnect decisions (when P3 writes it)
//!   incidents*.csv           P1's client workflow (#101): incident -> cloud plan -> owner, per responder
//!   node_metrics-node*.csv   P6: CPU, memory, network, queue per node per second
//! Columns are found by name. Rows are kept when their `run_id` is the run's (`--run-id`, or the
//! folder name); node_metrics has no run_id, so its rows are kept inside the run's time window.
//!
//! Printed per run (each metric's raw definition is in the log-format doc):
//! - discovery query latency (client side: Query send to reply)
//! - peer delivery latency, by call (answered calls only), and the share of silent calls
//! - duplicate rate of Forward (repeats answered from P5's cache, and dissemination duplicates)
//! - forwarding overhead (copies per message, per client reached) and dissemination convergence
//! - the simulator's needs by outcome and the time to get a resource
//! - number and type of conflicts, and the offline reconciliation delay (when P2's / P3's logs exist)
//! - the client workflow (#102): Submit latency, time queued, share of plans naming client-owned
//!   resources, share granted by the recommended owner, fallback rate, plan-to-grant latency
//! - CPU, memory, network and queue use per node (mean and peak)
//! Cross-machine times (dissemination convergence) compare wall clocks: only as good as the lab's
//! clock sync. Every other latency is measured on one machine.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::Parser;

#[derive(Parser)]
#[command(about = "Phase 2 metrics from the run folders' logs, per run and mean ± std dev across runs")]
struct Args {
    /// One folder per run (e.g. results/sim-r1). Several = the same scenario repeated.
    #[arg(required = true)]
    runs: Vec<PathBuf>,
    /// Keep only rows with this run_id (default: each folder's name).
    #[arg(long)]
    run_id: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let mut all = Vec::new();
    for dir in &args.runs {
        let run_id = args.run_id.clone().unwrap_or_else(|| dir.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default());
        let logs = Logs::load(dir, &run_id).with_context(|| format!("reading {}", dir.display()))?;
        let m = compute(&logs);
        println!("== run {run_id} ({})", dir.display());
        println!("loadgen version: {}", logs.version());
        if logs.versions.values().collect::<std::collections::BTreeSet<_>>().len() > 1 {
            println!("WARNING: this run's PCs ran different loadgen versions; its numbers mix two versions");
        }
        let settings = logs.settings();
        if let Some(s) = &settings {
            println!("simulator: {s}");
            if s.contains('/') {
                println!("WARNING: this run's PCs ran the simulator with different settings");
            }
        }
        print_run(&m, &logs);
        all.push((run_id, m, logs.version(), settings));
    }
    if all.len() > 1 {
        let versions: std::collections::BTreeSet<&str> = all.iter().map(|(_, _, v, _)| v.as_str()).collect();
        if versions.len() > 1 {
            println!("WARNING: the runs below were produced by different loadgen versions ({}): not the same conditions (issue #81)", versions.into_iter().collect::<Vec<_>>().join(", "));
        }
        let settings: std::collections::BTreeSet<&str> = all.iter().filter_map(|(_, _, _, s)| s.as_deref()).collect();
        if settings.len() > 1 {
            println!("WARNING: the runs below used different simulator settings: not the same conditions");
            for s in settings {
                println!("  {s}");
            }
        }
        let runs: Vec<(String, Metrics)> = all.into_iter().map(|(r, m, _, _)| (r, m)).collect();
        print_across(&runs);
    }
    Ok(())
}

// ---------- reading ----------

/// One CSV: its header and rows, read by column name.
#[derive(Default, Clone)]
struct Table {
    cols: HashMap<String, usize>,
    rows: Vec<Vec<String>>,
}

impl Table {
    fn parse(text: &str) -> anyhow::Result<Table> {
        let mut lines = text.lines();
        let header = lines.next().context("empty file")?;
        let cols = header.split(',').enumerate().map(|(i, c)| (c.trim().to_string(), i)).collect();
        let rows = lines.filter(|l| !l.trim().is_empty()).map(split).collect();
        Ok(Table { cols, rows })
    }

    /// Adds another file's rows. Columns are matched by name, so files of different versions mix.
    fn extend(&mut self, other: Table) {
        if self.cols.is_empty() {
            *self = other;
            return;
        }
        let names: Vec<(String, usize)> = self.cols.iter().map(|(n, i)| (n.clone(), *i)).collect();
        for row in other.rows {
            let mut out = vec![String::new(); self.cols.len()];
            for (name, i) in &names {
                if let Some(&j) = other.cols.get(name) {
                    out[*i] = row.get(j).cloned().unwrap_or_default();
                }
            }
            self.rows.push(out);
        }
    }

    fn get<'a>(&self, row: &'a [String], col: &str) -> &'a str {
        self.cols.get(col).and_then(|&i| row.get(i)).map_or("", |s| s.as_str())
    }

    fn num(&self, row: &[String], col: &str) -> Option<f64> {
        self.get(row, col).parse().ok()
    }

    fn keep(&mut self, f: impl Fn(&Table, &[String]) -> bool) {
        let rows = std::mem::take(&mut self.rows);
        self.rows = rows.into_iter().filter(|r| f(self, r)).collect();
    }
}

/// Splits one CSV line; a field in double quotes may hold a comma (P5's log quotes such fields).
fn split(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let (mut cur, mut quoted) = (String::new(), false);
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                cur.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            ',' if !quoted => out.push(std::mem::take(&mut cur)),
            _ => cur.push(c),
        }
    }
    out.push(cur);
    out
}

/// Every log of one run.
#[derive(Default)]
struct Logs {
    peer: Table,
    diss: Table,
    sim: Table,
    leases: Table,
    offline: Table,
    /// P1's client workflow (#101): one row per responder of each incident, from the simulator
    /// (`incidents-<pc>.csv`) or the peer program (`incidents-<client>.csv`).
    incidents: Table,
    /// Phase 2 fixes: each client's zone (`clients-<pc>.csv`), for dissemination coverage.
    clients: Table,
    /// node_id -> that node's rows.
    nodes: BTreeMap<String, Table>,
    files: usize,
    /// meta file name -> the `git_commit` it records (the simulator's and loadgen's meta files):
    /// which loadgen version produced the run's numbers (issue #81).
    versions: BTreeMap<String, String>,
    /// sim-meta file name -> the simulator settings it records (`clients`, `hop_limit`, ...).
    sim_meta: BTreeMap<String, BTreeMap<String, String>>,
}

/// The simulator settings that make two runs different conditions (issue #104: compare only runs
/// under the same conditions). `clients` is summed over the PCs; the rest must agree.
const SIM_SETTINGS: [&str; 6] = ["flow", "hop_limit", "fanout", "offline_every_ms", "need_every_ms", "owner_share"];

impl Logs {
    /// The run's simulator settings, e.g. "300 clients on 3 PCs, hop_limit 3, fanout 3, ...";
    /// None without simulator meta files. A setting that differs between PCs is shown as "a/b".
    /// Meta files from before `--hop-limit` have no hop_limit or fanout: those were always 3.
    fn settings(&self) -> Option<String> {
        if self.sim_meta.is_empty() {
            return None;
        }
        let clients: u64 = self.sim_meta.values().filter_map(|m| m.get("clients")?.parse::<u64>().ok()).sum();
        let mut parts = vec![format!("{clients} clients on {} PC(s)", self.sim_meta.len())];
        for key in SIM_SETTINGS {
            // Meta files from before these flags: the values those runs used.
            let default = match key {
                "hop_limit" | "fanout" => Some("3".to_string()),
                "flow" => Some("direct".to_string()),
                _ => None,
            };
            let vals: std::collections::BTreeSet<String> =
                self.sim_meta.values().filter_map(|m| m.get(key).cloned().or_else(|| default.clone())).collect();
            if !vals.is_empty() {
                parts.push(format!("{key} {}", vals.into_iter().collect::<Vec<_>>().join("/")));
            }
        }
        Some(parts.join(", "))
    }
}

impl Logs {
    /// The distinct loadgen versions of this run, e.g. "54f5e51", or "unknown" without meta files.
    fn version(&self) -> String {
        let set: std::collections::BTreeSet<&str> = self.versions.values().map(String::as_str).collect();
        if set.is_empty() { "unknown (no meta files in the run folder)".into() } else { set.into_iter().collect::<Vec<_>>().join(" + ") }
    }
}

impl Logs {
    fn load(dir: &Path, run_id: &str) -> anyhow::Result<Logs> {
        if !dir.is_dir() {
            bail!("not a folder");
        }
        let mut logs = Logs::default();
        let mut paths = Vec::new();
        collect(dir, &mut paths)?;
        for p in paths {
            let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
            if name.ends_with(".txt") {
                // sim-meta-<pc>.txt (simulator) or <run>.meta.txt (loadgen): keep the commit.
                let text = fs::read_to_string(&p)?;
                if let Some(c) = text.lines().find_map(|l| l.strip_prefix("git_commit: ")) {
                    logs.versions.insert(name.clone(), c.trim().to_string());
                }
                if name.starts_with("sim-meta") {
                    let fields = text.lines().filter_map(|l| l.split_once(": ")).map(|(k, v)| (k.trim().to_string(), v.trim().to_string()));
                    logs.sim_meta.insert(name, fields.collect());
                }
                continue;
            }
            let slot = if name.starts_with("peer-calls") {
                &mut logs.peer
            } else if name.starts_with("dissemination") {
                &mut logs.diss
            } else if name.starts_with("sim-") {
                &mut logs.sim
            } else if name.starts_with("leases") {
                &mut logs.leases
            } else if name.starts_with("offline") {
                &mut logs.offline
            } else if name.starts_with("incidents") {
                &mut logs.incidents
            } else if name.starts_with("clients-") {
                &mut logs.clients
            } else if name.starts_with("node_metrics-node") && !name.contains(".old-") {
                let text = fs::read_to_string(&p)?;
                let t = Table::parse(&text).with_context(|| p.display().to_string())?;
                let node = name.trim_start_matches("node_metrics-node").trim_end_matches(".csv").to_string();
                logs.nodes.entry(node).or_default().extend(t);
                logs.files += 1;
                continue;
            } else {
                continue;
            };
            let text = fs::read_to_string(&p)?;
            slot.extend(Table::parse(&text).with_context(|| p.display().to_string())?);
            logs.files += 1;
        }
        for t in [&mut logs.peer, &mut logs.diss, &mut logs.sim, &mut logs.leases, &mut logs.offline, &mut logs.incidents, &mut logs.clients] {
            t.keep(|t, r| t.get(r, "run_id") == run_id);
        }
        // node_metrics has no run_id: keep its rows inside the run's time window (first to last
        // row of the client logs), so a node file that holds several runs gives only this one.
        let ts: Vec<f64> = [&logs.peer, &logs.diss, &logs.sim]
            .iter()
            .flat_map(|t| t.rows.iter().filter_map(move |r| t.num(r, "wall_ts_us")))
            .collect();
        if let (Some(lo), Some(hi)) = (ts.iter().cloned().reduce(f64::min), ts.iter().cloned().reduce(f64::max)) {
            for t in logs.nodes.values_mut() {
                t.keep(|t, r| t.num(r, "wall_ts_us").is_some_and(|w| (lo..=hi).contains(&w)));
            }
        }
        Ok(logs)
    }
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for e in fs::read_dir(dir)? {
        let p = e?.path();
        if p.is_dir() {
            collect(&p, out)?;
        } else if p.extension().is_some_and(|x| x == "csv" || x == "txt") {
            out.push(p);
        }
    }
    Ok(())
}

// ---------- the metrics ----------

/// One distribution, in ms.
#[derive(Debug, Clone, Default, PartialEq)]
struct Dist {
    n: usize,
    mean: f64,
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

impl Dist {
    fn of(mut v: Vec<f64>) -> Option<Dist> {
        if v.is_empty() {
            return None;
        }
        v.sort_by(|a, b| a.total_cmp(b));
        Some(Dist {
            n: v.len(),
            mean: v.iter().sum::<f64>() / v.len() as f64,
            p50: percentile(&v, 50.0),
            p95: percentile(&v, 95.0),
            p99: percentile(&v, 99.0),
            max: v[v.len() - 1],
        })
    }
}

/// Nearest rank, as in `stats` (the Step A plan's method).
fn percentile(sorted: &[f64], p: f64) -> f64 {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// One node's use over the run.
#[derive(Debug, Clone, Default, PartialEq)]
struct NodeUse {
    samples: usize,
    cpu: (f64, f64), // (mean, peak)
    mem_mb: (f64, f64),
    rx_kbps: (f64, f64),
    tx_kbps: (f64, f64),
    queue: (f64, f64),
}

#[derive(Debug, Default)]
struct Metrics {
    discovery: Option<Dist>,
    /// call -> latency of answered calls
    peer: BTreeMap<String, Dist>,
    peer_out: usize,
    peer_silent: usize,
    forward_in: usize,
    forward_repeats: usize,
    diss_receives: usize,
    diss_duplicates: usize,
    messages: usize,
    copies_per_message: Option<f64>,
    copies_per_reached: Option<f64>,
    /// Phase 2 fixes: per message, the share (%) of the origin zone's other clients it reached.
    coverage: Option<Dist>,
    /// Messages that reached every other client of their zone.
    full_coverage: usize,
    /// The 5th percentile of `coverage` (the worst-covered messages).
    coverage_p5: Option<f64>,
    convergence: Option<Dist>,
    /// outcome -> count
    needs: BTreeMap<String, usize>,
    acquire: Option<Dist>,
    has_leases: bool,
    conflicts: usize,
    conflict_types: BTreeMap<String, usize>,
    has_offline: bool,
    offline_in_reconciliation: usize,
    /// P3's reason label (first part of `detail`) -> IN_RECONCILIATION verdicts with it
    offline_types: BTreeMap<String, usize>,
    reconciliation: Option<Dist>,
    nodes: BTreeMap<String, NodeUse>,
    /// The client workflow (#101, #102); see `IncidentMetrics`.
    incidents: Option<IncidentMetrics>,
}

/// The client workflow's metrics (#102), from the `incidents` log (one row per responder).
#[derive(Debug, Default, PartialEq)]
struct IncidentMetrics {
    /// Incidents reported (offline ones, which sent nothing, left out).
    incidents: usize,
    /// via -> incidents: cloud, peers_only (cloud unreachable), queued_too_long.
    by_via: BTreeMap<String, usize>,
    /// Submit latency: the first Submit that brought an answer, one per incident.
    submit: Option<Dist>,
    /// Time queued, for the incidents that were queued (resent with the same request_id).
    queued: Option<Dist>,
    /// Incidents with a cloud plan, and how many of those plans name a client owner.
    plans: usize,
    plans_naming_owners: usize,
    /// Responders naming a client owner, and how each one ended.
    owned: usize,
    granted_by_recommended: usize,
    fallback: usize,
    /// From the plan's arrival until a client-owned responder was granted (recommended or fallback).
    plan_to_grant: Option<Dist>,
}

/// The `incidents` log (P1's format, #101):
/// `run_id,client_id,incident_id,request_id,category,severity,via,plan_us,queued_ms,slot,
///  recommended_owner,recommended_resource,outcome,granted_owner,granted_resource,fallback,
///  plan_to_done_us,wall_ts_us`, one row per responder (slot 0 = no responders).
fn incident_metrics(t: &Table) -> Option<IncidentMetrics> {
    if t.cols.is_empty() {
        return None;
    }
    let mut m = IncidentMetrics::default();
    let (mut submit, mut queued, mut plan_to_grant) = (Vec::new(), Vec::new(), Vec::new());
    // incident -> (via, plan_us, queued_ms, names a client owner)
    let mut seen: BTreeMap<String, (String, Option<f64>, Option<f64>, bool)> = BTreeMap::new();
    for r in &t.rows {
        let via = t.get(r, "via");
        if via == "offline" {
            continue;
        }
        let key = format!("{}/{}", t.get(r, "client_id"), t.get(r, "incident_id"));
        let owner = t.num(r, "recommended_owner").unwrap_or(0.0);
        let entry = seen.entry(key).or_insert_with(|| (via.to_string(), t.num(r, "plan_us"), t.num(r, "queued_ms"), false));
        if owner > 0.0 {
            entry.3 = true;
            m.owned += 1;
            let granted = t.get(r, "outcome") == "granted";
            let fallback = t.get(r, "fallback") == "true";
            if granted && !fallback {
                m.granted_by_recommended += 1;
            }
            if granted && fallback {
                m.fallback += 1;
            }
            if granted {
                plan_to_grant.extend(t.num(r, "plan_to_done_us").map(|v| v / 1000.0));
            }
        }
    }
    for (via, plan_us, queued_ms, owned) in seen.into_values() {
        m.incidents += 1;
        *m.by_via.entry(via.clone()).or_default() += 1;
        submit.extend(plan_us.filter(|v| *v > 0.0).map(|v| v / 1000.0));
        queued.extend(queued_ms.filter(|v| *v > 0.0));
        if via == "cloud" {
            m.plans += 1;
            m.plans_naming_owners += usize::from(owned);
        }
    }
    m.submit = Dist::of(submit);
    m.queued = Dist::of(queued);
    m.plan_to_grant = Dist::of(plan_to_grant);
    Some(m)
}

fn compute(l: &Logs) -> Metrics {
    let mut m = Metrics::default();
    let us_to_ms = |v: f64| v / 1000.0;

    // Discovery query latency (client side) and peer delivery latency, from the call log.
    let p = &l.peer;
    let mut discovery = Vec::new();
    let mut by_call: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for r in &p.rows {
        let (dir, call, result) = (p.get(r, "direction"), p.get(r, "call"), p.get(r, "result"));
        let lat = p.num(r, "latency_us").map(us_to_ms);
        match dir {
            "cloud" if call == "Query" && result == "OK" => discovery.extend(lat),
            "out" => {
                m.peer_out += 1;
                if result == "SILENT" {
                    m.peer_silent += 1;
                } else if result != "DISCONNECTED" && !result.starts_with("FAILED") {
                    by_call.entry(call.to_string()).or_default().extend(lat);
                }
            }
            "in" if call == "Forward" => {
                m.forward_in += 1;
                if matches!(p.get(r, "repeat"), "1" | "true") {
                    m.forward_repeats += 1;
                }
            }
            _ => {}
        }
    }
    m.discovery = Dist::of(discovery);
    m.peer = by_call.into_iter().filter_map(|(c, v)| Dist::of(v).map(|d| (c, d))).collect();

    // Dissemination: duplicates, overhead per message, convergence per message.
    let d = &l.diss;
    #[derive(Default)]
    struct Msg {
        origin_ts: Option<f64>,
        last_new: Option<f64>,
        copies: f64,
        reached: HashSet<String>,
        origin: String,
    }
    let mut msgs: HashMap<String, Msg> = HashMap::new();
    for r in &d.rows {
        let msg = msgs.entry(d.get(r, "message_id").to_string()).or_default();
        msg.copies += d.num(r, "forwarded_to").unwrap_or(0.0);
        let ts = d.num(r, "wall_ts_us");
        match (d.get(r, "event"), d.get(r, "result")) {
            ("originate", _) => {
                msg.origin_ts = ts;
                msg.origin = d.get(r, "client_id").to_string();
            }
            ("receive", "new") => {
                m.diss_receives += 1;
                msg.reached.insert(d.get(r, "client_id").to_string());
                if let Some(t) = ts {
                    msg.last_new = Some(msg.last_new.map_or(t, |prev: f64| prev.max(t)));
                }
            }
            ("receive", "duplicate") => {
                m.diss_receives += 1;
                m.diss_duplicates += 1;
            }
            ("receive", _) => m.diss_receives += 1,
            _ => {}
        }
    }
    let started: Vec<&Msg> = msgs.values().filter(|x| x.origin_ts.is_some()).collect();
    m.messages = started.len();
    if !started.is_empty() {
        m.copies_per_message = Some(started.iter().map(|x| x.copies).sum::<f64>() / started.len() as f64);
        let reached: usize = started.iter().map(|x| x.reached.len()).sum();
        if reached > 0 {
            m.copies_per_reached = Some(started.iter().map(|x| x.copies).sum::<f64>() / reached as f64);
        }
    }
    // Coverage: the origin's zone members (from clients-<pc>.csv) other than the origin.
    let c = &l.clients;
    let zone_of: HashMap<String, (String, String)> =
        c.rows.iter().map(|r| (c.get(r, "client_id").to_string(), (c.get(r, "zone_x").to_string(), c.get(r, "zone_y").to_string()))).collect();
    let mut zone_size: HashMap<(String, String), usize> = HashMap::new();
    for z in zone_of.values() {
        *zone_size.entry(z.clone()).or_default() += 1;
    }
    let mut coverage = Vec::new();
    for x in &started {
        let Some(z) = zone_of.get(&x.origin) else { continue };
        let others = zone_size.get(z).copied().unwrap_or(1).saturating_sub(1);
        if others == 0 {
            continue; // alone in its zone: nobody to reach
        }
        let reached = x.reached.iter().filter(|id| *id != &x.origin && zone_of.get(*id) == Some(z)).count();
        if reached >= others {
            m.full_coverage += 1;
        }
        coverage.push(100.0 * reached.min(others) as f64 / others as f64);
    }
    if !coverage.is_empty() {
        let mut sorted = coverage.clone();
        sorted.sort_by(f64::total_cmp);
        m.coverage_p5 = Some(sorted[(sorted.len() - 1) * 5 / 100]);
    }
    m.coverage = Dist::of(coverage);
    m.convergence = Dist::of(
        started.iter().filter_map(|x| Some(us_to_ms((x.last_new? - x.origin_ts?).max(0.0)))).collect(),
    );

    // The simulator's needs.
    let s = &l.sim;
    let mut acquire = Vec::new();
    for r in &s.rows {
        *m.needs.entry(s.get(r, "outcome").to_string()).or_default() += 1;
        if s.get(r, "outcome") == "granted" {
            acquire.extend(s.num(r, "latency_us").map(us_to_ms));
        }
    }
    m.acquire = Dist::of(acquire);

    // Conflicts (P2's leases log): distinct leases with STALE or IN_RECONCILIATION, by type.
    let ls = &l.leases;
    m.has_leases = !ls.cols.is_empty();
    let mut conflicted: HashMap<String, String> = HashMap::new();
    for r in &ls.rows {
        let ev = ls.get(r, "event");
        if ev == "STALE" || ev == "IN_RECONCILIATION" {
            let ty = match ls.get(r, "conflict_type") {
                "" => ev.to_lowercase(),
                t => t.to_string(),
            };
            conflicted.entry(ls.get(r, "lease_id").to_string()).or_insert(ty);
        }
    }
    m.conflicts = conflicted.len();
    for ty in conflicted.into_values() {
        *m.conflict_types.entry(ty).or_default() += 1;
    }

    // Offline (P3's log): IN_RECONCILIATION verdicts, and per reconnect the time from
    // `reconnected` to the client's last `decided` row before it goes offline again.
    let o = &l.offline;
    m.has_offline = !o.cols.is_empty();
    let mut per_client: HashMap<String, Vec<(f64, String, String)>> = HashMap::new();
    for r in &o.rows {
        if o.get(r, "event") == "decided" && o.get(r, "verdict") == "IN_RECONCILIATION" {
            // P3 puts the reason label first in `detail`: taken_back, lease_ended, stale_version.
            let label = o.get(r, "detail").split(';').next().unwrap_or("").trim();
            *m.offline_types.entry(if label.is_empty() { "unlabelled".into() } else { label.to_string() }).or_default() += 1;
        }
        if let Some(ts) = o.num(r, "wall_ts_us") {
            per_client
                .entry(o.get(r, "client_id").to_string())
                .or_default()
                .push((ts, o.get(r, "event").to_string(), o.get(r, "verdict").to_string()));
        }
    }
    let mut delays = Vec::new();
    for mut evs in per_client.into_values() {
        evs.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut open: Option<(f64, Option<f64>)> = None; // (reconnected at, last decision)
        for (ts, ev, verdict) in evs {
            if ev == "decided" && verdict == "IN_RECONCILIATION" {
                m.offline_in_reconciliation += 1;
            }
            match ev.as_str() {
                "reconnected" => {
                    if let Some((at, Some(last))) = open.take() {
                        delays.push(us_to_ms(last - at));
                    }
                    open = Some((ts, None));
                }
                "decided" => {
                    if let Some((_, last)) = open.as_mut() {
                        *last = Some(ts);
                    }
                }
                "logged_offline" => {
                    if let Some((at, Some(last))) = open.take() {
                        delays.push(us_to_ms(last - at));
                    }
                }
                _ => {}
            }
        }
        if let Some((at, Some(last))) = open {
            delays.push(us_to_ms(last - at));
        }
    }
    m.reconciliation = Dist::of(delays);
    m.incidents = incident_metrics(&l.incidents);

    // Node use.
    for (node, t) in &l.nodes {
        let col = |c: &str| -> (f64, f64) {
            let v: Vec<f64> = t.rows.iter().filter_map(|r| t.num(r, c)).collect();
            if v.is_empty() {
                (0.0, 0.0)
            } else {
                (v.iter().sum::<f64>() / v.len() as f64, v.iter().cloned().fold(f64::MIN, f64::max))
            }
        };
        m.nodes.insert(
            node.clone(),
            NodeUse {
                samples: t.rows.len(),
                cpu: col("cpu_pct"),
                mem_mb: col("mem_mb"),
                rx_kbps: col("net_rx_kbps"),
                tx_kbps: col("net_tx_kbps"),
                queue: col("queue_len"),
            },
        );
    }
    m
}

// ---------- printing ----------

fn dist(d: &Option<Dist>) -> String {
    match d {
        Some(d) => format!("n {}, mean {:.2} ms, p50 {:.2}, p95 {:.2}, p99 {:.2}, max {:.2}", d.n, d.mean, d.p50, d.p95, d.p99, d.max),
        None => "n/a (no rows)".into(),
    }
}

fn pct(a: usize, b: usize) -> String {
    if b == 0 { "n/a".into() } else { format!("{:.2}% ({a} of {b})", 100.0 * a as f64 / b as f64) }
}

fn print_run(m: &Metrics, l: &Logs) {
    println!("files read: {}", l.files);
    println!("discovery query latency (client Query): {}", dist(&m.discovery));
    println!("peer delivery latency (answered calls, by call):");
    if m.peer.is_empty() {
        println!("  n/a (no answered peer calls)");
    }
    for (call, d) in &m.peer {
        println!("  {call:<16} {}", dist(&Some(d.clone())));
    }
    println!("silent peer calls: {}", pct(m.peer_silent, m.peer_out));
    println!(
        "duplicate rate (Forward): {} answered from the transport's cache; dissemination duplicates {}",
        pct(m.forward_repeats, m.forward_in),
        pct(m.diss_duplicates, m.diss_receives)
    );
    let f = |x: Option<f64>| x.map_or("n/a".into(), |v| format!("{v:.2}"));
    println!(
        "forwarding overhead: {} messages; {} copies per message, {} copies per client reached",
        m.messages,
        f(m.copies_per_message),
        f(m.copies_per_reached)
    );
    match &m.coverage {
        Some(cov) => println!(
            "dissemination coverage (% of the origin zone's other clients reached, per message): mean {:.2}%, p5 {:.2}%, p50 {:.2}%; full coverage {}",
            cov.mean,
            m.coverage_p5.unwrap_or(0.0),
            cov.p50,
            pct(m.full_coverage, cov.n)
        ),
        None => println!("dissemination coverage: n/a (no clients-<pc>.csv: runs before the Phase 2 fixes)"),
    }
    println!("dissemination convergence (originate to last new receive; cross-machine clocks): {}", dist(&m.convergence));
    let total: usize = m.needs.values().sum();
    let needs: Vec<String> = m.needs.iter().map(|(k, v)| format!("{k} {v}")).collect();
    println!("needs (simulator): {total}{}", if needs.is_empty() { String::new() } else { format!(": {}", needs.join(", ")) });
    println!("time to a resource (granted needs): {}", dist(&m.acquire));
    if m.has_leases {
        let types: Vec<String> = m.conflict_types.iter().map(|(k, v)| format!("{k} {v}")).collect();
        println!("conflicts: {} leases{}", m.conflicts, if types.is_empty() { String::new() } else { format!(" ({})", types.join(", ")) });
    } else {
        println!("conflicts: n/a (no leases log yet: P2)");
    }
    if m.has_offline {
        let types: Vec<String> = m.offline_types.iter().map(|(k, v)| format!("{k} {v}")).collect();
        println!(
            "offline reconciliation delay: {}; IN_RECONCILIATION verdicts {}{}",
            dist(&m.reconciliation),
            m.offline_in_reconciliation,
            if types.is_empty() { String::new() } else { format!(" ({})", types.join(", ")) }
        );
    } else {
        println!("offline reconciliation delay: n/a (no offline log yet: P3)");
    }
    match &m.incidents {
        None => println!("client workflow (incident -> cloud plan -> owner): n/a (no incidents log)"),
        Some(i) => {
            let via: Vec<String> = i.by_via.iter().map(|(k, v)| format!("{k} {v}")).collect();
            println!("client workflow: {} incidents ({})", i.incidents, via.join(", "));
            println!("  Submit latency (first answer): {}", dist(&i.submit));
            println!("  time queued (queued incidents): {}", dist(&i.queued));
            println!("  plans naming client-owned resources: {}", pct(i.plans_naming_owners, i.plans));
            println!("  client-owned responders granted by the recommended owner: {}", pct(i.granted_by_recommended, i.owned));
            println!("  fallback rate (granted by another owner): {}", pct(i.fallback, i.owned));
            println!("  plan-to-grant latency (client-owned responders granted): {}", dist(&i.plan_to_grant));
        }
    }
    if m.nodes.is_empty() {
        println!("node use: n/a (no node_metrics files in the run folder)");
    }
    for (node, u) in &m.nodes {
        println!(
            "node {node} use ({} s): cpu {:.1}% (peak {:.1}), mem {:.1} MB (peak {:.1}), rx {:.1} kbit/s (peak {:.1}), tx {:.1} kbit/s (peak {:.1}), queue {:.2} (peak {:.0})",
            u.samples, u.cpu.0, u.cpu.1, u.mem_mb.0, u.mem_mb.1, u.rx_kbps.0, u.rx_kbps.1, u.tx_kbps.0, u.tx_kbps.1, u.queue.0, u.queue.1
        );
    }
    println!();
}

/// The headline numbers of a run, for the mean ± std dev across runs.
fn headlines(m: &Metrics) -> Vec<(&'static str, Option<f64>)> {
    let ratio = |a: usize, b: usize| (b > 0).then(|| 100.0 * a as f64 / b as f64);
    let total: usize = m.needs.values().sum();
    vec![
        ("discovery p50 ms", m.discovery.as_ref().map(|d| d.p50)),
        ("discovery p95 ms", m.discovery.as_ref().map(|d| d.p95)),
        ("peer latency p50 ms (all calls)", {
            let all: Vec<f64> = m.peer.values().map(|d| d.p50).collect();
            (!all.is_empty()).then(|| all.iter().sum::<f64>() / all.len() as f64)
        }),
        ("silent peer calls %", ratio(m.peer_silent, m.peer_out)),
        ("Forward duplicate rate %", ratio(m.forward_repeats, m.forward_in)),
        ("copies per message", m.copies_per_message),
        ("dissemination convergence p50 ms", m.convergence.as_ref().map(|d| d.p50)),
        ("dissemination coverage mean %", m.coverage.as_ref().map(|d| d.mean)),
        ("needs granted %", ratio(*m.needs.get("granted").unwrap_or(&0), total)),
        ("conflicts", m.has_leases.then_some(m.conflicts as f64)),
        ("offline IN_RECONCILIATION", m.has_offline.then_some(m.offline_in_reconciliation as f64)),
        ("reconciliation delay p50 ms", m.reconciliation.as_ref().map(|d| d.p50)),
        ("node cpu mean %", {
            let v: Vec<f64> = m.nodes.values().map(|u| u.cpu.0).collect();
            (!v.is_empty()).then(|| v.iter().sum::<f64>() / v.len() as f64)
        }),
        ("node mem mean MB", {
            let v: Vec<f64> = m.nodes.values().map(|u| u.mem_mb.0).collect();
            (!v.is_empty()).then(|| v.iter().sum::<f64>() / v.len() as f64)
        }),
        ("Submit latency p50 ms", m.incidents.as_ref().and_then(|i| i.submit.as_ref().map(|d| d.p50))),
        ("Submit latency p95 ms", m.incidents.as_ref().and_then(|i| i.submit.as_ref().map(|d| d.p95))),
        ("plans naming client owners %", m.incidents.as_ref().and_then(|i| ratio(i.plans_naming_owners, i.plans))),
        ("granted by recommended owner %", m.incidents.as_ref().and_then(|i| ratio(i.granted_by_recommended, i.owned))),
        ("fallback rate %", m.incidents.as_ref().and_then(|i| ratio(i.fallback, i.owned))),
        ("plan-to-grant p50 ms", m.incidents.as_ref().and_then(|i| i.plan_to_grant.as_ref().map(|d| d.p50))),
    ]
}

/// Mean and sample standard deviation (n - 1).
fn mean_sd(v: &[f64]) -> (f64, f64) {
    let n = v.len() as f64;
    let mean = v.iter().sum::<f64>() / n;
    let sd = if v.len() > 1 { (v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0)).sqrt() } else { 0.0 };
    (mean, sd)
}

fn print_across(runs: &[(String, Metrics)]) {
    println!("== across {} runs: mean ± standard deviation (only runs under the same conditions belong together)", runs.len());
    let names: Vec<&str> = headlines(&runs[0].1).iter().map(|(n, _)| *n).collect();
    for (i, name) in names.iter().enumerate() {
        let vals: Vec<f64> = runs.iter().filter_map(|(_, m)| headlines(m)[i].1).collect();
        if vals.is_empty() {
            println!("  {name:<34} n/a");
            continue;
        }
        let (mean, sd) = mean_sd(&vals);
        let missing = runs.len() - vals.len();
        let note = if missing > 0 { format!("  ({missing} run(s) without this metric)") } else { String::new() };
        println!("  {name:<34} {mean:.2} ± {sd:.2}  over {} runs{note}", vals.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn logs(peer: &str, diss: &str, sim: &str, leases: &str, offline: &str) -> Logs {
        let t = |s: &str| if s.is_empty() { Table::default() } else { Table::parse(s).unwrap() };
        Logs { peer: t(peer), diss: t(diss), sim: t(sim), leases: t(leases), offline: t(offline), ..Default::default() }
    }

    const PEER: &str = "run_id,client_id,direction,call,peer_client,peer_addr,message_id,result,repeat,latency_us,wall_ts_us\n\
        r,10001,cloud,Query,1,a,q1,OK,0,2000,1\n\
        r,10001,cloud,Query,2,a,q2,OK,0,4000,2\n\
        r,10001,cloud,Register,1,a,g1,OK,0,9000,3\n\
        r,10001,out,RequestResource,10002,b,m1,REFUSED_BUSY,0,3000,4\n\
        r,10001,out,RequestResource,10003,c,m2,SILENT,0,1000000,5\n\
        r,10001,out,Forward,10002,b,f1,OK,0,1000,6\n\
        r,10002,in,Forward,10001,x,f1,OK,0,10,7\n\
        r,10003,in,Forward,10002,x,f1,OK,1,10,8\n";

    #[test]
    fn discovery_peer_latency_silence_and_duplicates() {
        let m = compute(&logs(PEER, "", "", "", ""));
        let d = m.discovery.unwrap();
        assert_eq!((d.n, d.mean, d.p50), (2, 3.0, 2.0)); // only the two Query rows, in ms
        assert_eq!(m.peer["RequestResource"].n, 1); // the silent call is not a delivery latency
        assert_eq!(m.peer["Forward"].p50, 1.0);
        assert_eq!((m.peer_silent, m.peer_out), (1, 3));
        assert_eq!((m.forward_repeats, m.forward_in), (1, 2)); // 50%
    }

    #[test]
    fn dissemination_overhead_and_convergence() {
        // m1: started by 10001 (2 copies), 10002 forwards 2, 10003 forwards 0, 10004 gets a duplicate.
        let diss = "run_id,client_id,event,message_id,origin,kind,hops_left,from_client,result,forwarded_to,wall_ts_us\n\
            r,10001,originate,m1,10001,incident_summary,2,0,new,2,1000000\n\
            r,10002,receive,m1,10001,incident_summary,2,0,new,2,1004000\n\
            r,10003,receive,m1,10001,incident_summary,2,0,new,0,1010000\n\
            r,10004,receive,m1,10001,incident_summary,1,0,duplicate,0,1012000\n";
        let m = compute(&logs("", diss, "", "", ""));
        assert_eq!(m.messages, 1);
        assert_eq!(m.copies_per_message, Some(4.0));
        assert_eq!(m.copies_per_reached, Some(2.0)); // 4 copies, 2 clients reached
        assert_eq!(m.convergence.unwrap().p50, 10.0); // 1.010 s - 1.000 s, the duplicate does not count
        assert_eq!((m.diss_duplicates, m.diss_receives), (1, 3));
    }

    /// Phase 2 fixes: coverage = the share of the origin zone's other clients a message reached.
    #[test]
    fn dissemination_coverage_counts_the_origin_zone_only() {
        let diss = "run_id,client_id,event,message_id,origin,kind,hops_left,from_client,result,forwarded_to,wall_ts_us\n\
            r,10001,originate,m1,10001,incident_summary,2,0,new,2,1000000\n\
            r,10002,receive,m1,10001,incident_summary,2,0,new,0,1004000\n\
            r,10003,receive,m1,10001,incident_summary,2,0,new,0,1004000\n\
            r,10009,receive,m1,10001,incident_summary,2,0,new,0,1004000\n\
            r,10002,originate,m2,10002,incident_summary,2,0,new,3,2000000\n\
            r,10001,receive,m2,10002,incident_summary,2,0,new,0,2004000\n\
            r,10003,receive,m2,10002,incident_summary,2,0,new,0,2004000\n\
            r,10004,receive,m2,10002,incident_summary,2,0,new,0,2004000\n";
        // Zone (0,0): 10001-10004 (3 others each); 10009 is elsewhere and does not count.
        let clients = "run_id,client_id,zone_x,zone_y,wall_ts_us\n\
            r,10001,0,0,1\nr,10002,0,0,1\nr,10003,0,0,1\nr,10004,0,0,1\nr,10009,4,4,1\n";
        let mut l = logs("", diss, "", "", "");
        l.clients = Table::parse(clients).unwrap();
        let m = compute(&l);
        let cov = m.coverage.unwrap();
        assert_eq!(cov.n, 2);
        assert!((cov.mean - (100.0 * 2.0 / 3.0 + 100.0) / 2.0).abs() < 1e-9, "m1 2 of 3, m2 3 of 3");
        assert_eq!(m.full_coverage, 1);
    }

    #[test]
    fn needs_conflicts_and_reconciliation_delay() {
        let sim = "run_id,client_id,incident_id,resource_type,urgency,outcome,owner,tried,silent,busy,latency_us,wall_ts_us\n\
            r,10001,1,ambulance,5,granted,10002,1,0,0,4000,1\n\
            r,10001,2,ambulance,5,none_available,0,2,1,1,9000,2\n";
        let leases = "run_id,owner,resource_id,lease_id,holder,version,event,conflict_type,urgency,message_id,wall_ts_us\n\
            r,10002,7,L1,10001,2,STALE,stale_renew,,m,1\n\
            r,10002,7,L1,10001,2,IN_RECONCILIATION,stale_renew,,m,2\n\
            r,10002,8,L2,10003,3,STALE,,,m,3\n\
            r,10002,8,L3,10003,1,GRANTED,,7,m,4\n";
        let offline = "run_id,client_id,event,item_id,peer_client,kind,verdict,detail,wall_ts_us\n\
            r,10001,logged_offline,1,10002,use,,,1000\n\
            r,10001,reconnected,,,,,,5000000\n\
            r,10001,decided,1,10002,use,kept,,5002000\n\
            r,10001,decided,2,10002,use,IN_RECONCILIATION,stale_version; lease L1; the owner moved on,5007000\n\
            r,10001,logged_offline,3,10002,use,,,9000000\n";
        let m = compute(&logs("", "", sim, leases, offline));
        assert_eq!((m.needs["granted"], m.needs["none_available"]), (1, 1));
        assert_eq!(m.acquire.unwrap().p50, 4.0); // granted needs only
        assert_eq!(m.conflicts, 2); // L1 once (two rows), L2; L3 is a normal grant
        assert_eq!((m.conflict_types["stale_renew"], m.conflict_types["stale"]), (1, 1));
        assert_eq!(m.reconciliation.unwrap().p50, 7.0); // reconnected -> last decision: 7 ms
        assert_eq!(m.offline_in_reconciliation, 1);
        assert_eq!(m.offline_types["stale_version"], 1); // the type: P3's label, first in `detail`
    }

    #[test]
    fn files_of_different_versions_merge_by_column_name() {
        let mut a = Table::parse("run_id,x,y\nr,1,2\n").unwrap();
        a.extend(Table::parse("y,run_id,z\n5,r,9\n").unwrap());
        assert_eq!(a.rows.len(), 2);
        assert_eq!((a.get(&a.rows[1], "y"), a.get(&a.rows[1], "x")), ("5", "")); // missing column = empty
    }

    /// Issue #81: a run's numbers carry the loadgen version from its meta files.
    #[test]
    fn the_run_version_comes_from_the_meta_files() {
        let dir = std::env::temp_dir().join(format!("rescuemesh-phase2-version-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("logs")).unwrap();
        fs::write(dir.join("sim-meta-pc1.txt"), "run_id: r\ngit_commit: 54f5e51\n").unwrap();
        fs::write(dir.join("sim-meta-pc2.txt"), "run_id: r\ngit_commit: 54f5e51\n").unwrap();
        fs::write(dir.join("logs/sim-pc1.csv"), "run_id,client_id,outcome,latency_us,wall_ts_us\nr,10001,granted,5,1\n").unwrap();
        let logs = Logs::load(&dir, "r").unwrap();
        assert_eq!(logs.version(), "54f5e51"); // the same on both PCs: one version
        assert_eq!(logs.sim.rows.len(), 1);
        fs::write(dir.join("sim-meta-pc3.txt"), "git_commit: 1e3fb42-dirty\n").unwrap();
        assert_eq!(Logs::load(&dir, "r").unwrap().version(), "1e3fb42-dirty + 54f5e51");
        let _ = fs::remove_dir_all(&dir);
    }

    /// Issue #104: a run says its simulator settings, so hop limits 2, 3 and 4 never average together.
    #[test]
    fn the_run_settings_come_from_the_simulator_meta_files() {
        let dir = std::env::temp_dir().join(format!("rescuemesh-phase2-settings-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(Logs::load(&dir, "r").unwrap().settings(), None); // no simulator: nothing to say
        let meta = |clients, hops: &str| format!("git_commit: abc\nclients: {clients}\n{hops}fanout: 3\noffline_every_ms: 0\nneed_every_ms: 10000\nowner_share: 0.3\n");
        fs::write(dir.join("sim-meta-pc1.txt"), meta(100, "hop_limit: 2\n")).unwrap();
        fs::write(dir.join("sim-meta-pc2.txt"), meta(100, "hop_limit: 2\n")).unwrap();
        assert_eq!(
            Logs::load(&dir, "r").unwrap().settings().unwrap(),
            "200 clients on 2 PC(s), flow direct, hop_limit 2, fanout 3, offline_every_ms 0, need_every_ms 10000, owner_share 0.3"
        );
        fs::write(dir.join("sim-meta-pc3.txt"), meta(100, "")).unwrap(); // before --hop-limit: it was 3
        assert!(Logs::load(&dir, "r").unwrap().settings().unwrap().contains("hop_limit 2/3"));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #102: the client workflow's metrics from P1's incidents log (one row per responder).
    #[test]
    fn incident_metrics_count_plans_owners_and_fallbacks() {
        const H: &str = "run_id,client_id,incident_id,request_id,category,severity,via,plan_us,queued_ms,slot,recommended_owner,recommended_resource,outcome,granted_owner,granted_resource,fallback,plan_to_done_us,wall_ts_us
";
        let rows = [
            // incident 1: a plan naming owner 10002; the recommended owner grants (2 ms after the plan)
            "r,10001,1,a,Medical,5,cloud,4000,0,1,10002,7,granted,10002,7,false,2000,1",
            // incident 2: queued 1.5 s, then a plan naming 10003 and a cloud resource; 10003 refuses, 10004 grants
            "r,10001,2,b,Fire,8,cloud,3000,1500,1,10003,9,granted,10004,4,true,6000,2",
            "r,10001,2,b,Fire,8,cloud,3000,1500,2,0,3,cloud,,,false,0,2",
            // incident 3: a plan with a cloud resource only
            "r,10005,3,c,Rescue,2,cloud,5000,0,1,0,1,cloud,,,false,0,3",
            // incident 4: the cloud could not be reached; incident 5: offline, nothing sent (left out)
            "r,10005,4,d,Supply,3,peers_only,0,0,1,,,none_available,,,false,900,4",
            "r,10006,5,e,Supply,3,offline,0,0,0,,,no_plan,,,false,0,5",
        ];
        let t = Table::parse(&format!("{H}{}
", rows.join("
"))).unwrap();
        let m = incident_metrics(&t).unwrap();
        assert_eq!(m.incidents, 4);
        assert_eq!(m.by_via.get("cloud"), Some(&3));
        assert_eq!(m.by_via.get("peers_only"), Some(&1));
        assert_eq!((m.plans, m.plans_naming_owners), (3, 2)); // incidents 1 and 2 name a client owner
        assert_eq!((m.owned, m.granted_by_recommended, m.fallback), (2, 1, 1));
        assert_eq!(m.submit.as_ref().unwrap().n, 3); // incident 4 never got an answer
        assert_eq!(m.queued.as_ref().unwrap().max, 1500.0);
        assert_eq!(m.plan_to_grant.as_ref().unwrap().max, 6.0);
        assert!(incident_metrics(&Table::default()).is_none()); // no log: n/a, not zero
    }

    #[test]
    fn quoted_fields_keep_their_commas() {
        assert_eq!(split("a,\"b,c\",d"), vec!["a", "b,c", "d"]);
    }

    #[test]
    fn mean_and_sample_standard_deviation() {
        let (mean, sd) = mean_sd(&[2.0, 4.0, 6.0]);
        assert_eq!(mean, 4.0);
        assert!((sd - 2.0).abs() < 1e-9);
    }

    #[test]
    fn percentiles_use_the_nearest_rank() {
        let v: Vec<f64> = (1..=10).map(f64::from).collect();
        assert_eq!((percentile(&v, 50.0), percentile(&v, 95.0)), (5.0, 10.0));
    }
}
