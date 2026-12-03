//! Phase 1 metrics over repeated runs (owner: P6): the numbers of `stats`, `elections`,
//! `reliability` and `failover` for one or more run folders, and for 2 runs or more their mean and
//! standard deviation (grading: every measured scenario at least 3 times, mean and spread).
//!
//!   cargo run --release -p loadgen --bin phase1 -- results/std-r1 results/std-r2 results/std-r3
//!
//! It uses those four scripts' own code (included below as modules), so every number has exactly
//! the definition it has there and in DESIGN_LOG; this file only finds the files, picks each run's
//! headline numbers and averages them.
//!
//! A run folder holds that run's files, in any subfolders:
//!   the loadgen CSV(s): any CSV whose header starts with `run_id,timestamp,client_id,request_id`
//!                       (several = several client PCs of the same run; their rows are joined)
//!   <run>.meta.txt      loadgen's meta file: the version line (issue #81)
//!   elections-node*.csv the nodes' election logs (P3)
//!   faults-*.csv        the nodes' and the runner's fault logs (P5)
//! Rows are kept when their `run_id` is the run's (`--run-id`, or the folder name), so node logs
//! that hold several runs give only this one.

#[allow(dead_code)]
#[path = "stats.rs"]
mod stats;
#[allow(dead_code)]
#[path = "elections.rs"]
mod elections;
#[allow(dead_code)]
#[path = "reliability.rs"]
mod reliability;
#[allow(dead_code)]
#[path = "failover.rs"]
mod failover;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::Parser;

#[derive(Parser)]
#[command(about = "Phase 1 metrics (stats, elections, reliability, failover) per run, and mean ± std dev across runs")]
struct Args {
    /// One folder per run (e.g. results/std-r1). Several = the same scenario repeated.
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
        let files = RunFiles::load(dir, &run_id).with_context(|| format!("reading {}", dir.display()))?;
        let (version, numbers) = headlines(&files).with_context(|| format!("run {run_id}"))?;
        println!("== run {run_id} ({})", dir.display());
        println!("{version}");
        println!(
            "files: {} loadgen CSV(s), {} election log(s), {} fault log(s)",
            files.loadgen_files,
            files.elections.len(),
            files.faults.len()
        );
        for (name, value) in &numbers {
            println!("  {name:<44} {}", fmt(*value));
        }
        println!();
        all.push((run_id, version, numbers));
    }
    if all.len() > 1 {
        print_across(&all);
    }
    Ok(())
}

/// One run's files, already filtered to the run's rows.
struct RunFiles {
    /// The loadgen CSV rows of every client PC, under one header.
    loadgen: String,
    loadgen_files: usize,
    elections: Vec<String>,
    faults: Vec<String>,
    meta: String,
}

impl RunFiles {
    fn load(dir: &Path, run_id: &str) -> anyhow::Result<RunFiles> {
        if !dir.is_dir() {
            bail!("not a folder");
        }
        let mut paths = Vec::new();
        collect(dir, &mut paths)?;
        paths.sort();
        let mut files = RunFiles { loadgen: String::new(), loadgen_files: 0, elections: Vec::new(), faults: Vec::new(), meta: String::new() };
        for p in paths {
            let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
            let text = fs::read_to_string(&p).with_context(|| format!("can't read {}", p.display()))?;
            if name.ends_with(".meta.txt") {
                if files.meta.is_empty() || text.lines().any(|l| l == format!("run_id: {run_id}")) {
                    files.meta = text;
                }
                continue;
            }
            if !name.ends_with(".csv") {
                continue;
            }
            let header = text.lines().next().unwrap_or("");
            if header.starts_with("run_id,timestamp,client_id,request_id") {
                let rows = only_run(&text, run_id);
                if files.loadgen.is_empty() {
                    files.loadgen = rows;
                } else {
                    if files.loadgen.lines().next() != Some(header) {
                        bail!("{} has other loadgen columns than the first CSV: different loadgen versions in one run?", p.display());
                    }
                    files.loadgen.extend(rows.lines().skip(1).map(|l| format!("{l}\n")));
                }
                files.loadgen_files += 1;
            } else if name.starts_with("elections-node") {
                files.elections.push(only_run(&text, run_id));
            } else if name.starts_with("faults-") {
                files.faults.push(only_run(&text, run_id));
            }
        }
        if files.loadgen.lines().count() < 2 {
            bail!("no loadgen rows with run_id `{run_id}` (is the folder name the run's --run-id? use --run-id)");
        }
        Ok(files)
    }
}

/// The header and the rows whose first column (run_id) is `run_id`.
fn only_run(text: &str, run_id: &str) -> String {
    let mut lines = text.lines();
    let mut out = String::new();
    if let Some(h) = lines.next() {
        out.push_str(h);
        out.push('\n');
    }
    for l in lines.filter(|l| l.split(',').next() == Some(run_id)) {
        out.push_str(l);
        out.push('\n');
    }
    out
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for e in fs::read_dir(dir)? {
        let p = e?.path();
        if p.is_dir() {
            collect(&p, out)?;
        } else {
            out.push(p);
        }
    }
    Ok(())
}

/// The run's version line and its headline numbers, in a fixed order, from the four scripts.
fn headlines(f: &RunFiles) -> anyhow::Result<(String, Vec<(String, f64)>)> {
    let mut out: Vec<(String, f64)> = Vec::new();
    let mut put = |name: String, v: f64| out.push((name, v));
    let ms = |us: f64| us / 1000.0;

    // stats: requests, met, time to a resource, throughput, per ramp stage.
    let s = stats::summarize(&f.loadgen)?;
    let version = stats::version_line(&f.meta, s.has_final);
    put("requests".into(), s.total as f64);
    if s.total > 0 {
        put("met %".into(), 100.0 * s.met as f64 / s.total as f64);
    }
    if !s.latencies_us.is_empty() {
        let lat = &s.latencies_us;
        put("latency mean ms (met)".into(), ms(stats::mean(lat)));
        put("latency p50 ms".into(), ms(stats::percentile(lat, 50.0) as f64));
        put("latency p95 ms".into(), ms(stats::percentile(lat, 95.0) as f64));
        put("latency p99 ms".into(), ms(stats::percentile(lat, 99.0) as f64));
    }
    if s.duration_s > 0.0 {
        put("throughput met/s".into(), s.met as f64 / s.duration_s);
    }
    if s.stages.len() > 1 {
        for (stage, st) in &s.stages {
            if st.duration_s > 0.0 {
                put(format!("stage {stage} ({} clients) met/s", st.clients.len()), st.met as f64 / st.duration_s);
            }
            if !st.latencies_us.is_empty() {
                put(format!("stage {stage} ({} clients) p95 ms", st.clients.len()), ms(stats::percentile(&st.latencies_us, 95.0) as f64));
            }
        }
    }

    // elections: count and frequency, duration, messages, splits, win share (fault rounds left out).
    let mut rows = Vec::new();
    for text in &f.elections {
        rows.extend(elections::parse(text)?);
    }
    rows.retain(|r| !elections::is_fault_round(&r.request_id));
    if !rows.is_empty() {
        let merged = elections::merge(&rows);
        let n = merged.len();
        put("elections".into(), n as f64);
        let first = merged.values().map(|e| e.first_ts_us).min().unwrap_or(0);
        let last = merged.values().map(|e| e.first_ts_us).max().unwrap_or(0);
        if last > first {
            put("elections per s".into(), n as f64 / ((last - first) as f64 / 1e6));
        }
        let mut durations: Vec<u64> = rows.iter().map(|r| r.duration_us).collect();
        durations.sort_unstable();
        put("election duration p50 ms".into(), ms(elections::percentile(&durations, 50.0) as f64));
        put("election duration p95 ms".into(), ms(elections::percentile(&durations, 95.0) as f64));
        let calls: Vec<u64> = merged.values().map(|e| e.bid_calls_sent as u64).collect();
        put("bid calls per election".into(), elections::mean(&calls));
        put("split announcements".into(), rows.iter().map(|r| r.splits as f64).sum());
        let decided: Vec<u32> = merged.values().filter_map(|e| e.winner).collect();
        let winners: BTreeSet<u32> = decided.iter().copied().collect();
        for node in winners {
            let wins = decided.iter().filter(|w| **w == node).count();
            put(format!("win share node {node} %"), 100.0 * wins as f64 / decided.len() as f64);
        }
    }

    // reliability: share of requests that got an answer, overall and per scenario; retried, lost.
    let requests = reliability::parse_requests(&f.loadgen)?;
    let windows = reliability::parse_windows(&f.faults)?;
    let by = reliability::tally(&requests, &windows);
    let (mut req, mut ok, mut retried, mut lost) = (0u64, 0u64, 0u64, 0u64);
    for (scenario, t) in &by {
        if t.requests > 0 {
            put(format!("reliability % ({})", scenario.label()), 100.0 * t.ok as f64 / t.requests as f64);
        }
        req += t.requests;
        ok += t.ok;
        retried += t.retried;
        lost += t.lost;
    }
    if req > 0 {
        put("reliability % (all)".into(), 100.0 * ok as f64 / req as f64);
    }
    put("retried".into(), retried as f64);
    put("lost".into(), lost as f64);

    // failover: per failure detection, failover, reroute, recovery; their mean over the run's failures.
    let freq = failover::parse_requests(&f.loadgen)?;
    let log = failover::parse_faults(&f.faults)?;
    if !log.failures.is_empty() {
        put("failures".into(), log.failures.len() as f64);
        let (mut det, mut fo, mut rr, mut rec) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for fl in &log.failures {
            let m = failover::measure(fl, &freq, &log);
            if let Some(t) = m.detected_us {
                det.push(t.saturating_sub(fl.start_us) as f64 / 1e6);
            }
            if let Some(mid) = failover::median(&m.caught_us) {
                fo.push(mid as f64 / 1e6);
            }
            if let Some(t) = m.answer_us {
                rr.push(t.saturating_sub(fl.start_us) as f64 / 1e6);
            }
            if fl.ended
                && let Some(t) = m.ready_us
            {
                rec.push(t.saturating_sub(fl.end_us) as f64 / 1e6);
            }
        }
        for (name, v) in [("detection mean s", det), ("failover mean s", fo), ("reroute mean s", rr), ("recovery mean s", rec)] {
            if !v.is_empty() {
                put(name.into(), v.iter().sum::<f64>() / v.len() as f64);
            }
        }
    }
    Ok((version, out))
}

/// Mean and sample standard deviation (n - 1).
fn mean_sd(v: &[f64]) -> (f64, f64) {
    let n = v.len() as f64;
    let mean = v.iter().sum::<f64>() / n;
    let sd = if v.len() > 1 { (v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0)).sqrt() } else { 0.0 };
    (mean, sd)
}

fn fmt(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e12 { format!("{v:.0}") } else { format!("{v:.2}") }
}

fn print_across(runs: &[(String, String, Vec<(String, f64)>)]) {
    let versions: BTreeSet<&str> = runs.iter().map(|(_, v, _)| v.as_str()).collect();
    if versions.len() > 1 {
        println!("WARNING: the runs below were produced by different loadgen versions or counting: not the same conditions (issue #81)");
        for v in &versions {
            println!("  {v}");
        }
    }
    println!("== across {} runs: mean ± standard deviation (only runs under the same conditions belong together)", runs.len());
    // Every metric any run has, in the order it first appears.
    let mut order: Vec<String> = Vec::new();
    for (_, _, numbers) in runs {
        for (name, _) in numbers {
            if !order.contains(name) {
                order.push(name.clone());
            }
        }
    }
    let by_run: Vec<BTreeMap<&str, f64>> = runs.iter().map(|(_, _, n)| n.iter().map(|(k, v)| (k.as_str(), *v)).collect()).collect();
    for name in &order {
        let vals: Vec<f64> = by_run.iter().filter_map(|m| m.get(name.as_str()).copied()).collect();
        let (mean, sd) = mean_sd(&vals);
        let missing = runs.len() - vals.len();
        let note = if missing > 0 { format!("  ({missing} run(s) without it)") } else { String::new() };
        println!("  {name:<44} {mean:.2} ± {sd:.2}  over {} runs{note}", vals.len());
    }
}

#[cfg(test)]
mod phase1_tests {
    use super::*;

    const CSV_HEADER: &str = "run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,stage,attempts,no_plan_replies,outcome,final,queue_wait_ms\n";

    /// A small run: 4 requests (one lost), 3 elections, one 2 s mute of node 2.
    fn write_run(dir: &Path, run: &str, slow_us: u64) {
        let _ = fs::remove_dir_all(dir);
        fs::create_dir_all(dir.join("node1")).unwrap();
        let t0 = 1_800_000_000_000u64; // ms
        let csv = format!(
            "{CSV_HEADER}\
             {run},{},1,a,2000,1,ok,true,1,1,0,committed,assigned,\n\
             {run},{},1,b,{slow_us},1,ok,true,1,1,0,committed,assigned,\n\
             {run},{},2,c,2500000,3,ok,true,1,2,1,committed,assigned,\n\
             {run},{},2,d,6000000,,timeout,,1,3,0,failed,none,\n\
             other,{},9,z,1,1,ok,true,1,1,0,committed,assigned,\n",
            t0,
            t0 + 100,
            t0 + 10_000,
            t0 + 10_100,
            t0
        );
        fs::write(dir.join(format!("{run}.csv")), csv).unwrap();
        fs::write(dir.join(format!("{run}.meta.txt")), format!("run_id: {run}\ngit_commit: abc1234\nattempts: 3\nattempt_timeout_ms: 2000\n")).unwrap();
        let us = t0 as u128 * 1000;
        let mut el = String::from("run_id,node_id,request_id,round,bids,winner,duration_us,waited_full_t,late_bids,split_decision,bid_calls_sent,wall_ts_us\n");
        for (i, w) in [1, 1, 3].iter().enumerate() {
            el += &format!("{run},1,r{i},0,1:0.1;2:0.2;3:0.3,{w},1000,false,0,0,6,{}\n", us + i as u128 * 1_000_000);
        }
        el += &format!("{run},1,fault-1,0,1:0.1;2:0.2;3:0.3,2,1000,false,0,0,6,{}\n", us); // a fault round: left out
        fs::write(dir.join("node1/elections-node1.csv"), el).unwrap();
        let start = us + 9_900_000; // the mute starts 9.9 s in
        let faults = format!(
            "run_id,node_id,event,fault_id,peer_id,duration_ms,wall_ts_us\n\
             {run},2,MUTE_START,f1,0,2000,{start}\n\
             {run},1,PEER_DOWN,,2,,{}\n\
             {run},2,MUTE_END,f1,0,2000,{}\n\
             {run},2,READY,startup,0,,{}\n",
            start + 1_500_000,
            start + 2_000_000,
            start + 2_200_000
        );
        fs::write(dir.join("node1/faults-node2.csv"), faults).unwrap();
    }

    fn get(numbers: &[(String, f64)], name: &str) -> f64 {
        numbers.iter().find(|(n, _)| n == name).unwrap_or_else(|| panic!("no `{name}` in {numbers:?}")).1
    }

    #[test]
    fn one_run_gives_the_four_scripts_numbers() {
        let dir = std::env::temp_dir().join(format!("rm-phase1-a-{}", std::process::id()));
        write_run(&dir, "std-r1", 4000);
        let files = RunFiles::load(&dir, "std-r1").unwrap();
        let (version, n) = headlines(&files).unwrap();
        assert!(version.contains("abc1234") && version.contains("3 attempts of 2000 ms"), "{version}");
        assert_eq!(get(&n, "requests"), 4.0); // the other run's row is left out
        assert_eq!(get(&n, "met %"), 75.0);
        assert_eq!(get(&n, "elections"), 3.0); // the fault round is left out
        assert!((get(&n, "win share node 1 %") - 200.0 / 3.0).abs() < 1e-9);
        assert_eq!(get(&n, "bid calls per election"), 6.0);
        assert_eq!(get(&n, "failures"), 1.0);
        assert!((get(&n, "detection mean s") - 1.5).abs() < 1e-9); // PEER_DOWN 1.5 s after the mute
        assert!((get(&n, "recovery mean s") - 0.2).abs() < 1e-9); // READY 0.2 s after MUTE_END
        assert_eq!(get(&n, "lost"), 1.0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn runs_differ_only_where_their_data_differs() {
        let (a, b) = (std::env::temp_dir().join(format!("rm-phase1-b-{}", std::process::id())), std::env::temp_dir().join(format!("rm-phase1-c-{}", std::process::id())));
        write_run(&a, "std-r1", 4000);
        write_run(&b, "std-r2", 8000);
        let na = headlines(&RunFiles::load(&a, "std-r1").unwrap()).unwrap().1;
        let nb = headlines(&RunFiles::load(&b, "std-r2").unwrap()).unwrap().1;
        assert_eq!(get(&na, "elections"), get(&nb, "elections"));
        let (mean, sd) = mean_sd(&[get(&na, "latency mean ms (met)"), get(&nb, "latency mean ms (met)")]);
        assert!(sd > 0.0 && mean > 0.0); // the slower request moves the mean, so the spread is not 0
        let _ = (fs::remove_dir_all(&a), fs::remove_dir_all(&b));
    }

    #[test]
    fn a_folder_without_the_runs_rows_is_an_error() {
        let dir = std::env::temp_dir().join(format!("rm-phase1-d-{}", std::process::id()));
        write_run(&dir, "std-r1", 4000);
        assert!(RunFiles::load(&dir, "std-r9").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn mean_and_sample_standard_deviation() {
        let (mean, sd) = mean_sd(&[2.0, 4.0, 6.0]);
        assert_eq!(mean, 4.0);
        assert!((sd - 2.0).abs() < 1e-9);
    }
}
