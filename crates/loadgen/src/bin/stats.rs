//! Summary script (owner: P6): turns a loadgen CSV into a few numbers:
//! request counts, mean / p50 / p95 / p99 latency, and throughput.
//!
//! Phase 1 Fix 1: a request counts as **met** only when it ends with a resource, either in the
//! first answer or later from the nodes' pending queue (the CSV's `final` column). An empty plan
//! ("no resource yet") is not a success. Latency and throughput use met requests only, and the
//! latency of one that waited in the queue is its whole time to a resource (answer + wait).
//! CSVs from before the fix (no `final` column): met = ok with a resource, as an empty plan was final then.
//!
//! Run:
//!   cargo run -p loadgen --bin stats -- results/run-123.csv
//!   cargo run -p loadgen --bin stats -- results/a.csv results/b.csv   (several runs, one after another)

use std::collections::{BTreeMap, BTreeSet}; // a map and a set that keep their keys sorted (node 1, node 2, node 3)
use std::fs;
use std::path::PathBuf;

use anyhow::{Context, bail}; // Context adds a readable message to an error; bail! returns an error right away
use clap::Parser; // reads the file names from the command line

#[derive(Parser)]
#[command(about = "Summarize loadgen CSVs: counts, mean/p50/p95/p99 latency, throughput")]
struct Args {
    /// One or more CSV files written by loadgen.
    #[arg(required = true)]
    csv: Vec<PathBuf>,
}

/// Everything we count while reading one CSV (or one stage of it).
#[derive(Default)]
pub(crate) struct Summary {
    pub(crate) total: u64,                      // every row
    pub(crate) ok: u64,                         // status = ok
    pub(crate) timeout: u64,                    // status = timeout
    pub(crate) error: u64,                      // status = error
    pub(crate) has_assigned: bool,              // does this CSV have the `assigned` column? (older ones don't)
    pub(crate) unassigned: u64,                 // ok rows whose first plan was empty (nothing was free)
    pub(crate) has_final: bool,                 // does this CSV have the `final` column? (Phase 1 Fix 1 onwards)
    pub(crate) met: u64,                        // got a resource in the end: the requests really served
    pub(crate) assigned_later: u64,             // first "no resource yet", got a plan later from the queue
    pub(crate) gave_up: u64,                    // first "no resource yet", cancelled after waiting
    pub(crate) still_queued: u64,               // first "no resource yet", never asked about again (end unknown)
    pub(crate) queue_waits_ms: Vec<u64>,        // how long assigned_later requests waited in the queue, sorted
    pub(crate) by_node: BTreeMap<String, u64>,  // ok rows per executor_node
    pub(crate) latencies_us: Vec<u64>,          // time to a resource of met rows only, sorted fastest first
    pub(crate) duration_s: f64,                 // first request sent -> last reply received
    pub(crate) first_send_us: Option<u64>,      // earliest send time seen so far (unix µs)
    pub(crate) last_reply_us: u64,              // latest reply time seen so far (send time + latency)
    pub(crate) clients: BTreeSet<String>,       // client_ids seen, so a stage can say how many clients it had
    pub(crate) stages: BTreeMap<u32, Summary>,  // ramp runs: the same numbers per stage (empty for CSVs without a `stage` column)
}

/// The fields of one CSV row that the stats use.
struct Rec<'a> {
    ts_ms: u64,       // when the request was sent (unix ms)
    latency_us: u64,  // how long it took
    status: &'a str,  // "ok", "timeout" or "error" (checked before a Rec is built)
    node: &'a str,    // executor_node
    client: &'a str,  // client_id
    unassigned: bool, // assigned = false: the first plan was empty
    final_: Option<&'a str>, // the `final` column, if the CSV has it
    queue_wait_ms: Option<u64>, // the `queue_wait_ms` column, if filled in
}

impl Rec<'_> {
    /// Got a resource in the end. With a `final` column: assigned or assigned_later.
    /// Without one (older CSVs): ok with a non-empty plan, since an empty plan was final then.
    fn met(&self) -> bool {
        match self.final_ {
            Some(f) => matches!(f, "assigned" | "assigned_later"),
            None => self.status == "ok" && !self.unassigned,
        }
    }

    /// Time from sending to having a resource: the answer's latency, plus the queue wait for
    /// a request that got its resource later.
    fn time_to_resource_us(&self) -> u64 {
        let waited = if self.final_ == Some("assigned_later") { self.queue_wait_ms.unwrap_or(0) } else { 0 };
        self.latency_us + waited * 1000
    }
}

impl Summary {
    /// Counts one row.
    fn add(&mut self, r: &Rec) {
        self.total += 1;
        // Run duration: from the first request sent to the last answer (send time + its time to a
        // resource, which includes the queue wait for a request served later).
        let sent_us = r.ts_ms * 1000;
        self.first_send_us = Some(self.first_send_us.map_or(sent_us, |first| first.min(sent_us)));
        self.last_reply_us = self.last_reply_us.max(sent_us + r.time_to_resource_us());
        self.clients.insert(r.client.to_string());
        match r.status {
            "ok" => {
                self.ok += 1;
                *self.by_node.entry(r.node.to_string()).or_default() += 1; // which node answered
            }
            "timeout" => self.timeout += 1,
            _ => self.error += 1, // the only other status summarize() lets through
        }
        if r.unassigned {
            self.unassigned += 1; // the node planned but nothing was free (at first)
        }
        if r.met() {
            self.met += 1;
            self.latencies_us.push(r.time_to_resource_us()); // only met requests count toward latency
        }
        match r.final_ {
            Some("assigned_later") => {
                self.assigned_later += 1;
                if let Some(w) = r.queue_wait_ms {
                    self.queue_waits_ms.push(w);
                }
            }
            Some("gave_up") => self.gave_up += 1,
            Some("queued") => self.still_queued += 1,
            _ => {}
        }
    }

    /// Called once every row has been added: sorts latencies and works out the duration.
    fn finish(&mut self) {
        self.latencies_us.sort_unstable(); // percentiles need the values in order
        self.queue_waits_ms.sort_unstable();
        if let Some(first) = self.first_send_us {
            self.duration_s = (self.last_reply_us - first) as f64 / 1_000_000.0; // microseconds -> seconds
        }
        for stage in self.stages.values_mut() {
            stage.finish();
        }
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    for path in &args.csv {
        let text = fs::read_to_string(path).with_context(|| format!("can't read {}", path.display()))?; // whole file into memory
        let summary = summarize(&text).with_context(|| format!("bad CSV {}", path.display()))?;
        println!("== {}", path.display());
        let meta = fs::read_to_string(path.with_extension("meta.txt")).unwrap_or_default(); // <run>.csv -> <run>.meta.txt
        println!("{}", version_line(&meta, summary.has_final));
        print_summary(&summary);
    }
    Ok(())
}

/// Which loadgen produced the numbers (issue #81): #57 changed what counts as met and #62 the
/// retries, so numbers from different loadgen versions measure different things. Printed above
/// every summary, so a number copied into the report can carry its version.
pub(crate) fn version_line(meta: &str, has_final: bool) -> String {
    let field = |name: &str| meta.lines().find_map(|l| l.strip_prefix(&format!("{name}: "))).map(str::trim);
    let commit = field("git_commit").unwrap_or("unknown (no .meta.txt next to the CSV)");
    let counting = if has_final {
        "met = got a resource, at once or from the queue (#57, main from 5da0e0e)"
    } else {
        "Phase 1 rule, before 5da0e0e: an answer with an empty plan counted as ok"
    };
    // Since #62 the client retries until a deadline; `attempts: 0` = no limit on tries.
    let retries = match (field("attempts"), field("attempt_timeout_ms"), field("deadline_ms").filter(|d| *d != "-")) {
        (Some("0"), Some(t), Some(d)) => format!("; retries: attempts of {t} ms until {d} ms, no limit on tries (#62)"),
        (Some(a), Some(t), Some(d)) => format!("; retries: at most {a} attempts of {t} ms, until {d} ms (#62)"),
        (Some(a), Some(t), None) => format!("; retries: {a} attempts of {t} ms (before #62)"),
        _ => String::new(),
    };
    format!("loadgen version: {commit}; counting: {counting}{retries}")
}

/// Reads the CSV text and counts everything. Columns are found by name, so adding a column later doesn't break this.
pub(crate) fn summarize(text: &str) -> anyhow::Result<Summary> {
    let mut lines = text.lines(); // one item per row
    let header: Vec<&str> = lines.next().context("file is empty")?.split(',').collect(); // first row = column names
    let column = |name: &str| header.iter().position(|c| *c == name).with_context(|| format!("column `{name}` is missing"));
    let i_ts = column("timestamp")?; // where each column is, counting from 0
    let i_latency = column("latency_us")?;
    let i_node = column("executor_node")?;
    let i_status = column("status")?;
    let i_client = column("client_id")?;
    let i_assigned = header.iter().position(|c| *c == "assigned"); // optional: added Oct 21
    let i_stage = header.iter().position(|c| *c == "stage"); // optional: ramp runs, added Oct 26
    let i_final = header.iter().position(|c| *c == "final"); // optional: Phase 1 Fix 1
    let i_wait = header.iter().position(|c| *c == "queue_wait_ms"); // optional: Phase 1 Fix 1

    let mut s = Summary { has_assigned: i_assigned.is_some(), has_final: i_final.is_some(), ..Default::default() };

    for (n, line) in lines.enumerate() {
        if line.trim().is_empty() {
            continue; // skip blank lines (e.g. at the end of the file)
        }
        let line_no = n + 2; // +1 because enumerate starts at 0, +1 for the header: matches the line number in an editor
        let fields: Vec<&str> = line.split(',').collect(); // our fields never contain commas, so a plain split is enough
        let field = |i: usize| fields.get(i).copied().with_context(|| format!("line {line_no}: too few columns"));

        let status = field(i_status)?;
        if !matches!(status, "ok" | "timeout" | "error") {
            bail!("line {line_no}: unknown status `{status}`");
        }
        let rec = Rec {
            ts_ms: field(i_ts)?.parse().with_context(|| format!("line {line_no}: bad timestamp"))?,
            latency_us: field(i_latency)?.parse().with_context(|| format!("line {line_no}: bad latency_us"))?,
            status,
            node: field(i_node)?,
            client: field(i_client)?,
            unassigned: i_assigned.is_some_and(|i| fields.get(i) == Some(&"false")),
            final_: match i_final {
                Some(i) => {
                    let f = field(i)?;
                    if !matches!(f, "assigned" | "assigned_later" | "gave_up" | "queued" | "none") {
                        bail!("line {line_no}: unknown final `{f}`");
                    }
                    Some(f)
                }
                None => None,
            },
            queue_wait_ms: match i_wait.and_then(|i| fields.get(i)).filter(|v| !v.is_empty()) {
                Some(v) => Some(v.parse().with_context(|| format!("line {line_no}: bad queue_wait_ms"))?),
                None => None,
            },
        };
        s.add(&rec); // the whole run
        if let Some(i) = i_stage {
            let stage: u32 = field(i)?.parse().with_context(|| format!("line {line_no}: bad stage"))?;
            let st = s.stages.entry(stage).or_default();
            st.has_final = s.has_final;
            st.add(&rec); // and its stage
        }
    }

    s.finish();
    Ok(s)
}

/// Prints the summary in a form you can paste into the report.
fn print_summary(s: &Summary) {
    println!("requests:    {}  ({} ok, {} timeout, {} error)", s.total, s.ok, s.timeout, s.error);
    if s.has_final {
        println!(
            "met:         {} of {} got a resource ({} at once, {} after waiting in the queue)",
            s.met,
            s.total,
            s.met - s.assigned_later,
            s.assigned_later
        );
        println!(
            "queued:      {} first got \"no resource yet\": {} got one later, {} gave up waiting, {} never asked again",
            s.unassigned, s.assigned_later, s.gave_up, s.still_queued
        );
        if !s.queue_waits_ms.is_empty() {
            let w = &s.queue_waits_ms;
            println!(
                "queue wait:  mean {:.0} ms, p50 {} ms, p95 {} ms, max {} ms (requests that got a resource later)",
                mean(w),
                percentile(w, 50.0),
                percentile(w, 95.0),
                w[w.len() - 1]
            );
        }
    } else if s.has_assigned {
        println!("met:         {} got a resource, {} got nothing (empty plan)", s.met, s.unassigned);
    }

    if s.latencies_us.is_empty() {
        println!("latency:     n/a (no met requests)");
        return; // nothing else makes sense without requests that got a resource
    }
    let lat = &s.latencies_us;
    println!("time to a resource (met requests only; includes the queue wait):");
    println!("  mean       {}", ms(mean(lat)));
    println!("  p50        {}", ms(percentile(lat, 50.0) as f64)); // typical request
    println!("  p95        {}", ms(percentile(lat, 95.0) as f64)); // slow tail: only 5% were slower
    println!("  p99        {}", ms(percentile(lat, 99.0) as f64)); // worst cases: only 1% were slower
    println!("  min / max  {} / {}", ms(lat[0] as f64), ms(lat[lat.len() - 1] as f64));

    if s.duration_s > 0.0 {
        println!(
            "throughput:  {:.1} met requests/s ({:.1} ok answers/s) over {:.2} s",
            s.met as f64 / s.duration_s,
            s.ok as f64 / s.duration_s,
            s.duration_s
        );
    }
    let nodes: Vec<String> = s.by_node.iter().map(|(node, count)| format!("node {node}: {count}")).collect();
    println!("by node:     {}", nodes.join(", "));

    if s.stages.len() > 1 {
        print_stages(&s.stages); // ramp run: show how latency and throughput change as clients are added
    }
}

/// One line per ramp stage, so the effect of adding clients is visible at a glance.
fn print_stages(stages: &BTreeMap<u32, Summary>) {
    println!("per stage (time to a resource of met requests):");
    println!("  {:>5}  {:>7}  {:>8}  {:>6}  {:>9}  {:>9}  {:>9}  {:>9}  {:>8}", "stage", "clients", "requests", "met", "mean", "p50", "p95", "p99", "met/s");
    for (stage, st) in stages {
        let lat = &st.latencies_us;
        let pct = |p: f64| if lat.is_empty() { "-".to_string() } else { ms(percentile(lat, p) as f64) }; // "-" if nothing was met
        let mean_ms = if lat.is_empty() { "-".to_string() } else { ms(mean(lat)) };
        let met_per_s = if st.duration_s > 0.0 { st.met as f64 / st.duration_s } else { 0.0 };
        println!(
            "  {:>5}  {:>7}  {:>8}  {:>6}  {:>9}  {:>9}  {:>9}  {:>9}  {:>8.1}",
            stage, st.clients.len(), st.total, st.met, mean_ms, pct(50.0), pct(95.0), pct(99.0), met_per_s
        );
    }
}

/// Average of the values.
pub(crate) fn mean(values: &[u64]) -> f64 {
    values.iter().sum::<u64>() as f64 / values.len() as f64
}

/// Nearest-rank percentile, the method in the Step A plan: the value at position ceil(p% × n), counting from 1.
/// `sorted` must be sorted and not empty.
pub(crate) fn percentile(sorted: &[u64], p: f64) -> u64 {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize; // e.g. p95 of 10 values -> rank 10
    sorted[rank.clamp(1, sorted.len()) - 1] // -1 because Rust counts from 0
}

/// Formats microseconds as milliseconds, e.g. 14845 -> "14.85 ms".
fn ms(us: f64) -> String {
    format!("{:.2} ms", us / 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The worked example from the Step A plan: 10 latencies (ms) 12, 13, 13, 14, 15, 15, 16, 18, 25, 90.
    /// Expected: mean 23.1, median 15, p95 90.
    #[test]
    fn plan_worked_example() {
        let mut csv = String::from("run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned\n");
        for (i, latency_ms) in [12, 13, 13, 14, 15, 15, 16, 18, 25, 90].into_iter().enumerate() {
            csv += &format!("t,{},1,id{i},{},1,ok,true\n", 1000 + i, latency_ms * 1000);
        }
        let s = summarize(&csv).unwrap();
        assert_eq!(s.ok, 10);
        assert!((mean(&s.latencies_us) - 23_100.0).abs() < 1e-9); // 23.1 ms
        assert_eq!(percentile(&s.latencies_us, 50.0), 15_000); // 15 ms
        assert_eq!(percentile(&s.latencies_us, 95.0), 90_000); // 90 ms
    }

    #[test]
    fn failures_are_counted_but_not_timed() {
        let csv = "run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned\n\
                   t,1000,1,a,2000,1,ok,false\n\
                   t,1000,2,b,5000000,,timeout,\n\
                   t,1001,3,c,300,,error,\n";
        let s = summarize(csv).unwrap();
        assert_eq!((s.ok, s.timeout, s.error, s.unassigned), (1, 1, 1, 1));
        assert_eq!(s.met, 0); // the ok row got an empty plan: answered, but nobody was helped
        assert!(s.latencies_us.is_empty()); // neither the empty plan nor the 5 s timeout is timed
    }

    /// Phase 1 Fix 1: "no resource yet" is not a success. A request is met only when it ends
    /// with a resource, and one served from the queue is timed until it got its resource.
    #[test]
    fn queued_requests_count_as_met_only_once_they_get_a_resource() {
        let csv = "run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,stage,attempts,no_plan_replies,outcome,final,queue_wait_ms\n\
                   t,1000,1,a,2000,1,ok,true,1,1,0,committed,assigned,\n\
                   t,1000,2,b,3000,1,ok,false,1,1,0,committed,assigned_later,4000\n\
                   t,1001,3,c,3000,2,ok,false,1,1,0,committed,gave_up,30000\n\
                   t,1001,4,d,3000,2,ok,false,1,1,0,committed,queued,\n\
                   t,1002,5,e,6000000,,timeout,,1,3,0,failed,none,\n";
        let s = summarize(csv).unwrap();
        assert_eq!((s.total, s.ok, s.timeout, s.unassigned), (5, 4, 1, 3));
        assert_eq!(s.met, 2); // a (at once) and b (later); c gave up, d's end is unknown, e failed
        assert_eq!((s.assigned_later, s.gave_up, s.still_queued), (1, 1, 1));
        assert_eq!(s.queue_waits_ms, vec![4000]); // only requests that got a resource later
        assert_eq!(s.latencies_us, vec![2000, 4_003_000]); // b: 3 ms answer + 4 s in the queue
    }

    /// Issue #81: every summary says which loadgen produced it, how it counted, and its retries.
    #[test]
    fn the_version_line_names_the_commit_the_counting_and_the_retries() {
        let meta = "run_id: r\ngit_commit: 54f5e51\nattempts: 3\nattempt_timeout_ms: 2000\n";
        let new = version_line(meta, true);
        assert!(new.starts_with("loadgen version: 54f5e51;"), "{new}");
        assert!(new.contains("#57") && new.contains("3 attempts of 2000 ms"), "{new}");
        let old = version_line("git_commit: 1e2a3b4\n", false);
        assert!(old.contains("before 5da0e0e") && old.contains("empty plan counted as ok"), "{old}");
        assert!(version_line("", true).contains("unknown"));
        // #62: retries until a deadline; attempts 0 = no limit on tries.
        let until = version_line("git_commit: c1\nattempts: 0\nattempt_timeout_ms: 3000\ndeadline_ms: 35000\n", true);
        assert!(until.contains("attempts of 3000 ms until 35000 ms, no limit on tries"), "{until}");
        let capped = version_line("git_commit: c1\nattempts: 5\nattempt_timeout_ms: 3000\ndeadline_ms: 35000\n", true);
        assert!(capped.contains("at most 5 attempts of 3000 ms, until 35000 ms"), "{capped}");
    }

    #[test]
    fn an_unknown_final_value_is_rejected() {
        let csv = "run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,final\n\
                   t,1000,1,a,2000,1,ok,true,maybe\n";
        assert!(summarize(csv).is_err());
    }

    #[test]
    fn ramp_runs_are_split_by_stage() {
        let csv = "run_id,timestamp,client_id,request_id,latency_us,executor_node,status,assigned,stage\n\
                   t,1000,1,a,1000,1,ok,true,1\n\
                   t,1001,1,b,1000,1,ok,true,1\n\
                   t,2000,1,c,3000,1,ok,true,2\n\
                   t,2000,2,d,5000,1,ok,false,2\n\
                   t,2001,2,e,5000000,,timeout,,2\n";
        let s = summarize(csv).unwrap();
        assert_eq!(s.total, 5); // the whole run still adds up
        assert_eq!(s.stages.len(), 2);
        let (one, two) = (&s.stages[&1], &s.stages[&2]);
        assert_eq!((one.clients.len(), one.total, one.ok), (1, 2, 2)); // stage 1: 1 client, 2 requests
        assert_eq!((two.clients.len(), two.total, two.ok, two.timeout), (2, 3, 2, 1)); // stage 2: 2 clients
        assert_eq!(two.met, 1); // d got an empty plan: answered ok, but not met
        assert_eq!(two.latencies_us, vec![3000]); // per-stage latency of met requests only
    }
}
