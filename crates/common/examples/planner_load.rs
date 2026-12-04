//! P6, #102: planner time per request for the `[planner]` values the lab might use, to pick the
//! lab's planner load (DESIGN_LOG, "P6: Planner load in the lab"). Run it on a lab PC:
//!
//!   cargo run --release -p common --example planner_load                 # the default cases
//!   cargo run --release -p common --example planner_load -- 10 20 3000   # one case: incidents resources iterations
//!
//! Each case: the same generated inputs as P2's planner_benchmark, a warm-up call, then calls for
//! about one second; prints the mean and the p50 / p95 of single calls, in ms.
use common::config::PlannerConfig;
use common::domain::Weights;
use common::generators::{generate_incident, generate_snapshot};
use common::planner::plan_with_workload;
use std::hint::black_box;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .filter_map(|a| a.parse().ok())
        .collect();
    let cases: Vec<(usize, usize, usize)> = match args.as_slice() {
        [i, r, n] => vec![(*i, *r, *n)],
        _ => vec![
            (10, 20, 1),
            (10, 20, 1_000),
            (10, 20, 3_000),
            (10, 20, 5_000),
            (10, 20, 10_000),
            (10, 20, 30_000),
        ],
    };
    let snapshot = generate_snapshot(42, 10, 20);
    let incident = generate_incident(7);
    let weights = Weights::default();

    println!(
        "{:>9} {:>9} {:>10} {:>12} {:>7} {:>10} {:>10} {:>10}",
        "incidents",
        "resources",
        "iterations",
        "work units",
        "calls",
        "mean ms",
        "p50 ms",
        "p95 ms"
    );
    for (incidents, resources, iterations) in cases {
        let config = PlannerConfig {
            workload_incidents: incidents,
            workload_resources: resources,
            iterations,
        };
        black_box(plan_with_workload(
            &incident, &snapshot, &weights, 1_000, &config,
        )); // warm-up
        let mut times = Vec::new();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(1) || times.len() < 20 {
            let t = Instant::now();
            black_box(plan_with_workload(
                &incident, &snapshot, &weights, 1_000, &config,
            ));
            times.push(t.elapsed().as_secs_f64() * 1_000.0);
        }
        let mean = times.iter().sum::<f64>() / times.len() as f64;
        times.sort_by(f64::total_cmp);
        let pct =
            |p: f64| times[((p * times.len() as f64).ceil() as usize).clamp(1, times.len()) - 1];
        println!(
            "{:>9} {:>9} {:>10} {:>12} {:>7} {:>10.3} {:>10.3} {:>10.3}",
            incidents,
            resources,
            iterations,
            incidents * resources * iterations,
            times.len(),
            mean,
            pct(0.50),
            pct(0.95)
        );
    }
}
