//! P4, Fix 4 check: the commit path must claim several resources correctly now that a plan
//! holds 1-3 resources (P2 Fix 4). Findings: docs/p4-f4-check.md.
//!
//! Two layers are exercised, both on the in-memory backend:
//! - the store alone (`InMemoryStore::commit` with fixed plans, then the handler's replan
//!   loop), so the exact overlapping sets {R1,R2}/{R2,R3} and {R1,R2}/{R2,R1} are forced;
//! - the real Submit handler (`NodeService::submit` -> election -> snapshot -> planner ->
//!   commit), with resources placed so the planner picks those same sets.
//!
//! After every run the same invariants are checked (`check_invariants`):
//! 1. no resource is held by two incidents;
//! 2. all-or-nothing: a committed request holds exactly the resources of its stored plan;
//! 3. no leak: a request with no stored plan holds nothing, and every held resource belongs
//!    to a stored plan.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use common::conversions::incident_to_pb;
use common::domain::*;
use common::pb::node_server::Node;
use common::pb::{SubmitRequest, submit_request};
use common::planner;
use common::shared_state::{CommitOutcome, SharedState};
use tokio::sync::Barrier;
use tonic::Request;

use crate::service::NodeService;
use crate::state::NodeState;
use crate::store::InMemoryStore;

const RUNS: usize = 1_000;
/// Same as service.rs `MAX_PLAN_ATTEMPTS` (private there).
const MAX_PLAN_ATTEMPTS: usize = 3;
/// A deadlock shows up as a run that does not finish.
const RUN_DEADLINE: Duration = Duration::from_secs(5);

// ---- fixtures ------------------------------------------------------------------------------

fn ambulance(id: u64, x: u8, y: u8) -> Resource {
    Resource {
        id,
        rtype: ResourceType::Ambulance,
        quantity: 1,
        available: true,
        location: Zone::new(x, y),
        lease_expiry: 0,
    }
}

/// Severity 5: the planner wants 2 resources.
fn medical(id: u64, x: u8, y: u8) -> Incident {
    Incident {
        id,
        owner: 1,
        category: Category::Medical,
        location: Zone::new(x, y),
        severity: 5,
        timestamp: 0,
        status: IncidentStatus::Open,
        ttl_secs: 600,
    }
}

fn plan_of(incident_id: u64, resource_ids: &[u64]) -> Plan {
    Plan {
        incident_id,
        priority: 1.0,
        assignments: resource_ids
            .iter()
            .map(|&resource_id| Assignment {
                incident_id,
                resource_id,
                score: 0.5,
            })
            .collect(),
    }
}

/// One scenario: resources, two incidents, and the set each one plans first.
struct Scenario {
    name: &'static str,
    resources: Vec<Resource>,
    a: (Incident, Vec<u64>),
    b: (Incident, Vec<u64>),
}

/// {R1,R2} vs {R2,R3}. R1 (0,0), R2 (2,0), R3 (4,0); A sits on R1, B on R3.
/// `spare`: add R4 far from both, so the loser can get a full 2-resource alternative.
fn overlapping(spare: bool) -> Scenario {
    let mut resources = vec![ambulance(1, 0, 0), ambulance(2, 2, 0), ambulance(3, 4, 0)];
    if spare {
        resources.push(ambulance(4, 2, 4));
    }
    Scenario {
        name: if spare { "overlap+R4" } else { "overlap" },
        resources,
        a: (medical(101, 0, 0), vec![1, 2]),
        b: (medical(102, 4, 0), vec![3, 2]), // planner order: R3 (d0) before R2 (d2)
    }
}

/// {R1,R2} vs {R2,R1}: the same set in opposite order. R1 (0,0), R2 (1,0).
/// `spare`: add R3, R4 far away, so the loser gets a full alternative instead of the queue.
fn opposite(spare: bool) -> Scenario {
    let mut resources = vec![ambulance(1, 0, 0), ambulance(2, 1, 0)];
    if spare {
        resources.push(ambulance(3, 4, 4));
        resources.push(ambulance(4, 4, 3));
    }
    Scenario {
        name: if spare { "opposite+R3R4" } else { "opposite" },
        resources,
        a: (medical(101, 0, 0), vec![1, 2]),
        b: (medical(102, 1, 0), vec![2, 1]),
    }
}

// ---- the invariant check -------------------------------------------------------------------

/// Returns every violation found (empty = fine). `requests` = (request_id, incident_id).
async fn check_invariants(store: &dyn SharedState, requests: &[(String, u64)]) -> Vec<String> {
    let mut bad = Vec::new();
    let snap = store.snapshot().await.unwrap();

    // 1. One holder per resource.
    let mut holder: HashMap<u64, u64> = HashMap::new();
    for a in &snap.assignments {
        if let Some(other) = holder.insert(a.resource_id, a.incident_id) {
            bad.push(format!("R{} held by {} and {}", a.resource_id, other, a.incident_id));
        }
    }

    let mut owned_by_plans = BTreeSet::new();
    for (request_id, incident_id) in requests {
        let held: BTreeSet<u64> = snap
            .assignments
            .iter()
            .filter(|a| a.incident_id == *incident_id)
            .map(|a| a.resource_id)
            .collect();
        match store.lookup_request(request_id).await.unwrap() {
            // 2. All-or-nothing: exactly the stored plan's resources.
            Some(plan) => {
                let planned: BTreeSet<u64> =
                    plan.assignments.iter().map(|a| a.resource_id).collect();
                if held != planned {
                    bad.push(format!(
                        "partial commit: {request_id} plan {planned:?} but holds {held:?}"
                    ));
                }
                owned_by_plans.extend(planned);
            }
            // 3. No leak: not committed => holds nothing.
            None => {
                if !held.is_empty() {
                    bad.push(format!("leaked claim: {request_id} not committed but holds {held:?}"));
                }
            }
        }
    }
    for a in &snap.assignments {
        if !owned_by_plans.contains(&a.resource_id) {
            bad.push(format!("leaked claim: R{} belongs to no stored plan", a.resource_id));
        }
    }
    bad
}

// ---- layer 1: the store, with forced plans -------------------------------------------------

/// How one side ended at the store level.
#[derive(Debug, Clone, PartialEq)]
enum End {
    /// Committed on the first try with its forced plan.
    FirstTry,
    /// Lost the first try (`ResourceTaken` on this resource), then committed a replanned plan
    /// with this many resources.
    Replanned { taken: u64, size: usize },
    /// Lost the first try, then nothing was free: queued.
    Queued { taken: u64 },
    /// Anything else (a bug for this test).
    Other(String),
}

/// What `handle_submit` does, minus the election: commit the forced plan; on
/// `ResourceTaken` take a fresh snapshot, run the real planner and commit again.
async fn submit_like_handler(store: &InMemoryStore, request_id: &str, inc: &Incident, first: &[u64]) -> End {
    let mut plan = plan_of(inc.id, first);
    let mut taken = None;
    for _ in 0..MAX_PLAN_ATTEMPTS {
        match store.commit(request_id, inc.clone(), plan.clone()).await {
            CommitOutcome::Committed => {
                return match taken {
                    None => End::FirstTry,
                    Some(taken) => End::Replanned { taken, size: plan.assignments.len() },
                };
            }
            CommitOutcome::Pending => {
                return match taken {
                    Some(taken) => End::Queued { taken },
                    None => End::Other("queued on first try".into()),
                };
            }
            CommitOutcome::ResourceTaken { resource_id } => {
                taken.get_or_insert(resource_id);
                let snap = store.snapshot().await.unwrap();
                plan = planner::plan(inc, &snap, &Weights::default(), 0);
            }
            other => return End::Other(format!("{other:?}")),
        }
    }
    End::Other("aborted after MAX_PLAN_ATTEMPTS".into())
}

/// One race at the store level. Returns (A's end, B's end, violations).
async fn store_race(s: &Scenario, run: usize) -> (End, End, Vec<String>) {
    let store = Arc::new(InMemoryStore::new(s.resources.clone()));
    let barrier = Arc::new(Barrier::new(2));
    let (ra, rb) = (format!("a{run}"), format!("b{run}"));
    let spawn = |rid: String, (inc, first): (Incident, Vec<u64>)| {
        let (store, barrier) = (store.clone(), barrier.clone());
        tokio::spawn(async move {
            barrier.wait().await;
            submit_like_handler(&store, &rid, &inc, &first).await
        })
    };
    let ta = spawn(ra.clone(), s.a.clone());
    let tb = spawn(rb.clone(), s.b.clone());
    let both = async { (ta.await.unwrap(), tb.await.unwrap()) };
    let (ea, eb) = tokio::time::timeout(RUN_DEADLINE, both)
        .await
        .unwrap_or_else(|_| panic!("{} run {run}: deadlock (no finish in 5 s)", s.name));
    let bad = check_invariants(
        store.as_ref(),
        &[(ra, s.a.0.id), (rb, s.b.0.id)],
    )
    .await;
    (ea, eb, bad)
}

/// Runs `store_race` `RUNS` times; returns a tally and every violation, and checks the
/// per-run rule: exactly one side committed first try, the other lost on `contested`.
async fn store_loop(s: Scenario, contested: &[u64]) -> (HashMap<String, usize>, Vec<String>) {
    let mut tally: HashMap<String, usize> = HashMap::new();
    let mut bad = Vec::new();
    for run in 0..RUNS {
        let (ea, eb, mut v) = store_race(&s, run).await;
        let firsts = [&ea, &eb].iter().filter(|e| ***e == End::FirstTry).count();
        if firsts != 1 {
            v.push(format!("{firsts} sides committed first try: {ea:?} / {eb:?}"));
        }
        let loser = if ea == End::FirstTry { &eb } else { &ea };
        match loser {
            End::Replanned { taken, .. } | End::Queued { taken } if contested.contains(taken) => {}
            other => v.push(format!("loser ended {other:?}")),
        }
        *tally.entry(format!("{loser:?}")).or_default() += 1;
        bad.extend(v.into_iter().map(|m| format!("{} run {run}: {m}", s.name)));
    }
    (tally, bad)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_overlapping_sets_one_gets_r2_no_leak_1000_runs() {
    // R2 is the only shared resource, so the loser must report R2.
    let (tally, bad) = store_loop(overlapping(true), &[2]).await;
    println!("overlap+R4 loser outcomes: {tally:?}");
    assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
    // With R4 spare, every loser gets a full 2-resource alternative.
    assert!(tally.keys().all(|k| k.contains("size: 2")), "{tally:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_overlapping_sets_without_spare_loser_gets_a_short_plan() {
    // Only R1..R3: after the winner takes two, one is free. P2 Fix 4 (DESIGN_LOG) makes the
    // planner return that one resource, and it is committed whole. Pins today's behaviour;
    // see docs/p4-f4-check.md, "Short plans", for the design question.
    let (tally, bad) = store_loop(overlapping(false), &[2]).await;
    println!("overlap loser outcomes: {tally:?}");
    assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
    assert!(tally.keys().all(|k| k.contains("size: 1")), "{tally:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_same_set_opposite_order_no_deadlock_loser_queued_1000_runs() {
    // Only R1, R2: the loser finds nothing free and is queued, holding nothing.
    let (tally, bad) = store_loop(opposite(false), &[1, 2]).await;
    println!("opposite loser outcomes: {tally:?}");
    assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
    assert!(tally.keys().all(|k| k.starts_with("Queued")), "{tally:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_same_set_opposite_order_with_spares_loser_gets_full_alternative_1000_runs() {
    let (tally, bad) = store_loop(opposite(true), &[1, 2]).await;
    println!("opposite+R3R4 loser outcomes: {tally:?}");
    assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
    assert!(tally.keys().all(|k| k.contains("size: 2")), "{tally:?}");
}

// ---- layer 2: the real Submit handler ------------------------------------------------------

fn node_with(store: Arc<InMemoryStore>) -> NodeService {
    let cfg = common::config::ClusterConfig::parse("[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n")
        .unwrap();
    let peers = crate::peers::Peers::new(&cfg, 1).unwrap();
    NodeService::new(Arc::new(NodeState::new(1, cfg, peers).with_store(store)))
}

fn submit(request_id: &str, inc: &Incident) -> Request<SubmitRequest> {
    Request::new(SubmitRequest {
        request_id: request_id.into(),
        kind: Some(submit_request::Kind::Incident(incident_to_pb(inc))),
    })
}

/// Checks the fixtures: alone, each incident plans exactly its intended set.
#[test]
fn planner_picks_the_intended_sets() {
    for s in [overlapping(false), overlapping(true), opposite(false), opposite(true)] {
        let snap = Snapshot { resources: s.resources.clone(), ..Default::default() };
        for (inc, want) in [&s.a, &s.b] {
            let got: Vec<u64> = planner::plan(inc, &snap, &Weights::default(), 0)
                .assignments
                .iter()
                .map(|a| a.resource_id)
                .collect();
            assert_eq!(&got, want, "{}: incident {}", s.name, inc.id);
        }
    }
}

/// `RUNS` races through `NodeService::submit`. Returns a tally of
/// "<size of A's reply plan>/<size of B's>" and every violation.
async fn handler_loop(s: Scenario) -> (HashMap<String, usize>, Vec<String>) {
    let mut tally: HashMap<String, usize> = HashMap::new();
    let mut bad = Vec::new();
    for run in 0..RUNS {
        let store = Arc::new(InMemoryStore::new(s.resources.clone()));
        let svc = Arc::new(node_with(store.clone()));
        let barrier = Arc::new(Barrier::new(2));
        let (ra, rb) = (format!("a{run}"), format!("b{run}"));
        let spawn = |rid: String, inc: Incident| {
            let (svc, barrier) = (svc.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                svc.submit(submit(&rid, &inc)).await
            })
        };
        let ta = spawn(ra.clone(), s.a.0.clone());
        let tb = spawn(rb.clone(), s.b.0.clone());
        let both = async { (ta.await.unwrap(), tb.await.unwrap()) };
        let (a, b) = tokio::time::timeout(RUN_DEADLINE, both)
            .await
            .unwrap_or_else(|_| panic!("{} handler run {run}: deadlock", s.name));

        let mut sizes = Vec::new();
        for (rid, r) in [(&ra, a), (&rb, b)] {
            match r {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    let n = reply.plan.as_ref().map_or(0, |p| p.assignments.len());
                    // The reply must be the stored plan (or empty = queued, nothing stored).
                    let stored = store.lookup_request(rid).await.unwrap();
                    let stored_n = stored.as_ref().map_or(0, |p| p.assignments.len());
                    if n != stored_n {
                        bad.push(format!("{} run {run}: {rid} replied {n} resources, stored {stored_n}", s.name));
                    }
                    sizes.push(n.to_string());
                }
                Err(status) => {
                    bad.push(format!("{} run {run}: {rid} failed: {status:?}", s.name));
                    sizes.push("err".into());
                }
            }
        }
        *tally.entry(sizes.join("/")).or_default() += 1;
        let v = check_invariants(store.as_ref(), &[(ra, s.a.0.id), (rb, s.b.0.id)]).await;
        bad.extend(v.into_iter().map(|m| format!("{} handler run {run}: {m}", s.name)));
    }
    (tally, bad)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_overlapping_sets_1000_runs() {
    for s in [overlapping(true), overlapping(false)] {
        let name = s.name;
        let (tally, bad) = handler_loop(s).await;
        println!("{name} handler plan sizes (A/B): {tally:?}");
        assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
        // Exactly one side gets R2: the totals add up to the resources available.
        let expected: &[&str] = if name == "overlap+R4" { &["2/2"] } else { &["2/1", "1/2"] };
        assert!(tally.keys().all(|k| expected.contains(&k.as_str())), "{name}: {tally:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_same_set_opposite_order_1000_runs() {
    for s in [opposite(false), opposite(true)] {
        let name = s.name;
        let (tally, bad) = handler_loop(s).await;
        println!("{name} handler plan sizes (A/B): {tally:?}");
        assert!(bad.is_empty(), "{} violations, first: {:?}", bad.len(), bad.first());
        // No spares: one gets both, the other is queued (empty reply). Spares: 2 each.
        let expected: &[&str] = if name == "opposite" { &["2/0", "0/2"] } else { &["2/2"] };
        assert!(tally.keys().all(|k| expected.contains(&k.as_str())), "{name}: {tally:?}");
    }
}

// ---- S3 backend: known timing gap (not run against S3; pure arithmetic on the config) ------

/// FAILS today: see docs/p4-f4-check.md, "S3: the half-lease check runs before two more
/// gateway calls". `S3Store::commit` gives up only if half the lease has passed when the last
/// claim is taken; after that check it still makes two calls before the commit point
/// (`incident_is_resolved` GET, then the `requests/<id>` PUT), each allowed
/// `request_timeout_ms`, plus any wait for an in-flight slot, which no timeout bounds. If the
/// claims expire before the PUT lands, another request may take one over (its `committed_with`
/// check finds no record yet) and both plans end up holding that resource.
/// Ignored so the suite stays green until the fix; run with `--ignored`.
#[test]
#[ignore = "known gap in the S3 claim path, see docs/p4-f4-check.md"]
fn s3_claims_cannot_expire_before_the_commit_point() {
    use common::config::SharedStateConfig;
    let default = SharedStateConfig::default();
    // The smallest lease the config check accepts.
    let minimum = SharedStateConfig { lease_ms: 4 * default.request_timeout_ms, ..default.clone() };
    for cfg in [default, minimum] {
        // Calls after the half-lease check, before `requests/<id>` exists.
        let calls_after_check = 2;
        let worst_case_ms = cfg.lease_ms / 2 + calls_after_check * cfg.request_timeout_ms;
        assert!(
            worst_case_ms < cfg.lease_ms,
            "lease {} ms, timeout {} ms: the record can land {} ms after the first claim, \
             when the claims may already have expired (no margin left for slot waits or \
             clock offset)",
            cfg.lease_ms,
            cfg.request_timeout_ms,
            worst_case_ms
        );
    }
}
