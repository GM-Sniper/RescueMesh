//! D-13: S3Store's commit vs. a takeover of an expired claim, with faults injected through
//! the in-process fake gateway (`fake_s3.rs`). No Docker, no SeaweedFS.
//! Findings and results: docs/p4-f4-check.md.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::config::{SharedStateConfig, StateBackend};
use common::domain::*;
use common::shared_state::{CommitOutcome, SharedState};

use crate::fake_s3::FakeS3;
use crate::s3_store::{Claim, Decision, RequestRecord, S3Store};

pub(crate) const RUNS: usize = 1_000;
/// Short, so a run can wait past it quickly. Correctness must not depend on it (D-13).
pub(crate) const LEASE_MS: u64 = 5;

pub(crate) fn ambulance(id: u64) -> Resource {
    Resource {
        id,
        rtype: ResourceType::Ambulance,
        quantity: 1,
        available: true,
        location: Zone::new(0, 0),
        lease_expiry: 0,
    }
}

pub(crate) fn incident(id: u64) -> Incident {
    Incident {
        id,
        owner: 1,
        category: Category::Medical,
        location: Zone::new(0, 0),
        severity: 5,
        timestamp: 0,
        status: IncidentStatus::Open,
        ttl_secs: 600,
    }
}

pub(crate) fn plan(incident_id: u64, resource_ids: &[u64]) -> Plan {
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

/// One node's store on `bucket` of the fake gateway.
pub(crate) async fn store(fake: &FakeS3, bucket: &str, lease_ms: u64, n_resources: u64) -> Arc<S3Store> {
    let cfg = SharedStateConfig {
        backend: StateBackend::S3,
        endpoint: fake.endpoint.clone(),
        bucket: bucket.into(),
        lease_ms,
        request_timeout_ms: 2_500,
        ..Default::default() // the directory fields (P4, Phase 2)
    };
    Arc::new(
        S3Store::connect_with(&cfg, (1..=n_resources).map(ambulance).collect(), fake.client.clone())
            .await
            .expect("fake gateway"),
    )
}

/// Every violation in `bucket` (empty = fine):
/// 1. no resource is in two stored plans (`requests/`);
/// 2. no partial commit: every resource of a stored plan has a claim naming that request
///    (incidents here are never resolved, so a committed plan's claims must all still exist).
pub(crate) fn violations(fake: &FakeS3, bucket: &str) -> Vec<String> {
    let mut bad = Vec::new();
    let mut owner: HashMap<u64, String> = HashMap::new();
    let records: Vec<RequestRecord> = fake
        .objects(bucket, "requests/")
        .iter()
        .map(|(_, body)| serde_json::from_slice(body).unwrap())
        .collect();
    let claims: HashMap<u64, Claim> = fake
        .objects(bucket, "claims/")
        .iter()
        .map(|(k, body)| {
            let id = k.trim_start_matches("claims/").parse().unwrap();
            (id, serde_json::from_slice(body).unwrap())
        })
        .collect();
    for rec in &records {
        let who = format!("incident {}", rec.plan.incident_id);
        for a in &rec.plan.assignments {
            if let Some(other) = owner.insert(a.resource_id, who.clone()) {
                bad.push(format!("R{} is in two committed plans: {other} and {who}", a.resource_id));
            }
            match claims.get(&a.resource_id) {
                Some(c) if c.assignment.incident_id == rec.plan.incident_id => {}
                Some(c) => bad.push(format!(
                    "partial commit: {who} holds R{} but its claim names incident {}",
                    a.resource_id, c.assignment.incident_id
                )),
                None => bad.push(format!("partial commit: {who} holds R{} with no claim", a.resource_id)),
            }
        }
    }
    bad
}

/// Waits (up to 5 s) until `bucket` has an object at `key`.
async fn until_exists(fake: &FakeS3, bucket: &str, key: &str) {
    for _ in 0..5_000 {
        if fake.objects(bucket, key).iter().any(|(k, _)| k == key) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("{key} never appeared");
}

/// The outcome's variant name, for tallies.
fn kind(o: &CommitOutcome) -> String {
    format!("{o:?}").split(['(', ' ', '{']).next().unwrap().to_string()
}

/// Waits past the lease of every claim written so far.
async fn past_the_lease() {
    tokio::time::sleep(Duration::from_millis(LEASE_MS + 3)).await;
}

/// The scenario of the F4 finding, end to end:
/// 1. holder A claims R1, R2 and reaches its last write (`requests/<A>`), where the fake
///    gateway stalls it;
/// 2. A's lease runs out;
/// 3. request B wants R2, R3 and tries to take R2 over;
/// 4. A's stalled write goes through.
/// Whatever B gets, no resource may end up in two committed plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn holder_stalled_past_its_lease_never_shares_a_resource_1000_runs() {
    let fake = FakeS3::start().await;
    let mut bad = Vec::new();
    let mut b_outcomes: HashMap<String, usize> = HashMap::new();
    for run in 0..RUNS {
        let bucket = format!("stall{run}");
        let (sa, sb) = (store(&fake, &bucket, LEASE_MS, 3).await, store(&fake, &bucket, LEASE_MS, 3).await);
        let (ra, rb) = (format!("a{run}-x"), format!("b{run}-x"));
        let mut hold = fake.hold_puts(&format!("requests/{ra}"));

        let a = {
            let (sa, ra) = (sa.clone(), ra.clone());
            tokio::spawn(async move { sa.commit(&ra, incident(1), plan(1, &[1, 2])).await })
        };
        let stalled = hold.next().await; // A is at its last write
        past_the_lease().await;
        let mut b_task = {
            let (sb, rb) = (sb.clone(), rb.clone());
            tokio::spawn(async move { sb.commit(&rb, incident(2), plan(2, &[2, 3])).await })
        };
        // While A stays stalled, B may write A's answer for it (D-13 roll-forward, after
        // finding A's COMMITTED decision). That write hits the same hold: let it through.
        let mut rolled_forward = false;
        let b = loop {
            tokio::select! {
                b = &mut b_task => break b.unwrap(),
                held = hold.next() => {
                    rolled_forward = true;
                    held.release();
                }
            }
        };
        stalled.release();
        let a = a.await.unwrap();
        fake.clear_holds();

        *b_outcomes.entry(kind(&b)).or_default() += 1;
        if rolled_forward {
            *b_outcomes.entry("B rolled A forward".into()).or_default() += 1;
        }
        // D-13: A's COMMITTED decision was written before the stall, so B cannot abort it.
        if b != (CommitOutcome::ResourceTaken { resource_id: 2 }) {
            bad.push(format!("run {run}: B ended {b:?}, expected ResourceTaken on R2"));
        }
        if !matches!(a, CommitOutcome::Committed) {
            bad.push(format!("run {run}: A ended {a:?}, expected Committed"));
        }
        bad.extend(violations(&fake, &bucket).into_iter().map(|v| format!("run {run}: {v}")));
    }
    println!("B outcomes: {b_outcomes:?}; violations: {}", bad.len());
    assert!(bad.is_empty(), "{} violations in {RUNS} runs, first: {:?}", bad.len(), bad.first());
}

/// D-13's arbitration point itself: A (the holder) and B (taking A's expired R2 over) both
/// reach `decisions/<A>/<attempt>`, and the fake gateway decides who lands first:
/// - even runs: A's `COMMITTED` first, so B's abort fails and B must leave R2 alone;
/// - odd runs: B's `ABORTED` first, so A's commit fails, A gives R1 back and plans again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_and_abort_race_on_one_record_both_orders_1000_runs() {
    let fake = FakeS3::start().await;
    let mut bad = Vec::new();
    for run in 0..RUNS {
        let bucket = format!("order{run}");
        let (sa, sb) = (store(&fake, &bucket, LEASE_MS, 3).await, store(&fake, &bucket, LEASE_MS, 3).await);
        let (ra, rb) = (format!("a{run}-x"), format!("b{run}-x"));
        let mut hold = fake.hold_puts(&format!("decisions/{ra}/"));

        let a = {
            let (sa, ra) = (sa.clone(), ra.clone());
            tokio::spawn(async move { sa.commit(&ra, incident(1), plan(1, &[1, 2])).await })
        };
        let commit = hold.next().await; // A: claims held, about to write COMMITTED
        assert!(commit.body_str().contains("COMMITTED"));
        past_the_lease().await;
        let b = {
            let (sb, rb) = (sb.clone(), rb.clone());
            tokio::spawn(async move { sb.commit(&rb, incident(2), plan(2, &[2, 3])).await })
        };
        let abort = hold.next().await; // B: about to abort A's attempt
        assert!(abort.body_str().contains("ABORTED"));
        assert_eq!(commit.key, abort.key, "both race on the same record");
        let key = commit.key.clone();

        let a_first = run % 2 == 0;
        let (first, second) = if a_first { (commit, abort) } else { (abort, commit) };
        first.release();
        until_exists(&fake, &bucket, &key).await;
        second.release();
        let (a, b) = (a.await.unwrap(), b.await.unwrap());
        fake.clear_holds();

        let taken = CommitOutcome::ResourceTaken { resource_id: 2 };
        let (want_a, want_b) = if a_first {
            (CommitOutcome::Committed, taken)
        } else {
            (taken, CommitOutcome::Committed)
        };
        if a != want_a || b != want_b {
            bad.push(format!("run {run} (A first: {a_first}): A {a:?}, B {b:?}"));
        }
        if !a_first && !fake.objects(&bucket, "claims/1").is_empty() {
            bad.push(format!("run {run}: aborted A did not give R1 back"));
        }
        bad.extend(violations(&fake, &bucket).into_iter().map(|v| format!("run {run}: {v}")));
    }
    println!("violations: {}", bad.len());
    assert!(bad.is_empty(), "{} violations in {RUNS} runs, first: {:?}", bad.len(), bad.first());
}

/// A node crashes after its `COMMITTED` decision but before `requests/<A>`: the fake gateway
/// fails that write. The commit must be neither lost nor doubled. One recovery path per run,
/// in turn:
/// 0. another request B wants R2 after the lease: B must not get it, and A's answer appears;
/// 1. the client retries A on another node at once: it gets A's original plan back;
/// 2. the sweeper rolls it forward.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_after_committed_before_the_answer_is_finished_not_lost_1000_runs() {
    let fake = FakeS3::start().await;
    let mut bad = Vec::new();
    let a_plan = plan(1, &[1, 2]);
    for run in 0..RUNS {
        let bucket = format!("crash{run}");
        let (sa, sb) = (store(&fake, &bucket, LEASE_MS, 3).await, store(&fake, &bucket, LEASE_MS, 3).await);
        let ra = format!("a{run}-x");
        let mut hold = fake.hold_puts(&format!("requests/{ra}"));
        let a = {
            let (sa, ra, p) = (sa.clone(), ra.clone(), a_plan.clone());
            tokio::spawn(async move { sa.commit(&ra, incident(1), p).await })
        };
        hold.next().await.fail(); // the "crash": the answer never reaches the gateway
        let a = a.await.unwrap();
        fake.clear_holds();
        if !matches!(a, CommitOutcome::StateUnavailable(_)) {
            bad.push(format!("run {run}: A ended {a:?}, expected StateUnavailable"));
        }
        if sb.lookup_request(&ra).await.unwrap().is_some() {
            bad.push(format!("run {run}: answer present before recovery"));
        }

        match run % 3 {
            0 => {
                past_the_lease().await;
                let b = sb.commit(&format!("b{run}-x"), incident(2), plan(2, &[2, 3])).await;
                if b != (CommitOutcome::ResourceTaken { resource_id: 2 }) {
                    bad.push(format!("run {run}: B ended {b:?}, expected ResourceTaken on R2"));
                }
            }
            1 => {
                let retry = sb.commit(&ra, incident(1), a_plan.clone()).await;
                if retry != CommitOutcome::AlreadyCommitted(a_plan.clone()) {
                    bad.push(format!("run {run}: retry ended {retry:?}"));
                }
            }
            _ => {
                sb.sweep_claims().await.unwrap();
            }
        }
        match sb.lookup_request(&ra).await.unwrap() {
            Some(p) if p == a_plan => {}
            other => bad.push(format!("run {run} (path {}): lookup gave {other:?}", run % 3)),
        }
        bad.extend(violations(&fake, &bucket).into_iter().map(|v| format!("run {run}: {v}")));
    }
    println!("violations: {}", bad.len());
    assert!(bad.is_empty(), "{} violations in {RUNS} runs, first: {:?}", bad.len(), bad.first());
}

/// Unchanged by D-13: a retry of a committed request gets the stored plan and writes nothing.
#[tokio::test]
async fn retry_and_lookup_return_the_stored_plan_as_before() {
    let fake = FakeS3::start().await;
    let (s1, s2) = (store(&fake, "retry", 10_000, 3).await, store(&fake, "retry", 10_000, 3).await);
    let p = plan(1, &[1, 2]);
    assert_eq!(s1.commit("r1", incident(1), p.clone()).await, CommitOutcome::Committed);
    let decisions = fake.objects("retry", "decisions/").len();
    // Another node, even with a different plan: the stored one comes back.
    assert_eq!(
        s2.commit("r1", incident(1), plan(1, &[3])).await,
        CommitOutcome::AlreadyCommitted(p.clone())
    );
    assert_eq!(s2.lookup_request("r1").await.unwrap(), Some(p));
    assert_eq!(fake.objects("retry", "decisions/").len(), decisions, "a retry starts no attempt");
    assert!(fake.objects("retry", "claims/3").is_empty(), "nor claims anything");
}

#[tokio::test]
async fn incident_ttl_marks_expired_releases_resources_and_wins_over_later_resolve() {
    let fake = FakeS3::start().await;
    let s = store(&fake, "ttl-expired", 10_000, 1).await;
    assert_eq!(s.commit("r1", incident(1), plan(1, &[1])).await, CommitOutcome::Committed);

    s.expire_incident(1).await.unwrap();
    s.resolve("resolve-after-ttl", 1).await.unwrap();
    let (_, body) = fake.objects("ttl-expired", "requests/r1").remove(0);
    let record: RequestRecord = serde_json::from_slice(&body).unwrap();
    assert_eq!(record.incident.status, IncidentStatus::Expired);
    assert!(fake.objects("ttl-expired", "claims/").is_empty());
    assert_eq!(s.commit("r2", incident(2), plan(2, &[1])).await, CommitOutcome::Committed);
}

#[tokio::test]
async fn resolve_before_incident_ttl_keeps_the_resolved_status() {
    let fake = FakeS3::start().await;
    let s = store(&fake, "ttl-resolved", 10_000, 1).await;
    assert_eq!(s.commit("r1", incident(1), plan(1, &[1])).await, CommitOutcome::Committed);

    s.resolve("resolve-first", 1).await.unwrap();
    s.expire_incident(1).await.unwrap();
    let (_, body) = fake.objects("ttl-resolved", "requests/r1").remove(0);
    let record: RequestRecord = serde_json::from_slice(&body).unwrap();
    assert_eq!(record.incident.status, IncidentStatus::Resolved);
    assert!(fake.objects("ttl-resolved", "claims/").is_empty());
}

/// Many requests on three nodes, every claim expired at once (1 ms lease): takeovers and
/// commits interleave as much as they can. Nothing may be booked twice or half-committed, and
/// every request told `Committed` finds its own plan stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_requests_with_instant_lease_expiry_never_double_book_1000_runs() {
    let fake = FakeS3::start().await;
    let mut bad = Vec::new();
    let mut outcomes: HashMap<String, usize> = HashMap::new();
    let mut seed: u64 = 0x5eed;
    let mut next = move |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for run in 0..RUNS {
        let bucket = format!("chaos{run}");
        let mut nodes = Vec::new();
        for _ in 0..3 {
            nodes.push(store(&fake, &bucket, 1, 5).await);
        }
        let mut tasks = Vec::new();
        for r in 0..6u64 {
            let size = 1 + next(3);
            let mut ids: Vec<u64> = Vec::new();
            while (ids.len() as u64) < size {
                let id = 1 + next(5);
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            let p = plan(100 + r, &ids);
            let node = nodes[next(3) as usize].clone();
            let rid = format!("r{run}-{r}");
            tasks.push(tokio::spawn(async move {
                let mut last = CommitOutcome::Pending;
                for _ in 0..5 {
                    last = node.commit(&rid, incident(100 + r), p.clone()).await;
                    if !matches!(last, CommitOutcome::ResourceTaken { .. }) {
                        break;
                    }
                }
                (rid, p, last)
            }));
        }
        for t in tasks {
            let (rid, p, outcome) = t.await.unwrap();
            *outcomes.entry(kind(&outcome)).or_default() += 1;
            let stored = nodes[0].lookup_request(&rid).await.unwrap();
            match &outcome {
                CommitOutcome::Committed if stored.as_ref() != Some(&p) => {
                    bad.push(format!("run {run}: {rid} Committed but stored {stored:?}"))
                }
                CommitOutcome::ResourceTaken { .. } if stored.is_some() => {
                    bad.push(format!("run {run}: {rid} told ResourceTaken but has an answer"))
                }
                CommitOutcome::StateUnavailable(e) => bad.push(format!("run {run}: {rid}: {e}")),
                _ => {}
            }
        }
        bad.extend(violations(&fake, &bucket).into_iter().map(|v| format!("run {run}: {v}")));
    }
    println!("outcomes: {outcomes:?}; violations: {}", bad.len());
    assert!(bad.is_empty(), "{} violations in {RUNS} runs, first: {:?}", bad.len(), bad.first());
}

/// SeaweedFS answers 404 (not 412) to `If-Match` on a deleted key, and the fake now does too.
/// A takeover reads an expired claim, aborts its attempt, then swaps the claim with `If-Match`;
/// here the claim is deleted just before that swap (its owner's release, or the sweeper). The
/// taker must treat the 404 as a lost swap and look again (the resource is free), not fail with
/// `StateUnavailable`: live, 801 of 6000 requests failed that way before the fix.
#[tokio::test]
async fn takeover_swap_on_a_claim_deleted_meanwhile_looks_again_and_commits() {
    let fake = FakeS3::start().await;
    let s = store(&fake, "gone", 10_000, 1).await;
    let url = format!("{}/gone/claims/1", fake.endpoint);
    let ghost = Claim {
        request_id: "ghost".into(),
        attempt_id: "x".into(),
        assignment: Assignment { incident_id: 9, resource_id: 1, score: 0.5 },
        expires_at_ms: 1, // long expired, and its attempt never decided
        confirmed: false,
    };
    let put = fake.client.put(&url).body(serde_json::to_vec(&ghost).unwrap()).send().await.unwrap();
    assert!(put.status().is_success());

    let mut hold = fake.hold_puts("claims/1");
    let b = {
        let s = s.clone();
        tokio::spawn(async move { s.commit("b", incident(2), plan(2, &[1])).await })
    };
    hold.next().await.release(); // B's create: loses, the ghost's claim is there
    let swap = hold.next().await; // B's If-Match swap, after aborting the ghost's attempt
    assert!(swap.body_str().contains("\"request_id\":\"b\""));
    let del = fake.client.delete(&url).send().await.unwrap();
    assert!(del.status().is_success(), "the claim is deleted before B's swap lands");
    fake.clear_holds(); // B's later writes (create again, confirm) go straight through
    swap.release();

    assert_eq!(b.await.unwrap(), CommitOutcome::Committed);
    assert_eq!(s.lookup_request("b").await.unwrap(), Some(plan(2, &[1])));
    assert!(violations(&fake, "gone").is_empty());
}

/// Garbage: once a request has its answer and its claims are confirmed, the sweeper deletes
/// every decision record of that request; an ABORTED record of a request with no answer stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sweeper_collects_decisions_of_answered_requests_only() {
    let fake = FakeS3::start().await;
    let (sa, sb) = (store(&fake, "gc", LEASE_MS, 3).await, store(&fake, "gc", LEASE_MS, 3).await);
    // A is aborted by B at its commit point (the odd case above).
    let mut hold = fake.hold_puts("decisions/a/");
    let a = {
        let sa = sa.clone();
        tokio::spawn(async move { sa.commit("a", incident(1), plan(1, &[1, 2])).await })
    };
    let commit = hold.next().await;
    past_the_lease().await;
    let b = {
        let sb = sb.clone();
        tokio::spawn(async move { sb.commit("b", incident(2), plan(2, &[2, 3])).await })
    };
    let abort = hold.next().await;
    let key = abort.key.clone();
    abort.release();
    until_exists(&fake, "gc", &key).await;
    commit.release();
    assert_eq!(b.await.unwrap(), CommitOutcome::Committed);
    assert_eq!(a.await.unwrap(), CommitOutcome::ResourceTaken { resource_id: 2 });
    fake.clear_holds();

    sb.sweep_claims().await.unwrap();
    let left: Vec<String> = fake.objects("gc", "decisions/").into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, vec![key.clone()], "only A's ABORTED record stays (A has no answer)");
    let (_, body) = fake.objects("gc", &key).remove(0);
    assert!(matches!(
        serde_json::from_slice::<Decision>(&body).unwrap(),
        Decision::Aborted { .. }
    ));

    // A plans again (a new attempt) and commits: now A is answered too.
    assert_eq!(sa.commit("a", incident(1), plan(1, &[1])).await, CommitOutcome::Committed);
    sb.sweep_claims().await.unwrap();
    assert!(fake.objects("gc", "decisions/").is_empty(), "every request answered: nothing left");
    assert!(violations(&fake, "gc").is_empty());
    assert_eq!(sa.lookup_request("a").await.unwrap(), Some(plan(1, &[1])));
}

/// The two D-13 checks that need no held write, against a live gateway (SeaweedFS 4.56 in
/// Docker: deploy/seaweedfs-docker). The other four stall one PUT at the gateway, which only
/// the fake can do.
///   RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_race_tests::live -- --ignored --test-threads=1
/// Each test uses one bucket (SeaweedFS gives every bucket its own volumes, so a bucket per run
/// would use up the cluster); each chaos run has its own resource ids instead. A test empties
/// and deletes its bucket at the end, and fails if it cannot.
mod live {
    use super::*;

    fn endpoint() -> String {
        std::env::var("RESCUEMESH_S3").unwrap_or_else(|_| "http://127.0.0.1:8333".into())
    }

    fn bucket(tag: &str) -> String {
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        format!("d13-live-{tag}-{ms}")
    }

    /// One client for every store of a test, so the runs reuse connections.
    fn client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(2_500))
            .pool_max_idle_per_host(128)
            .build()
            .unwrap()
    }

    async fn store(
        http: &reqwest::Client,
        bucket: &str,
        lease_ms: u64,
        ids: std::ops::RangeInclusive<u64>,
    ) -> Arc<S3Store> {
        let cfg = SharedStateConfig {
            backend: StateBackend::S3,
            endpoint: endpoint(),
            bucket: bucket.into(),
            lease_ms,
            request_timeout_ms: 2_500,
            ..Default::default() // the directory fields (P4, Phase 2)
        };
        Arc::new(
            S3Store::connect_with(&cfg, ids.map(ambulance).collect(), http.clone())
                .await
                .expect("is the gateway running?"),
        )
    }

    async fn claim(http: &reqwest::Client, bucket: &str, id: u64) -> Option<Claim> {
        let resp = http
            .get(format!("{}/{bucket}/claims/{id}", endpoint()))
            .send()
            .await
            .unwrap();
        match resp.status().as_u16() {
            404 => None,
            200 => Some(serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap()),
            s => panic!("GET claims/{id}: HTTP {s}"),
        }
    }

    /// Number of objects under `prefix` (ListObjectsV2; the tests stay under 1000 keys).
    async fn count(http: &reqwest::Client, bucket: &str, prefix: &str) -> usize {
        let body = http
            .get(format!("{}/{bucket}?list-type=2&prefix={prefix}", endpoint()))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        body.matches("<Key>").count()
    }

    #[tokio::test]
    #[ignore]
    async fn live_retry_and_lookup_return_the_stored_plan_as_before() {
        let (http, b) = (client(), bucket("retry"));
        let (s1, s2) = (store(&http, &b, 10_000, 1..=3).await, store(&http, &b, 10_000, 1..=3).await);
        let p = plan(1, &[1, 2]);
        assert_eq!(s1.commit("r1", incident(1), p.clone()).await, CommitOutcome::Committed);
        let decisions = count(&http, &b, "decisions/").await;
        assert_eq!(
            s2.commit("r1", incident(1), plan(1, &[3])).await,
            CommitOutcome::AlreadyCommitted(p.clone())
        );
        assert_eq!(s2.lookup_request("r1").await.unwrap(), Some(p));
        assert_eq!(count(&http, &b, "decisions/").await, decisions, "a retry starts no attempt");
        assert!(claim(&http, &b, 3).await.is_none(), "nor claims anything");
        s1.drop_bucket().await.expect("empty and delete the test bucket");
    }

    /// `racing_requests_with_instant_lease_expiry_never_double_book_1000_runs` on SeaweedFS:
    /// 6 requests on 3 nodes per run over 5 resources, 1 ms lease, the same checks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn live_racing_requests_with_instant_lease_expiry_never_double_book_1000_runs() {
        let (http, b) = (client(), bucket("chaos"));
        let mut last = None;
        let mut bad = Vec::new();
        // A request that timed out (2.5 s) is `StateUnavailable`, the designed answer when the
        // gateway is slow: the client retries. Counted and shown, not a failure; the safety
        // checks below still run on everything that was stored.
        let mut timeouts = Vec::new();
        let mut outcomes: HashMap<String, usize> = HashMap::new();
        let mut seed: u64 = 0x5eed;
        let mut next = move |n: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        // D13_LIVE_RUNS=n: a shorter run, for diagnosis.
        let runs: u64 = std::env::var("D13_LIVE_RUNS").ok().and_then(|v| v.parse().ok()).unwrap_or(RUNS as u64);
        for run in 0..runs {
            let base = run * 5;
            let mut nodes = Vec::new();
            for _ in 0..3 {
                nodes.push(store(&http, &b, 1, base + 1..=base + 5).await);
            }
            last = Some(nodes[0].clone());
            let mut tasks = Vec::new();
            for r in 0..6u64 {
                let size = 1 + next(3);
                let mut ids: Vec<u64> = Vec::new();
                while (ids.len() as u64) < size {
                    let id = base + 1 + next(5);
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                }
                let inc = run * 10 + r;
                let p = plan(inc, &ids);
                let node = nodes[next(3) as usize].clone();
                let rid = format!("r{run}-{r}");
                tasks.push(tokio::spawn(async move {
                    let mut last = CommitOutcome::Pending;
                    for _ in 0..5 {
                        last = node.commit(&rid, incident(inc), p.clone()).await;
                        if !matches!(last, CommitOutcome::ResourceTaken { .. }) {
                            break;
                        }
                    }
                    (rid, p, last)
                }));
            }
            let mut owner: HashMap<u64, u64> = HashMap::new();
            for t in tasks {
                let (rid, p, outcome) = t.await.unwrap();
                *outcomes.entry(kind(&outcome)).or_default() += 1;
                let stored = nodes[0].lookup_request(&rid).await.unwrap();
                match &outcome {
                    CommitOutcome::Committed if stored.as_ref() != Some(&p) => {
                        bad.push(format!("run {run}: {rid} Committed but stored {stored:?}"))
                    }
                    CommitOutcome::ResourceTaken { .. } if stored.is_some() => {
                        bad.push(format!("run {run}: {rid} told ResourceTaken but has an answer"))
                    }
                    CommitOutcome::StateUnavailable(e) if e.to_string().contains("timed out") => {
                        timeouts.push(format!("run {run}: {rid}: {e}"))
                    }
                    CommitOutcome::StateUnavailable(e) => bad.push(format!("run {run}: {rid}: {e}")),
                    _ => {}
                }
                // The fake's `violations`, from the stored plans of this run's requests.
                for a in stored.iter().flat_map(|s| s.assignments.iter()) {
                    if let Some(other) = owner.insert(a.resource_id, a.incident_id) {
                        bad.push(format!(
                            "run {run}: R{} is in two committed plans: {other} and {}",
                            a.resource_id, a.incident_id
                        ));
                    }
                    match claim(&http, &b, a.resource_id).await {
                        Some(c) if c.assignment.incident_id == a.incident_id => {}
                        c => bad.push(format!(
                            "run {run}: partial commit: incident {} holds R{} but the claim is {c:?}",
                            a.incident_id, a.resource_id
                        )),
                    }
                }
            }
        }
        println!("outcomes: {outcomes:?}; gateway timeouts: {}; violations: {}", timeouts.len(), bad.len());
        for v in timeouts.iter().take(3).chain(bad.iter().take(10)) {
            println!("  {v}");
        }
        last.unwrap().drop_bucket().await.expect("empty and delete the test bucket");
        assert!(bad.is_empty(), "{} violations in {runs} runs, first: {:?}", bad.len(), bad.first());
    }
}
