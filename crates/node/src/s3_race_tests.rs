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
use crate::s3_store::{Claim, RequestRecord, S3Store};

pub(crate) const RUNS: usize = 1_000;
/// Short, so a run can wait past it quickly. Correctness must not depend on it (D-13).
pub(crate) const LEASE_MS: u64 = 40;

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
    };
    Arc::new(
        S3Store::connect(&cfg, (1..=n_resources).map(ambulance).collect())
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

/// The scenario of the F4 finding, end to end:
/// 1. holder A claims R1, R2 and reaches its last write (`requests/<A>`), where the fake
///    gateway stalls it;
/// 2. A's lease runs out;
/// 3. request B wants R2, R3 and tries to take R2 over;
/// 4. A's stalled write goes through.
/// Whatever B gets, no resource may end up in two committed plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fails until D-13 (next commit): 1000 of 1000 runs double-book R2"]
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
        tokio::time::sleep(Duration::from_millis(LEASE_MS + 10)).await; // A's lease is over
        let b = sb.commit(&rb, incident(2), plan(2, &[2, 3])).await;
        stalled.release();
        let a = a.await.unwrap();
        fake.clear_holds();

        let b_kind = format!("{b:?}").split(['(', ' ', '{']).next().unwrap().to_string();
        *b_outcomes.entry(b_kind).or_default() += 1;
        if !matches!(a, CommitOutcome::Committed) {
            bad.push(format!("run {run}: A ended {a:?}, expected Committed"));
        }
        bad.extend(violations(&fake, &bucket).into_iter().map(|v| format!("run {run}: {v}")));
    }
    println!("B outcomes: {b_outcomes:?}; violations: {}", bad.len());
    assert!(bad.is_empty(), "{} violations in {RUNS} runs, first: {:?}", bad.len(), bad.first());
}
