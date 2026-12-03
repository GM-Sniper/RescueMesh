//! Design B (#103): a plan may name client-owned resources. The cloud claims only its own
//! resources (owner 0); an owned assignment is kept in the plan as a recommendation and never
//! claimed, so it never competes with the owner's lease. The same scenarios run on both
//! stores: in memory, and S3 on the in-process fake gateway (no Docker).
//!
//! In the final system there are no owner-0 resources at all (every resource is a client
//! offer), so "a plan of owned resources only" is the normal case there; the mixed plans keep
//! the Phase 1 reproduction setup (seeded cloud resources) tested too.

use common::domain::*;
use common::shared_state::{CommitOutcome, SharedState};

use crate::fake_s3::FakeS3;
use crate::s3_race_tests::{ambulance, incident, store as s3_store, violations};
use crate::store::InMemoryStore;

const OWNER: u32 = 10_001;
const OTHER_OWNER: u32 = 10_002;
/// A client's resource ID. IDs are per owner, so it may equal a cloud resource's ID.
const OFFER: u64 = 501;
/// Cloud resources 1..=3 in every store here.
const CLOUD: u64 = 3;
/// Long, so no claim runs out during a test.
const LEASE_MS: u64 = 10_000;

fn cloud(incident_id: u64, resource_id: u64) -> Assignment {
    Assignment { incident_id, resource_id, score: 0.5, owner: 0 }
}

fn owned(incident_id: u64, resource_id: u64, owner: u32) -> Assignment {
    Assignment { incident_id, resource_id, score: 0.5, owner }
}

fn plan(incident_id: u64, assignments: Vec<Assignment>) -> Plan {
    Plan { incident_id, priority: 1.0, assignments }
}

/// The cloud resources that are claimed right now, sorted.
async fn claimed<S: SharedState>(s: &S) -> Vec<u64> {
    let mut ids: Vec<u64> = s.snapshot().await.unwrap().assignments.iter().map(|a| a.resource_id).collect();
    ids.sort();
    ids
}

fn memory() -> InMemoryStore {
    InMemoryStore::new((1..=CLOUD).map(ambulance).collect())
}

// ---- The scenarios, on any store ------------------------------------------------------------

/// The issue's "done when": a plan with one cloud and one owned resource commits and claims
/// only the cloud one; a second plan naming the same owned resource also commits.
async fn mixed_plan_claims_only_the_cloud_resource<S: SharedState>(s: &S) {
    let first = plan(1, vec![cloud(1, 1), owned(1, OFFER, OWNER)]);
    assert_eq!(s.commit("r1", incident(1), first.clone()).await, CommitOutcome::Committed);
    assert_eq!(claimed(s).await, vec![1], "only the cloud resource is claimed");
    assert_eq!(
        s.lookup_request("r1").await.unwrap(),
        Some(first.clone()),
        "the owned resource is kept in the stored plan, with its owner"
    );

    let second = plan(2, vec![cloud(2, 2), owned(2, OFFER, OWNER)]);
    assert_eq!(
        s.commit("r2", incident(2), second).await,
        CommitOutcome::Committed,
        "the same owned resource again: the owner decides, not the cloud"
    );
    assert_eq!(claimed(s).await, vec![1, 2]);

    // The cloud rule is unchanged: a cloud resource still goes to one plan only.
    assert_eq!(
        s.commit("r3", incident(3), plan(3, vec![cloud(3, 1), owned(3, OFFER, OWNER)])).await,
        CommitOutcome::ResourceTaken { resource_id: 1 }
    );

    // Idempotency is unchanged: a retry of r1 gets its stored plan and claims nothing new.
    assert_eq!(
        s.commit("r1", incident(1), plan(1, vec![cloud(1, 3)])).await,
        CommitOutcome::AlreadyCommitted(first)
    );
    assert_eq!(claimed(s).await, vec![1, 2], "the retry claimed nothing");
}

/// The final system's normal case: only owned resources. It commits (not queued), claims
/// nothing, and an owned ID that equals a cloud ID does not touch the cloud resource.
async fn owned_only_plan_commits_and_claims_nothing<S: SharedState>(s: &S) {
    let p = plan(1, vec![owned(1, OFFER, OWNER), owned(1, OFFER + 1, OTHER_OWNER)]);
    assert_eq!(s.commit("r1", incident(1), p.clone()).await, CommitOutcome::Committed);
    assert!(claimed(s).await.is_empty(), "no claim for an owned resource");
    assert!(s.pending(10).await.unwrap().is_empty(), "a plan of owned resources is an answer, not queued");
    assert_eq!(s.lookup_request("r1").await.unwrap(), Some(p));

    // Client 10001's resource 1 is not cloud resource 1.
    assert_eq!(s.commit("r2", incident(2), plan(2, vec![owned(2, 1, OWNER)])).await, CommitOutcome::Committed);
    assert!(claimed(s).await.is_empty());
    assert_eq!(
        s.commit("r3", incident(3), plan(3, vec![cloud(3, 1)])).await,
        CommitOutcome::Committed,
        "cloud resource 1 is still free"
    );
    assert_eq!(claimed(s).await, vec![1]);
}

/// Resolve frees the incident's cloud claims; the owned resource never had one, and a new plan
/// can name both again.
async fn resolve_frees_only_cloud_claims<S: SharedState>(s: &S) {
    let p = plan(1, vec![cloud(1, 1), owned(1, OFFER, OWNER)]);
    assert_eq!(s.commit("r1", incident(1), p).await, CommitOutcome::Committed);
    s.resolve("res-1", 1).await.unwrap();
    assert!(claimed(s).await.is_empty(), "the cloud claim is released");

    let again = plan(2, vec![cloud(2, 1), owned(2, OFFER, OWNER)]);
    assert_eq!(s.commit("r2", incident(2), again).await, CommitOutcome::Committed);
    assert_eq!(claimed(s).await, vec![1]);
}

/// One owned resource named twice in one plan is a broken plan: refused, nothing written.
async fn an_owned_resource_twice_in_one_plan_is_refused<S: SharedState>(s: &S) {
    let p = plan(1, vec![cloud(1, 1), owned(1, OFFER, OWNER), owned(1, OFFER, OWNER)]);
    assert_eq!(s.commit("r1", incident(1), p).await, CommitOutcome::ResourceTaken { resource_id: OFFER });
    assert!(claimed(s).await.is_empty(), "nothing claimed");
    assert_eq!(s.lookup_request("r1").await.unwrap(), None, "nothing stored");
}

// ---- In memory ------------------------------------------------------------------------------

#[tokio::test]
async fn memory_mixed_plan_claims_only_the_cloud_resource() {
    mixed_plan_claims_only_the_cloud_resource(&memory()).await;
}

#[tokio::test]
async fn memory_owned_only_plan_commits_and_claims_nothing() {
    owned_only_plan_commits_and_claims_nothing(&memory()).await;
}

#[tokio::test]
async fn memory_resolve_frees_only_cloud_claims() {
    resolve_frees_only_cloud_claims(&memory()).await;
}

#[tokio::test]
async fn memory_an_owned_resource_twice_in_one_plan_is_refused() {
    an_owned_resource_twice_in_one_plan_is_refused(&memory()).await;
}

// ---- S3 (fake gateway) ----------------------------------------------------------------------

/// A fresh S3 store (cloud resources 1..=3) on its own bucket of the fake gateway.
async fn s3(bucket: &str) -> (FakeS3, std::sync::Arc<crate::s3_store::S3Store>) {
    let fake = FakeS3::start().await;
    let s = s3_store(&fake, bucket, LEASE_MS, CLOUD).await;
    (fake, s)
}

/// After a scenario: no `claims/<id>` object for anything but a cloud resource.
fn only_cloud_claims(fake: &FakeS3, bucket: &str) {
    let claims: Vec<String> = fake.objects(bucket, "claims/").into_iter().map(|(k, _)| k).collect();
    assert!(
        claims.iter().all(|k| k.trim_start_matches("claims/").parse::<u64>().unwrap() <= CLOUD),
        "only cloud resources have claims: {claims:?}"
    );
}

/// `only_cloud_claims`, plus the store's own invariants (no cloud resource in two plans, no
/// partial commit). Only for scenarios without a resolve: `violations()` reads every stored
/// plan as still holding its resources, so a resource freed by a resolve and planned again
/// looks like "in two plans" to it.
fn only_cloud_claims_and_no_violations(fake: &FakeS3, bucket: &str) {
    only_cloud_claims(fake, bucket);
    let bad = violations(fake, bucket);
    assert!(bad.is_empty(), "{bad:?}");
}

#[tokio::test]
async fn s3_mixed_plan_claims_only_the_cloud_resource() {
    let (fake, s) = s3("owned-mixed").await;
    mixed_plan_claims_only_the_cloud_resource(s.as_ref()).await;
    only_cloud_claims_and_no_violations(&fake, "owned-mixed");
}

#[tokio::test]
async fn s3_owned_only_plan_commits_and_claims_nothing() {
    let (fake, s) = s3("owned-only").await;
    owned_only_plan_commits_and_claims_nothing(s.as_ref()).await;
    only_cloud_claims_and_no_violations(&fake, "owned-only");
}

#[tokio::test]
async fn s3_resolve_frees_only_cloud_claims() {
    let (fake, s) = s3("owned-resolve").await;
    resolve_frees_only_cloud_claims(s.as_ref()).await;
    only_cloud_claims(&fake, "owned-resolve");
}

#[tokio::test]
async fn s3_an_owned_resource_twice_in_one_plan_is_refused() {
    let (fake, s) = s3("owned-twice").await;
    an_owned_resource_twice_in_one_plan_is_refused(s.as_ref()).await;
    only_cloud_claims_and_no_violations(&fake, "owned-twice");
}

