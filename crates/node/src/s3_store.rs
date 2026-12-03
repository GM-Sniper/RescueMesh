//! P5, Step C: the shared-state backend on SeaweedFS, through its S3 gateway.
//!
//! Implements P4's `SharedState` trait, so the handler, the election and the rejoin rule do
//! not change. Chosen because P4's spike (Oct 23) found the S3 gateway is the only SeaweedFS
//! front door with a real create-if-absent (8 of 8 rounds across two gateways), and P5
//! re-tested it on Oct 31 (10 of 10 rounds, 24 racing creates, exactly one winner) together
//! with compare-and-swap through `If-Match` (24 racing swaps, exactly one winner).
//! Full reasoning: DESIGN_LOG.md, "P5: Shared-state backend".
//!
//! # Objects in the bucket
//! | Key                    | Body (JSON)                                      | Written how              |
//! |------------------------|--------------------------------------------------|--------------------------|
//! | `resources/<id>`       | `Resource`                                       | create-if-absent, once   |
//! | `claims/<resource_id>` | `Claim { request_id, assignment, expires_at_ms, confirmed }` | create-if-absent, or swap with `If-Match` |
//! | `decisions/<request_id>/<attempt_id>` | `Decision`: `COMMITTED { incident, plan }` or `ABORTED { by_request, by_attempt, resource_id, reason, at_ms }` | create-if-absent: **the commit point** (D-13) |
//! | `requests/<request_id>`| `RequestRecord { incident, plan, attempt_id }`   | create-if-absent: the answer, written right after `COMMITTED` |
//! | `pending/<since_ms>-<request_id>` | `PendingIncident { request_id, incident, since_ms }` | create-if-absent; deleted once served |
//! | `queued/<request_id>`  | the same `PendingIncident`                       | create-if-absent: "this request is waiting" |
//!
//! # No free resource (P1, Phase 1 fix)
//! An empty plan is never written to `requests/`: a stored plan is final, so every retry got
//! "nothing" even after resources were freed. The incident goes to `pending/` instead and the
//! commit returns `Pending`. The key starts with the time (zero-padded), so one listing of
//! `pending/` is already oldest first; `queued/<request_id>` says a request is already waiting, so a
//! client asking again keeps its place instead of adding a second entry. Each node's dispatcher (`dispatch.rs`) commits queued
//! incidents through the normal commit below, so serving the queue is exactly as safe as
//! serving a client: one plan per request_id, one holder per resource.
//!
//! # Commit, step by step (D-13)
//! Every call to `commit` is one *attempt* with a fresh random `attempt_id`.
//! 1. `requests/<id>` exists: `AlreadyCommitted` with that plan.
//! 2. Claim every planned resource, lowest id first. A claim names `(request_id, attempt_id)`.
//!    A claim already there may be taken over only after its holder attempt is **aborted**
//!    (see "Takeover"). If it cannot be: release what we claimed and return `ResourceTaken`.
//! 3. Create `decisions/<id>/<attempt_id>` as `COMMITTED` (create-if-absent). **This is the
//!    commit point.** 412 means someone aborted this attempt first: release our claims and
//!    return `ResourceTaken`, so the handler plans again as a new attempt.
//! 4. Create `requests/<id>` (create-if-absent) from the decision, as before. Won: confirm the
//!    claims (best effort) and return `Committed`. Lost to another attempt of the same request:
//!    release our claims and return `AlreadyCommitted` with the stored plan.
//!
//! # Takeover (D-13)
//! A claim of another attempt is free only if that attempt can never commit with it:
//! - its incident is resolved; or `requests/<its request>` exists and names another attempt
//!   (or does not use this resource): that attempt lost for good; or
//! - we create its decision record as `ABORTED` (create-if-absent). If that succeeds, the
//!   holder's step 3 will fail, so the resource is ours to swap (`If-Match` on the claim's
//!   ETag, as before). If it fails because the record says `COMMITTED`, the holder won: the
//!   resource is held, and we write its `requests/` record for it if it is missing.
//!
//! Holder and taker race on ONE create-if-absent key, so exactly one of "the holder commits"
//! and "the taker aborts it" happens, however slow either of them is.
//!
//! # What the lease still does
//! Only **when** another request may try to abort the holder: before `expires_at_ms` it leaves
//! the claim alone, so a live commit is not disturbed. No correctness decision depends on time
//! or on clocks agreeing. A claim of an earlier attempt of the **same** request may be settled
//! at once (a client retry after a crash need not wait for the lease).
//!
//! # Crash after `COMMITTED`, before `requests/`
//! The decision record holds the incident and the plan, so anyone can finish the commit: a
//! takeover that meets one of its claims, a retry of the same request that meets one, or the
//! sweeper (every 5 s), writes `requests/<id>` from it (create-if-absent, so at most once).
//!
//! # Garbage
//! The sweeper deletes decision records once `requests/<id>` exists (an answer is final, so no
//! other attempt of that request matters again), keeping the winner's own record until none
//! of its claims is unconfirmed. `ABORTED` records of requests that never got an answer are
//! kept: deleting one would let a stalled attempt commit later. There is one per takeover,
//! which only follows a crash or a stall, and the bucket is reset between runs. Claims of
//! aborted attempts are removed by the sweeper (or taken over) like any free claim.

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use common::config::SharedStateConfig;
use common::domain::{
    Assignment, Incident, IncidentId, IncidentStatus, Plan, Resource, ResourceId, Snapshot,
};
use common::shared_state::{CommitOutcome, PendingIncident, SharedState, StateUnavailable};
use futures_util::future::join_all;
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::sync::RwLock;

/// One resource held by one request (see the module docs).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Claim {
    pub request_id: String,
    /// D-13: which attempt of `request_id` holds it; that attempt's decision record decides
    /// whether the claim can be taken over. (Empty in claims written before D-13.)
    #[serde(default)]
    pub attempt_id: String,
    pub assignment: Assignment,
    /// Claimer's wall clock, Unix ms. Ignored once `confirmed`.
    pub expires_at_ms: u64,
    /// The request's record was written with this resource in its plan: held for good.
    pub confirmed: bool,
}

/// The stored answer for one client request. Its existence IS the commit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RequestRecord {
    pub incident: Incident,
    pub plan: Plan,
    /// D-13: the attempt whose `COMMITTED` decision this record answers. Claims naming any
    /// other attempt of this request are free.
    #[serde(default)]
    pub attempt_id: String,
}

/// D-13: the fate of one commit attempt, `decisions/<request_id>/<attempt_id>`. Written once
/// (create-if-absent), by the attempt itself (`Committed`) or by a request taking one of its
/// claims over (`Aborted`): whichever comes first is final.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Decision {
    Committed {
        incident: Incident,
        plan: Plan,
    },
    Aborted {
        /// The request and attempt that aborted it ("sweeper" when the sweeper did).
        by_request: String,
        by_attempt: String,
        /// The claim that was wanted.
        resource_id: ResourceId,
        reason: String,
        /// The aborter's clock, for the logs only.
        at_ms: u64,
    },
}

/// What a claim's holder attempt turned out to be (see "Takeover" in the module docs).
enum Holder {
    /// It can never commit with this resource: the claim may be swapped or deleted.
    Gone,
    /// It committed with this resource. Carries that request's stored plan.
    Committed(Plan),
}

/// What `claim()` got for one resource.
enum Claimed {
    /// Ours now; the claim's ETag.
    Mine(String),
    /// Another request holds it.
    Held,
    /// An earlier attempt of the same request already committed: here is its plan.
    AlreadyCommitted(Plan),
}
/// Persistent record of a successful resolve operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolutionRecord {
    pub request_id: String,
    pub incident_id: IncidentId,
}
/// What a claim already in the bucket means for a request that wants the same resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimView {
    /// Same request_id: an earlier attempt of this request. Reuse it.
    Ours,
    /// Another request holds it and the lease is valid (or confirmed).
    Held,
    /// Another request's lease ran out. Free, unless that request committed with it
    /// (the caller must check the request record before taking it over).
    Expired,
}

/// Pure decision, so it can be tested without a gateway.
pub fn classify_claim(claim: &Claim, request_id: &str, now_ms: u64) -> ClaimView {
    if claim.request_id == request_id {
        ClaimView::Ours
    } else if claim.confirmed || now_ms < claim.expires_at_ms {
        ClaimView::Held
    } else {
        ClaimView::Expired
    }
}

/// Result of a conditional PUT.
pub(crate) enum Put {
    /// Written; the new ETag (needed to release or confirm only our own version later).
    Done(String),
    /// The condition failed (412): someone else got there first.
    Lost,
}

pub struct S3Store {
    http: Client,
    /// `http://host:port/bucket`, no trailing slash.
    base: String,
    lease: Duration,
    /// Resources are fixed definitions: read at connect and on `reload()`, never per request.
    resources: RwLock<Vec<Resource>>,
    /// Caps the HTTP calls in flight to the gateway. A snapshot reads every claim in parallel
    /// (one GET per resource), so 100 resources x a dozen requests at once meant ~1200
    /// sockets: past the default limit of 1024 open files ("Too many open files", Nov 7).
    /// Calls beyond the cap wait for a free slot; reused keep-alive connections stay below it.
    inflight: tokio::sync::Semaphore,
}

/// Most HTTP calls one node has open to its gateway at once (see `S3Store::inflight`).
const MAX_INFLIGHT_CALLS: usize = 128;

impl S3Store {
    /// Connects, creates the bucket if needed, writes the starting resources if nobody has
    /// yet (create-if-absent, so all three nodes can do it at once), and reads them back.
    /// Retries for about 10 s so a node may start a little before its gateway.
    pub async fn connect(
        cfg: &SharedStateConfig,
        starting: Vec<Resource>,
    ) -> Result<Self, StateUnavailable> {
        let http = Client::builder()
            .timeout(Duration::from_millis(cfg.request_timeout_ms))
            // Keep as many idle connections as calls may run at once, so busy periods reuse
            // them instead of opening (and closing) new sockets for every burst.
            .pool_max_idle_per_host(MAX_INFLIGHT_CALLS)
            // The gateway is on the lab LAN. A system HTTP proxy (HTTP_PROXY) would send these
            // calls somewhere else, or nowhere, so proxies are always off here.
            .no_proxy()
            .build()
            .map_err(|e| unavailable(format!("http client: {e}")))?;
        Self::connect_with(cfg, starting, http).await
    }

    /// `connect` with a given HTTP client. Tests share one client between many stores, so
    /// thousands of short-lived stores reuse connections instead of exhausting local ports.
    pub(crate) async fn connect_with(
        cfg: &SharedStateConfig,
        starting: Vec<Resource>,
        http: Client,
    ) -> Result<Self, StateUnavailable> {
        let store = S3Store {
            http,
            base: format!("{}/{}", cfg.endpoint.trim_end_matches('/'), cfg.bucket),
            lease: Duration::from_millis(cfg.lease_ms),
            resources: RwLock::new(Vec::new()),
            inflight: tokio::sync::Semaphore::new(MAX_INFLIGHT_CALLS),
        };
        let mut last = None;
        for _ in 0..20 {
            match store.init(&starting).await {
                Ok(()) => return Ok(store),
                Err(e) => {
                    tracing::warn!(%e, "shared state not ready yet; retrying");
                    last = Some(e);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| unavailable("gateway never answered")))
    }

    async fn init(&self, starting: &[Resource]) -> Result<(), StateUnavailable> {
        let resp = {
            let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
            self.http.put(&self.base).send().await.map_err(transport)?
        };
        // 409 = BucketAlreadyOwnedByYou: another node (or an earlier start) made it.
        if !(resp.status().is_success() || resp.status() == StatusCode::CONFLICT) {
            return Err(unavailable(format!(
                "create bucket: HTTP {}",
                resp.status()
            )));
        }
        for r in starting {
            // Lost = already written by another node: fine, same constants everywhere.
            self.put(&resource_key(r.id), r, Cond::IfAbsent).await?;
        }
        self.load_resources(starting.iter().map(|r| r.id)).await
    }

    /// Re-reads the resource definitions into the cache.
    async fn load_resources(
        &self,
        ids: impl Iterator<Item = ResourceId>,
    ) -> Result<(), StateUnavailable> {
        let reads = ids.map(|id| async move { self.get::<Resource>(&resource_key(id)).await });
        let mut fresh = Vec::new();
        for r in join_all(reads).await {
            if let Some((r, _)) = r? {
                fresh.push(r);
            }
        }
        fresh.sort_by_key(|r| r.id);
        *self.resources.write().unwrap() = fresh;
        Ok(())
    }

    fn known_resources(&self) -> Vec<Resource> {
        self.resources.read().unwrap().clone()
    }

    async fn incident_is_resolved(
        &self,
        incident_id: IncidentId,
    ) -> Result<bool, StateUnavailable> {
        Ok(self
            .get::<ResolutionRecord>(&resolved_incident_key(incident_id))
            .await?
            .is_some())
    }

    async fn incident_is_expired(
        &self,
        incident_id: IncidentId,
    ) -> Result<bool, StateUnavailable> {
        Ok(self.get::<ResolutionRecord>(&expired_incident_key(incident_id)).await?.is_some())
    }

    /// Resolved or TTL-expired. Checked in the same places as resolve, including after claims
    /// are held, so an expiry during the commit does not keep the resources.
    async fn incident_is_closed(
        &self,
        incident_id: IncidentId,
    ) -> Result<bool, StateUnavailable> {
        if self.incident_is_resolved(incident_id).await? {
            return Ok(true);
        }
        self.incident_is_expired(incident_id).await
    }

    // ---- HTTP helpers ---------------------------------------------------------------------

    fn url(&self, key: &str) -> String {
        format!("{}/{}", self.base, key)
    }

    /// GET a JSON object. `Ok(None)` = 404. Returns the ETag too.
    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Option<(T, String)>, StateUnavailable> {
        let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
        let resp = self
            .http
            .get(self.url(key))
            .send()
            .await
            .map_err(transport)?;
        match resp.status() {
            StatusCode::NOT_FOUND => Ok(None),
            s if s.is_success() => {
                let etag = etag_of(&resp);
                let bytes = resp.bytes().await.map_err(transport)?;
                let value = serde_json::from_slice(&bytes)
                    .map_err(|e| unavailable(format!("{key}: unreadable JSON: {e}")))?;
                Ok(Some((value, etag)))
            }
            s => Err(unavailable(format!("GET {key}: HTTP {s}"))),
        }
    }

    pub(crate) async fn put<T: Serialize>(
        &self,
        key: &str,
        body: &T,
        cond: Cond<'_>,
    ) -> Result<Put, StateUnavailable> {
        let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
        let body =
            serde_json::to_vec(body).map_err(|e| unavailable(format!("encode {key}: {e}")))?;
        let req = self.http.put(self.url(key)).body(body);
        let if_match = matches!(cond, Cond::IfMatch(_));
        let req = match cond {
            Cond::IfAbsent => req.header("If-None-Match", "*"),
            Cond::IfMatch(etag) => req.header("If-Match", etag),
        };
        let resp = req.send().await.map_err(transport)?;
        match resp.status() {
            StatusCode::PRECONDITION_FAILED => Ok(Put::Lost),
            // SeaweedFS (like AWS S3) answers 404 NoSuchKey, not 412, to `If-Match` on a key
            // deleted since we read it. The version we read is gone either way: the swap lost,
            // and the caller re-reads. (A 404 on a create would mean no bucket: an error.)
            StatusCode::NOT_FOUND if if_match => Ok(Put::Lost),
            s if s.is_success() => Ok(Put::Done(etag_of(&resp))),
            s => Err(unavailable(format!("PUT {key}: HTTP {s}"))),
        }
    }

    /// DELETE only if the object is still the version we wrote. Best effort: a failure just
    /// leaves the claim to expire.
    async fn delete_if_match(&self, key: &str, etag: &str) -> Result<(), StateUnavailable> {
        self.try_delete_if_match(key, etag).await.map(|_| ())
    }

    /// P4, Phase 2: unconditional DELETE; absent is fine.
    pub(crate) async fn delete_any(&self, key: &str) -> Result<(), StateUnavailable> {
        let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
        let resp = self.http.delete(self.url(key)).send().await.map_err(transport)?;
        match resp.status() {
            StatusCode::NOT_FOUND => Ok(()),
            s if s.is_success() => Ok(()),
            s => Err(unavailable(format!("DELETE {key}: HTTP {s}"))),
        }
    }

    /// Tests: deletes every object, then the bucket, so live test runs do not use up the
    /// cluster (SeaweedFS gives every bucket its own volumes, and 4.56 refuses to delete a
    /// non-empty bucket). SeaweedFS removes the emptied folders (`directory/`, ...) shortly
    /// after the last object (one per prefix level, so thousands in a big test bucket),
    /// answering 409 until then, so the bucket DELETE is retried for up to 60 s. An error means the bucket is still there.
    #[cfg(test)]
    pub(crate) async fn drop_bucket(&self) -> Result<(), StateUnavailable> {
        let keys = self.list_keys("").await?;
        for r in join_all(keys.iter().map(|k| self.delete_any(k))).await {
            r?;
        }
        let mut status = StatusCode::CONFLICT;
        for _ in 0..300 {
            // A big bucket can take longer than the usual request timeout to delete.
            let req = self.http.delete(&self.base).timeout(Duration::from_secs(30));
            status = req.send().await.map_err(transport)?.status();
            if status.is_success() {
                return Ok(());
            }
            if status != StatusCode::CONFLICT {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Err(unavailable(format!("DELETE bucket {}: HTTP {status}", self.base)))
    }

    /// Like `delete_if_match`, but says whether the object is gone (`true`: deleted, or not
    /// there) or changed under us (`false`: 412, someone wrote a newer version first).
    pub(crate) async fn try_delete_if_match(&self, key: &str, etag: &str) -> Result<bool, StateUnavailable> {
        let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
        let resp = self
            .http
            .delete(self.url(key))
            .header("If-Match", etag)
            .send()
            .await
            .map_err(transport)?;

        match resp.status() {
            StatusCode::NOT_FOUND => Ok(true),
            s if s.is_success() => Ok(true),
            StatusCode::PRECONDITION_FAILED => Ok(false),
            s => Err(unavailable(format!("DELETE {key}: HTTP {s}"))),
        }
    }

    /// Deletes `claims/<resource>` if it belongs to `incident_id`, re-reading it if it changes
    /// between our read and our delete. That happens when a commit confirms the claim at that
    /// moment (the confirm is a new version, so the old ETag no longer matches); treating the
    /// 412 as done would leave a confirmed claim for a resolved incident, held for good.
    async fn release_claim_of(
        &self,
        resource: ResourceId,
        incident_id: IncidentId,
    ) -> Result<(), StateUnavailable> {
        let key = claim_key(resource);
        for _ in 0..5 {
            let Some((claim, etag)) = self.get::<Claim>(&key).await? else {
                return Ok(());
            };
            if claim.assignment.incident_id != incident_id {
                return Ok(());
            }
            if self.try_delete_if_match(&key, &etag).await? {
                return Ok(());
            }
        }
        Err(unavailable(format!("{key} kept changing while releasing it")))
    }

    /// Housekeeping, run every few seconds by every node (see main.rs): gives
    /// back the resources of claims whose incident is already resolved, and removes claims
    /// abandoned by a node that died before committing (lease over, request never saved). Normally `resolve`
    /// deletes them itself; this catches the ones a crash, a lost reply or a straggling
    /// commit left behind, which would otherwise be held for good (a confirmed claim never
    /// expires). Returns how many claims it released.
    pub async fn sweep_claims(&self) -> Result<usize, StateUnavailable> {
        let now = now_ms();
        let reads = self.claimed_resource_ids().await?.into_iter().map(|id| async move {
            let key = claim_key(id);
            let Some((claim, etag)) = self.get::<Claim>(&key).await? else {
                return Ok::<_, StateUnavailable>(false);
            };
            let incident = claim.assignment.incident_id;
            if self.incident_is_resolved(incident).await? || self.incident_is_expired(incident).await? {
                self.release_claim_of(id, incident).await?;
                tracing::debug!(resource = id, incident, "sweeper: released a claim of a resolved incident");
                return Ok(true);
            }
            // An unconfirmed claim whose lease ran out. The snapshot counts every claim as
            // taken (see `snapshot`), so an abandoned one must be removed here, by the same
            // rule `claim()` uses to take one over.
            if !claim.confirmed && now >= claim.expires_at_ms {
                // D-13: same rule as a takeover. Abort its attempt first, unless it committed.
                match self.settle(&claim, id, "sweeper", "sweeper", "sweeper: lease over").await? {
                    Holder::Committed(_) => {
                        // Its attempt did commit with it; the confirm step was lost. Repair it.
                        let fixed = Claim { confirmed: true, ..claim };
                        let _ = self.put(&key, &fixed, Cond::IfMatch(&etag)).await;
                        return Ok(false);
                    }
                    Holder::Gone => {
                        if self.try_delete_if_match(&key, &etag).await? {
                            tracing::debug!(resource = id, incident, "sweeper: freed an abandoned claim (its attempt cannot commit)");
                            return Ok(true);
                        }
                    }
                }
            }
            Ok(false)
        });
        let mut released = 0;
        for r in join_all(reads).await {
            if r? {
                released += 1;
            }
        }
        self.sweep_decisions().await?;
        Ok(released)
    }

    /// D-13 housekeeping on `decisions/`, run by the sweeper after the claims:
    /// - a request with no `requests/` record but a `COMMITTED` decision (its node crashed
    ///   between the two writes): write the record from the decision (roll forward);
    /// - a request with a `requests/` record: delete the decisions of every other attempt,
    ///   and the winner's own once none of its claims is still unconfirmed;
    /// - `ABORTED` decisions of requests with no answer are kept ("Garbage", module docs).
    ///
    /// Returns how many decision records it deleted.
    pub async fn sweep_decisions(&self) -> Result<usize, StateUnavailable> {
        let mut by_request: std::collections::BTreeMap<String, Vec<String>> = Default::default();
        for key in self.list_keys("decisions/").await? {
            let Some(rest) = key.strip_prefix("decisions/") else { continue };
            let Some((req, att)) = rest.split_once('/') else { continue };
            by_request.entry(req.to_string()).or_default().push(att.to_string());
        }
        let mut deleted = 0;
        for (req_seg, attempts) in by_request {
            let request_id = percent_decode(&req_seg);
            let Some((record, _)) = self.get::<RequestRecord>(&request_key(&request_id)).await?
            else {
                // No answer yet: roll the first COMMITTED attempt found forward.
                for att_seg in &attempts {
                    let attempt_id = percent_decode(att_seg);
                    if let Some((Decision::Committed { incident, plan }, _)) = self
                        .get::<Decision>(&decision_key(&request_id, &attempt_id))
                        .await?
                    {
                        self.roll_forward(&request_id, &attempt_id, incident, plan).await?;
                        tracing::debug!(%request_id, %attempt_id, "sweeper: rolled a committed attempt forward");
                        break;
                    }
                }
                continue;
            };
            for att_seg in attempts {
                let attempt_id = percent_decode(&att_seg);
                if attempt_id == record.attempt_id {
                    let mut unconfirmed = false;
                    for a in &record.plan.assignments {
                        if let Some((c, _)) = self.get::<Claim>(&claim_key(a.resource_id)).await? {
                            unconfirmed |= c.attempt_id == attempt_id && !c.confirmed;
                        }
                    }
                    if unconfirmed {
                        continue;
                    }
                }
                self.delete_any(&decision_key(&request_id, &attempt_id)).await?;
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// The known resources that have a claim object right now, from ONE listing of `claims/`
    /// (keys only) instead of one GET per resource.
    ///
    /// Why (Nov 7 lab): snapshot, resolve and the sweeper each used to GET `claims/<id>` for
    /// every resource, almost all of them "404, no claim". With 500 resources that was ~1000
    /// gateway calls per incident; the S3 gateway used ~13 of 24 cores on every node PC and
    /// throughput fell as the resource count rose. Now the cost follows the number of claims
    /// actually held (the incidents in progress), not the number of resources.
    ///
    /// Safe to be a moment stale: a claim created right after the listing is still caught by
    /// `commit` (its claim is create-if-absent, so a taken resource returns `ResourceTaken`
    /// and the node plans again), and a claim a resolve misses this way is freed by the
    /// commit's own resolved check or by the sweeper.
    /// P4, Phase 2: every key under `prefix` (ListObjectsV2, following continuation tokens).
    /// The directory store (`s3_directory.rs`) lists `directory/` and `notes/<client>/` with it.
    pub(crate) async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, StateUnavailable> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = format!(
                "{}?list-type=2&prefix={}&max-keys=1000",
                self.base,
                percent_encode(prefix)
            );
            if let Some(t) = &token {
                url.push_str("&continuation-token=");
                url.push_str(&percent_encode(t));
            }
            let body = {
                let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
                let resp = self.http.get(&url).send().await.map_err(transport)?;
                if !resp.status().is_success() {
                    return Err(unavailable(format!("LIST {prefix}: HTTP {}", resp.status())));
                }
                resp.text().await.map_err(transport)?
            };
            keys.extend(xml_values(&body, "Key"));
            let truncated = xml_values(&body, "IsTruncated").first().is_some_and(|v| v == "true");
            match xml_values(&body, "NextContinuationToken").into_iter().next() {
                Some(t) if truncated => token = Some(t),
                _ => break,
            }
        }
        Ok(keys)
    }

    async fn claimed_resource_ids(&self) -> Result<Vec<ResourceId>, StateUnavailable> {
        let mut ids: Vec<ResourceId> = self
            .list_keys("claims/")
            .await?
            .iter()
            .filter_map(|key| key.strip_prefix("claims/").and_then(|s| s.parse().ok()))
            .collect();
        let known: HashSet<ResourceId> = self.known_resources().iter().map(|r| r.id).collect();
        ids.retain(|id| known.contains(id));
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    // ---- claims ---------------------------------------------------------------------------

    fn new_claim(&self, request_id: &str, attempt_id: &str, a: &Assignment, confirmed: bool) -> Claim {
        Claim {
            request_id: request_id.to_string(),
            attempt_id: attempt_id.to_string(),
            assignment: a.clone(),
            expires_at_ms: now_ms() + self.lease.as_millis() as u64,
            confirmed,
        }
    }

    /// Writes `requests/<request_id>` from a `COMMITTED` decision (create-if-absent: an answer
    /// already there stays the answer).
    async fn roll_forward(
        &self,
        request_id: &str,
        attempt_id: &str,
        mut incident: Incident,
        plan: Plan,
    ) -> Result<(), StateUnavailable> {
        incident.status = IncidentStatus::Assigned;
        let record = RequestRecord {
            incident,
            plan,
            attempt_id: attempt_id.to_string(),
        };
        self.put(&request_key(request_id), &record, Cond::IfAbsent).await?;
        Ok(())
    }

    /// D-13: can `claim`'s holder attempt still commit with `resource`? Aborts it if it has
    /// not decided yet. Called only when the caller may take the claim over (its lease is
    /// over, or it is an earlier attempt of the caller's own request).
    async fn settle(
        &self,
        claim: &Claim,
        resource: ResourceId,
        by_request: &str,
        by_attempt: &str,
        reason: &str,
    ) -> Result<Holder, StateUnavailable> {
        // A resolved incident's claim is free even if its request committed (as before).
        if self.incident_is_resolved(claim.assignment.incident_id).await? {
            return Ok(Holder::Gone);
        }
        for _ in 0..3 {
            // 1. The request has its answer, which is final: only the answering attempt holds.
            if let Some((rec, _)) = self.get::<RequestRecord>(&request_key(&claim.request_id)).await? {
                let uses = rec.plan.assignments.iter().any(|a| a.resource_id == resource);
                return Ok(if rec.attempt_id == claim.attempt_id && uses {
                    Holder::Committed(rec.plan)
                } else {
                    Holder::Gone
                });
            }
            // 2. No answer yet: race the holder on its decision record.
            let key = decision_key(&claim.request_id, &claim.attempt_id);
            let abort = Decision::Aborted {
                by_request: by_request.to_string(),
                by_attempt: by_attempt.to_string(),
                resource_id: resource,
                reason: reason.to_string(),
                at_ms: now_ms(),
            };
            if let Put::Done(_) = self.put(&key, &abort, Cond::IfAbsent).await? {
                return Ok(Holder::Gone);
            }
            match self.get::<Decision>(&key).await? {
                Some((Decision::Aborted { .. }, _)) => return Ok(Holder::Gone),
                // It committed: finish its commit if its node did not, then look again (1.).
                Some((Decision::Committed { incident, plan }, _)) => {
                    self.roll_forward(&claim.request_id, &claim.attempt_id, incident, plan)
                        .await?;
                }
                // Deleted by the sweeper between our two calls, which it only does once the
                // request has its answer: (1.) decides on the next round.
                None => {}
            }
        }
        Err(unavailable(format!(
            "decision of {}/{} kept changing",
            claim.request_id, claim.attempt_id
        )))
    }

    /// Claims one resource for this attempt (see "Takeover" in the module docs).
    async fn claim(
        &self,
        request_id: &str,
        attempt_id: &str,
        a: &Assignment,
    ) -> Result<Claimed, StateUnavailable> {
        let key = claim_key(a.resource_id);
        // A few rounds: the claim can change between our GET and our swap.
        for _ in 0..4 {
            let mine = self.new_claim(request_id, attempt_id, a, false);
            if let Put::Done(etag) = self.put(&key, &mine, Cond::IfAbsent).await? {
                return Ok(Claimed::Mine(etag));
            }
            let Some((existing, etag)) = self.get::<Claim>(&key).await? else {
                continue; // released between our PUT and GET: try to create again
            };
            let view = classify_claim(&existing, request_id, now_ms());
            if view == ClaimView::Held {
                return Ok(Claimed::Held);
            }
            // Ours (an earlier attempt of this request) or Expired: can its attempt still
            // commit? The lease only decided that we may ask.
            match self
                .settle(&existing, a.resource_id, request_id, attempt_id, "claim takeover")
                .await?
            {
                Holder::Committed(plan) => {
                    if !existing.confirmed {
                        // Its confirm step was lost. Repair it (best effort).
                        let fixed = Claim { confirmed: true, ..existing };
                        let _ = self.put(&key, &fixed, Cond::IfMatch(&etag)).await;
                    }
                    return Ok(if view == ClaimView::Ours {
                        Claimed::AlreadyCommitted(plan)
                    } else {
                        Claimed::Held
                    });
                }
                Holder::Gone => {
                    if let Put::Done(new) = self.put(&key, &mine, Cond::IfMatch(&etag)).await? {
                        return Ok(Claimed::Mine(new));
                    }
                    // Lost the swap: someone else changed it. Look again.
                }
            }
        }
        Ok(Claimed::Held)
    }

    async fn release(&self, held: &[(ResourceId, String)]) {
        join_all(held.iter().map(|(id, etag)| async move {
            if let Err(e) = self.delete_if_match(&claim_key(*id), etag).await {
                tracing::debug!(%e, "release failed; the lease will expire instead");
            }
        }))
        .await;
    }

    /// After a successful commit: mark claims confirmed so readers need not check expiry.
    /// Best effort: if it fails, `classify` + `committed_with` reach the same answer.
    async fn confirm(&self, request_id: &str, attempt_id: &str, plan: &Plan, held: &[(ResourceId, String)]) {
        join_all(held.iter().map(|(id, etag)| async move {
            if let Some(a) = plan.assignments.iter().find(|a| a.resource_id == *id) {
                let done = self.new_claim(request_id, attempt_id, a, true);
                let _ = self.put(&claim_key(*id), &done, Cond::IfMatch(etag)).await;
            }
        }))
        .await;
    }
}

#[async_trait]
impl SharedState for S3Store {
    /// Resources from the cache, assignments from the live claims. `incidents` is left empty:
    /// the planner does not read it, and listing every request on every snapshot would make
    /// each request slower than the last. The consistency check reads `requests/` directly.
    ///
    /// Taken resources come from ONE listing of `claims/`: every claim object counts as taken,
    /// and the claims are not read. (Reading each one cost ~90 gateway calls per request at
    /// 175 req/s, Nov 7.) The planner only asks "is this resource taken?", so each assignment
    /// here carries only its `resource_id`: `incident_id` and `score` are 0.
    /// Counting a claim whose lease ran out as taken is safe; it only delays reusing that
    /// resource until the sweeper (every 5 s) removes the abandoned claim. `commit` still
    /// checks every claim for real, so a stale listing can never double-book a resource.
    async fn snapshot(&self) -> Result<Snapshot, StateUnavailable> {
        let resources = self.known_resources();
        let assignments = self
            .claimed_resource_ids()
            .await?
            .into_iter()
            .map(|resource_id| Assignment {
                incident_id: 0,
                resource_id,
                score: 0.0,
            })
            .collect();
        Ok(Snapshot {
            incidents: Vec::new(),
            resources,
            assignments,
        })
    }

    async fn commit(&self, request_id: &str, mut incident: Incident, plan: Plan) -> CommitOutcome {
        match self.lookup_request(request_id).await {
            Err(e) => return CommitOutcome::StateUnavailable(e),
            Ok(Some(stored)) => return CommitOutcome::AlreadyCommitted(stored),
            Ok(None) => {}
        }

        match self.incident_is_closed(incident.id).await {
            Ok(true) => return CommitOutcome::IncidentResolved,
            Ok(false) => {}
            Err(e) => return CommitOutcome::StateUnavailable(e),
        }

        // No resource free: queue the incident; nothing is stored as this request's answer.
        if plan.assignments.is_empty() {
            // Already waiting (a client asking again): keep its place, add no second entry.
            match self.get::<PendingIncident>(&queued_key(request_id)).await {
                Ok(Some((marked, _))) => match self.get::<PendingIncident>(&pending_key(&marked)).await {
                    Ok(Some(_)) => return CommitOutcome::Pending,
                    // A marker without its entry (a crash between the two DELETEs of an older
                    // node, #72): nothing would ever serve it. Remove the marker and queue again.
                    Ok(None) => {
                        if let Err(e) = self.delete_key(&queued_key(request_id)).await {
                            return CommitOutcome::StateUnavailable(e);
                        }
                    }
                    Err(e) => return CommitOutcome::StateUnavailable(e),
                },
                Ok(None) => {}
                Err(e) => return CommitOutcome::StateUnavailable(e),
            }
            incident.status = IncidentStatus::Open;
            let entry = PendingIncident {
                request_id: request_id.to_string(),
                incident,
                since_ms: now_ms(),
            };
            // Lost (412) = this request was queued in the same millisecond already: fine.
            // The entry first, then the marker: a crash in between leaves at worst a second
            // entry on the next ask, which the dispatcher drops once the first is served.
            if let Err(e) = self.put(&pending_key(&entry), &entry, Cond::IfAbsent).await {
                return CommitOutcome::StateUnavailable(e);
            }
            return match self.put(&queued_key(request_id), &entry, Cond::IfAbsent).await {
                Ok(_) => CommitOutcome::Pending,
                Err(e) => CommitOutcome::StateUnavailable(e),
            };
        }

        // Same rule as the in-memory store: unknown or repeated resource = taken.
        let known: HashSet<ResourceId> = self.known_resources().iter().map(|r| r.id).collect();
        let mut seen = HashSet::new();
        for a in &plan.assignments {
            if !known.contains(&a.resource_id) || !seen.insert(a.resource_id) {
                return CommitOutcome::ResourceTaken {
                    resource_id: a.resource_id,
                };
            }
        }

        // Step 2: claims, lowest resource id first, so two requests wanting the same
        // resources meet on the first one instead of each holding half.
        // D-13: the old "half the lease is gone, give up" guard is removed. A slow attempt is
        // safe: if someone aborted it meanwhile, its COMMITTED create below fails (412).
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let mut order: Vec<&Assignment> = plan.assignments.iter().collect();
        order.sort_by_key(|a| a.resource_id);
        let mut held: Vec<(ResourceId, String)> = Vec::new();
        for a in order {
            match self.claim(request_id, &attempt_id, a).await {
                Ok(Claimed::Mine(etag)) => held.push((a.resource_id, etag)),
                Ok(Claimed::Held) => {
                    self.release(&held).await;
                    return CommitOutcome::ResourceTaken {
                        resource_id: a.resource_id,
                    };
                }
                // An earlier attempt of this request (a crashed node, a retry) committed.
                Ok(Claimed::AlreadyCommitted(stored)) => {
                    self.release(&held).await;
                    return CommitOutcome::AlreadyCommitted(stored);
                }
                Err(e) => {
                    self.release(&held).await;
                    return CommitOutcome::StateUnavailable(e);
                }
            }
        }

        // Check again because the incident may have been resolved
        // while we were acquiring resource claims.
        match self.incident_is_closed(incident.id).await {
            Ok(true) => {
                self.release(&held).await;
                return CommitOutcome::IncidentResolved;
            }
            Ok(false) => {}
            Err(e) => {
                self.release(&held).await;
                return CommitOutcome::StateUnavailable(e);
            }
        }

        // Step 3: the commit point (D-13). An empty plan never gets here: it was queued above.
        incident.status = IncidentStatus::Assigned;
        let incident_id = incident.id;
        let ttl_secs = incident.ttl_secs;
        let decision = Decision::Committed {
            incident: incident.clone(),
            plan: plan.clone(),
        };
        let key = decision_key(request_id, &attempt_id);
        match self.put(&key, &decision, Cond::IfAbsent).await {
            Ok(Put::Done(_)) => {}
            // Someone took one of our claims over and aborted this attempt first. Nothing of
            // it can ever commit: give the rest back and plan again as a new attempt.
            Ok(Put::Lost) => {
                self.release(&held).await;
                let resource_id = match self.get::<Decision>(&key).await {
                    Ok(Some((Decision::Aborted { resource_id, .. }, _))) => resource_id,
                    _ => held.first().map_or(0, |(id, _)| *id),
                };
                return CommitOutcome::ResourceTaken { resource_id };
            }
            // Unknown whether it landed. Keep the claims: if it landed they are right (anyone
            // can roll it forward); if not, they are freed once their lease ends. The client
            // retries with the same request_id either way.
            Err(e) => return CommitOutcome::StateUnavailable(e),
        }

        // Step 4: the answer, from the decision. Same key as before D-13, so
        // `lookup_request` and client retries see exactly what they saw before.
        let record = RequestRecord {
            incident,
            plan: plan.clone(),
            attempt_id: attempt_id.clone(),
        };
        match self
            .put(&request_key(request_id), &record, Cond::IfAbsent)
            .await
        {
            Ok(Put::Done(_)) => {}
            Ok(Put::Lost) => match self.get::<RequestRecord>(&request_key(request_id)).await {
                // Someone rolled OUR decision forward first: still our commit.
                Ok(Some((stored, _))) if stored.attempt_id == attempt_id => {}
                // Another attempt of this request answered first: its plan is the answer, and
                // none of our claims is part of it (its claims name its own attempt).
                Ok(Some((stored, _))) => {
                    self.release(&held).await;
                    return CommitOutcome::AlreadyCommitted(stored.plan);
                }
                Ok(None) => {
                    return CommitOutcome::StateUnavailable(unavailable("request record vanished"));
                }
                Err(e) => return CommitOutcome::StateUnavailable(e),
            },
            // COMMITTED is durable, so this attempt did commit; the record is written by
            // whoever meets it next (a retry, a takeover, the sweeper). Keep the claims.
            Err(e) => return CommitOutcome::StateUnavailable(e),
        }
        // The client may already have resolved this incident (it can get the plan from
        // another node during a failover, and resolves ~1 s later). Confirming after that
        // would hold the resources for good, so give them back instead.
        if matches!(self.incident_is_closed(incident_id).await, Ok(true)) {
            self.release(&held).await;
        } else {
            self.confirm(request_id, &attempt_id, &plan, &held).await;
            // After the commit point. A missed write does not undo the commit; the next
            // sweep has nothing to arm, and a later expire still works from the claims.
            if self.arm_incident_ttl(incident_id, request_id, ttl_secs).await.is_err() {
                tracing::debug!(incident = incident_id, "incident TTL deadline was not stored");
            }
        }
        CommitOutcome::Committed
    }

    async fn lookup_request(&self, request_id: &str) -> Result<Option<Plan>, StateUnavailable> {
        Ok(self
            .get::<RequestRecord>(&request_key(request_id))
            .await?
            .map(|(rec, _)| rec.plan))
    }

    async fn resolve(
        &self,
        request_id: &str,
        incident_id: IncidentId,
    ) -> Result<(), StateUnavailable> {
        let record = ResolutionRecord {
            request_id: request_id.to_string(),
            incident_id,
        };

        // First reserve this resolve request ID.
        // Reusing it for another incident must fail.
        match self
            .put(&resolution_key(request_id), &record, Cond::IfAbsent)
            .await?
        {
            Put::Done(_) => {}
            Put::Lost => {
                let Some((existing, _)) = self
                    .get::<ResolutionRecord>(&resolution_key(request_id))
                    .await?
                else {
                    return Err(unavailable("resolve request record disappeared"));
                };

                if existing.incident_id != incident_id {
                    return Err(unavailable(
                        "resolve request_id was already used for another incident",
                    ));
                }
            }
        }

        // Persist the resolved marker before deleting claims.
        // This prevents new commits from assigning resources to this incident.
        match self
            .put(&resolved_incident_key(incident_id), &record, Cond::IfAbsent)
            .await?
        {
            Put::Done(_) => {}
            Put::Lost => {
                let Some((existing, _)) = self
                    .get::<ResolutionRecord>(&resolved_incident_key(incident_id))
                    .await?
                else {
                    return Err(unavailable("resolved incident marker disappeared"));
                };

                if existing.incident_id != incident_id {
                    return Err(unavailable("invalid resolved incident marker"));
                }
            }
        }

        // Release only claims belonging to this incident (re-reading a claim that changes under
        // us, see `release_claim_of`). All resources at once: one by one, a resolve made
        // ~100 sequential round trips and was the slowest request type during a failover.
        // Only resources that have a claim at all (one listing of claims/).
        let releases = self
            .claimed_resource_ids()
            .await?
            .into_iter()
            .map(|id| self.release_claim_of(id, incident_id));
        for r in join_all(releases).await {
            r?;
        }

        self.mark_request_resolved(request_id, incident_id).await?;
        Ok(())
    }

    async fn expire_incident(&self, incident_id: IncidentId) -> Result<(), StateUnavailable> {
        if self.incident_is_resolved(incident_id).await? {
            let _ = self.delete_key(&ttl_key(incident_id)).await;
            return Ok(());
        }
        let mut request_ids = Vec::new();
        for id in self.claimed_resource_ids().await? {
            if let Some((claim, _)) = self.get::<Claim>(&claim_key(id)).await? {
                if claim.assignment.incident_id == incident_id {
                    request_ids.push(claim.request_id);
                }
            }
        }
        if let Some((mark, _)) = self.get::<IncidentDeadline>(&ttl_key(incident_id)).await? {
            request_ids.push(mark.request_id);
        }
        let marker = ResolutionRecord { request_id: format!("ttl-{incident_id}"), incident_id };
        self.put(&expired_incident_key(incident_id), &marker, Cond::IfAbsent).await?;
        let resolved_won = self.incident_is_resolved(incident_id).await?;
        for id in self.claimed_resource_ids().await? {
            self.release_claim_of(id, incident_id).await?;
        }
        if !resolved_won {
            request_ids.sort();
            request_ids.dedup();
            for request_id in request_ids {
                self.mark_request_expired(&request_id, incident_id).await?;
            }
        }
        let _ = self.delete_key(&ttl_key(incident_id)).await;
        Ok(())
    }

    async fn sweep_expired_incidents(&self) -> Result<usize, StateUnavailable> {
        let now = now_ms();
        let keys = self.list_keys("incident-ttl/").await?;
        let mut n = 0;
        for key in keys {
            let Some((mark, _)) = self.get::<IncidentDeadline>(&key).await? else { continue };
            if mark.deadline_ms <= now {
                self.expire_incident(mark.incident_id).await?;
                n += 1;
            }
        }
        Ok(n)
    }

    /// One listing of `pending/` (keys sort by time, so oldest first), then the entries read
    /// in parallel. An entry deleted between the listing and the read is skipped.
    async fn pending(&self, limit: usize) -> Result<Vec<PendingIncident>, StateUnavailable> {
        let url = format!(
            "{}?list-type=2&prefix=pending%2F&max-keys={}",
            self.base,
            limit.clamp(1, 1000)
        );
        let body = {
            let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
            let resp = self.http.get(&url).send().await.map_err(transport)?;
            if !resp.status().is_success() {
                return Err(unavailable(format!("LIST pending/: HTTP {}", resp.status())));
            }
            resp.text().await.map_err(transport)?
        };
        let mut keys = xml_values(&body, "Key");
        keys.sort(); // the gateway lists in key order already; sorting makes it a guarantee
        keys.truncate(limit);
        let reads = keys.iter().map(|k| self.get::<PendingIncident>(k));
        let mut out = Vec::new();
        for r in join_all(reads).await {
            if let Some((entry, _)) = r? {
                out.push(entry);
            }
        }
        Ok(out)
    }

    /// Deletes the queue entry, then the "waiting" marker (the request is served, settled or
    /// expired, so it is no longer waiting).
    async fn drop_pending(&self, entry: &PendingIncident) -> Result<(), StateUnavailable> {
        // The marker first, then the entry (#72): a crash in between leaves an entry without a
        // marker, which the dispatcher still serves or drops. The other order could leave a
        // marker without an entry, and every retry would be answered "queued" for good.
        for key in [queued_key(&entry.request_id), pending_key(entry)] {
            let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
            let resp = self.http.delete(self.url(&key)).send().await.map_err(transport)?;
            match resp.status() {
                StatusCode::NOT_FOUND => {}
                s if s.is_success() => {}
                s => return Err(unavailable(format!("DELETE {key}: HTTP {s}"))),
            }
        }
        Ok(())
    }

    /// Rejoin: re-read the resource definitions from the bucket (not the cache), then
    /// return a fresh snapshot. `Ok` = this node can reach the shared state again.
    async fn reload(&self) -> Result<Snapshot, StateUnavailable> {
        let ids: Vec<ResourceId> = self.known_resources().iter().map(|r| r.id).collect();
        self.load_resources(ids.into_iter()).await?;
        self.snapshot().await
    }
}

impl S3Store {
    /// This node's clock. `IfAbsent` so a retry of the same incident does not push the deadline out.
    async fn arm_incident_ttl(&self, incident_id: IncidentId, request_id: &str, ttl_secs: u64) -> Result<(), StateUnavailable> {
        if ttl_secs == 0 {
            return Ok(());
        }
        let mark = IncidentDeadline {
            incident_id,
            request_id: request_id.to_string(),
            deadline_ms: now_ms().saturating_add(ttl_secs.saturating_mul(1000)),
        };
        self.put(&ttl_key(incident_id), &mark, Cond::IfAbsent).await?;
        Ok(())
    }

    /// Set the stored incident's status to EXPIRED. A resolved record is left alone.
    async fn mark_request_expired(&self, request_id: &str, incident_id: IncidentId) -> Result<(), StateUnavailable> {
        let key = request_key(request_id);
        for _ in 0..3 {
            let Some((mut record, etag)) = self.get::<RequestRecord>(&key).await? else { return Ok(()) };
            if record.incident.id != incident_id || record.incident.status == IncidentStatus::Resolved {
                return Ok(());
            }
            if record.incident.status == IncidentStatus::Expired {
                return Ok(());
            }
            record.incident.status = IncidentStatus::Expired;
            match self.put(&key, &record, Cond::IfMatch(&etag)).await? {
                Put::Done(_) => return Ok(()),
                Put::Lost => continue,
            }
        }
        Err(unavailable(format!("{key} kept changing while marking it expired")))
    }

    /// Set the stored incident to RESOLVED unless TTL already won the race.
    async fn mark_request_resolved(&self, request_id: &str, incident_id: IncidentId) -> Result<(), StateUnavailable> {
        let key = request_key(request_id);
        for _ in 0..3 {
            let Some((mut record, etag)) = self.get::<RequestRecord>(&key).await? else { return Ok(()) };
            if record.incident.id != incident_id || record.incident.status == IncidentStatus::Expired {
                return Ok(());
            }
            if record.incident.status == IncidentStatus::Resolved {
                return Ok(());
            }
            record.incident.status = IncidentStatus::Resolved;
            match self.put(&key, &record, Cond::IfMatch(&etag)).await? {
                Put::Done(_) => return Ok(()),
                Put::Lost => continue,
            }
        }
        Err(unavailable(format!("{key} kept changing while marking it resolved")))
    }

    /// DELETE one key; a key that is already gone is fine.
    async fn delete_key(&self, key: &str) -> Result<(), StateUnavailable> {
        let _slot = self.inflight.acquire().await.expect("the semaphore is never closed");
        let resp = self.http.delete(self.url(key)).send().await.map_err(transport)?;
        match resp.status() {
            StatusCode::NOT_FOUND => Ok(()),
            s if s.is_success() => Ok(()),
            s => Err(unavailable(format!("DELETE {key}: HTTP {s}"))),
        }
    }
}

pub(crate) enum Cond<'a> {
    IfAbsent,
    IfMatch(&'a str),
}

fn resource_key(id: ResourceId) -> String {
    format!("resources/{id}")
}

fn claim_key(id: ResourceId) -> String {
    format!("claims/{id}")
}

/// request_ids are client UUIDs; anything else is percent-encoded so it stays one path segment.
fn request_key(request_id: &str) -> String {
    let mut key = String::from("requests/");
    for b in request_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            key.push(b as char);
        } else {
            key.push_str(&format!("%{b:02X}"));
        }
    }
    key
}
fn resolution_key(request_id: &str) -> String {
    let mut key = String::from("resolutions/");
    for b in request_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            key.push(b as char);
        } else {
            key.push_str(&format!("%{b:02X}"));
        }
    }
    key
}

/// `pending/<since_ms, 15 digits>-<request_id>`: the zero-padded time first, so the listing's
/// key order is the queue's age order.
fn pending_key(entry: &PendingIncident) -> String {
    let mut key = format!("pending/{:015}-", entry.since_ms);
    for b in entry.request_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            key.push(b as char);
        } else {
            key.push_str(&format!("%{b:02X}"));
        }
    }
    key
}

/// `queued/<request_id>`: present while that request waits in the queue.
fn queued_key(request_id: &str) -> String {
    let mut key = String::from("queued/");
    for b in request_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            key.push(b as char);
        } else {
            key.push_str(&format!("%{b:02X}"));
        }
    }
    key
}

/// D-13: `decisions/<request_id>/<attempt_id>`, each part kept to one path segment.
fn decision_key(request_id: &str, attempt_id: &str) -> String {
    let attempt = if attempt_id.is_empty() { "-" } else { attempt_id };
    format!("decisions/{}/{}", segment(request_id), segment(attempt))
}

fn segment(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Inverse of `segment`, for keys read back from a listing.
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn resolved_incident_key(incident_id: IncidentId) -> String {
    format!("resolved/{incident_id}")
}

fn expired_incident_key(incident_id: IncidentId) -> String {
    format!("expired/{incident_id}")
}

fn ttl_key(incident_id: IncidentId) -> String {
    format!("incident-ttl/{incident_id}")
}

/// When this node must expire an assigned incident. The deadline is this node's clock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct IncidentDeadline {
    incident_id: IncidentId,
    request_id: String,
    deadline_ms: u64,
}

/// Every `<tag>value</tag>` in an S3 XML reply, in order. Enough for ListObjectsV2: our keys
/// (`claims/<number>`) and SeaweedFS's tokens contain no markup, so no XML library is needed.
fn xml_values(xml: &str, tag: &str) -> Vec<String> {
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(after[..end].replace("&amp;", "&"));
        rest = &after[end + close.len()..];
    }
    out
}

/// Percent-encodes everything except unreserved characters (for a query parameter).
fn percent_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn etag_of(resp: &reqwest::Response) -> String {
    resp.headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn unavailable(reason: impl Into<String>) -> StateUnavailable {
    StateUnavailable {
        reason: reason.into(),
    }
}

fn transport(e: reqwest::Error) -> StateUnavailable {
    // The whole cause chain: reqwest's own message ("error sending request") hides the reason.
    let mut msg = format!("gateway: {e}");
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        msg.push_str(&format!(": {c}"));
        cause = c.source();
    }
    unavailable(msg)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common::domain::*;

    use super::*;

    #[test]
    fn xml_values_reads_a_list_objects_reply() {
        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated>\
            <Contents><Key>claims/7</Key><Size>9</Size></Contents>\
            <Contents><Key>claims/12</Key></Contents>\
            <NextContinuationToken>a&amp;b=</NextContinuationToken></ListBucketResult>";
        assert_eq!(xml_values(xml, "Key"), vec!["claims/7", "claims/12"]);
        assert_eq!(xml_values(xml, "IsTruncated"), vec!["true"]);
        assert_eq!(xml_values(xml, "NextContinuationToken"), vec!["a&b="]);
        assert!(xml_values(xml, "Missing").is_empty());
        assert_eq!(percent_encode("a&b=/c"), "a%26b%3D%2Fc");
    }

    fn claim(request_id: &str, expires_at_ms: u64, confirmed: bool) -> Claim {
        Claim {
            request_id: request_id.into(),
            attempt_id: String::new(),
            assignment: Assignment {
                incident_id: 1,
                resource_id: 1,
                score: 0.5,
            },
            expires_at_ms,
            confirmed,
        }
    }

    #[test]
    fn classify_claim_cases() {
        assert_eq!(
            classify_claim(&claim("r1", 100, false), "r1", 500),
            ClaimView::Ours
        );
        assert_eq!(
            classify_claim(&claim("r1", 1000, false), "r2", 500),
            ClaimView::Held
        );
        assert_eq!(
            classify_claim(&claim("r1", 100, true), "r2", 500),
            ClaimView::Held
        );
        assert_eq!(
            classify_claim(&claim("r1", 100, false), "r2", 500),
            ClaimView::Expired
        );
        assert_eq!(
            classify_claim(&claim("r1", 500, false), "r2", 500),
            ClaimView::Expired
        );
    }

    #[test]
    fn pending_keys_sort_oldest_first_and_stay_one_segment() {
        let entry = |since_ms, id: &str| PendingIncident {
            request_id: id.into(),
            incident: incident(1),
            since_ms,
        };
        let (old, new) = (pending_key(&entry(999, "z")), pending_key(&entry(1_000, "a")));
        assert_eq!(old, "pending/000000000000999-z");
        assert!(old < new, "a smaller time must list first even with a later request_id");
        assert_eq!(pending_key(&entry(1, "a/b")), "pending/000000000000001-a%2Fb");
    }

    #[tokio::test]
    #[ignore]
    async fn empty_plan_is_queued_and_any_node_can_serve_it_later() {
        let n = three("pending", 10_000).await;

        // No resource in the plan: queued, nothing stored as the request's answer.
        assert_eq!(n[0].commit("r1", incident(1), plan(1, &[])).await, CommitOutcome::Pending);
        assert_eq!(n[1].lookup_request("r1").await.unwrap(), None);

        // Asking again (any node) while it waits adds no second entry.
        assert_eq!(n[1].commit("r1", incident(1), plan(1, &[])).await, CommitOutcome::Pending);

        // Every node sees the same queue.
        let queued = n[2].pending(10).await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].request_id, "r1");

        // Two nodes serve it at once: exactly one plan is stored, the other gets it back.
        let (a, b) = tokio::join!(
            n[1].commit("r1", incident(1), plan(1, &[2])),
            n[2].commit("r1", incident(1), plan(1, &[2]))
        );
        let outcomes = [a, b];
        assert_eq!(outcomes.iter().filter(|o| **o == CommitOutcome::Committed).count(), 1);
        assert!(outcomes.iter().any(|o| matches!(o, CommitOutcome::AlreadyCommitted(_))));
        assert_eq!(n[0].lookup_request("r1").await.unwrap(), Some(plan(1, &[2])));

        n[1].drop_pending(&queued[0]).await.unwrap();
        n[2].drop_pending(&queued[0]).await.unwrap(); // already gone: still Ok
        assert!(n[0].pending(10).await.unwrap().is_empty());
        assert!(n[0].get::<PendingIncident>(&queued_key("r1")).await.unwrap().is_none());

        drop_bucket(&n[0]).await;
    }

    /// #72: a plug-pull between the two DELETEs of an older node left the marker without its
    /// entry. Asking again must not be answered "queued" for good: the request is queued again.
    #[tokio::test]
    async fn a_marker_without_its_queue_entry_is_healed_on_the_next_ask() {
        use crate::s3_race_tests::{incident, plan, store};
        let fake = crate::fake_s3::FakeS3::start().await;
        let s = store(&fake, "plugpull", 10_000, 1).await;
        assert_eq!(s.commit("r1", incident(1), plan(1, &[])).await, CommitOutcome::Pending);
        let entry = s.pending(10).await.unwrap().remove(0);
        s.delete_key(&pending_key(&entry)).await.unwrap(); // the entry is gone, the marker stays
        assert!(s.pending(10).await.unwrap().is_empty());

        assert_eq!(s.commit("r1", incident(1), plan(1, &[])).await, CommitOutcome::Pending);
        let again = s.pending(10).await.unwrap();
        assert_eq!(again.len(), 1, "queued again, so the dispatcher can serve it");
        assert_eq!(again[0].request_id, "r1");

        s.drop_pending(&again[0]).await.unwrap();
        assert!(s.get::<PendingIncident>(&queued_key("r1")).await.unwrap().is_none());
        assert!(s.pending(10).await.unwrap().is_empty());
    }

    #[test]
    fn request_keys_stay_one_path_segment() {
        assert_eq!(request_key("3f2a-9c_x.1"), "requests/3f2a-9c_x.1");
        assert_eq!(request_key("a/b c"), "requests/a%2Fb%20c");
    }

    // ---- Against a real SeaweedFS S3 gateway -------------------------------------------
    // Ignored by default: they need a gateway. Run with
    //   RESCUEMESH_S3=http://127.0.0.1:8333 cargo test -p node s3_store -- --ignored --test-threads=1
    // Each test uses its own fresh bucket, so they never see each other's objects.

    fn incident(id: u64) -> Incident {
        Incident {
            id,
            owner: 1,
            category: Category::Medical,
            location: Zone::new(1, 1),
            severity: 5,
            timestamp: 1_000,
            status: IncidentStatus::Open,
            ttl_secs: 600,
        }
    }

    fn plan(incident_id: u64, resources: &[u64]) -> Plan {
        Plan {
            incident_id,
            priority: 1.0,
            assignments: resources
                .iter()
                .map(|&resource_id| Assignment {
                    incident_id,
                    resource_id,
                    score: 0.5,
                })
                .collect(),
        }
    }

    fn resources(n: u64) -> Vec<Resource> {
        (1..=n)
            .map(|id| Resource {
                id,
                rtype: ResourceType::Ambulance,
                quantity: 1,
                available: true,
                location: Zone::new(0, 0),
                lease_expiry: 0,
            })
            .collect()
    }

    fn cfg(bucket: &str, lease_ms: u64) -> SharedStateConfig {
        SharedStateConfig {
            backend: common::config::StateBackend::S3,
            endpoint: std::env::var("RESCUEMESH_S3")
                .unwrap_or_else(|_| "http://127.0.0.1:8333".into()),
            bucket: bucket.into(),
            lease_ms,
            // A quarter of the lease (the config's minimum ratio), at most the 2.5 s default.
            request_timeout_ms: (lease_ms / 4).min(2_500),
            directory_tombstone_ms: 60_000,
            directory_sync_ms: 30_000,
            directory_sweep_ms: 1_000,
        }
    }

    fn fresh_bucket(tag: &str) -> String {
        format!("t-{tag}-{}", now_ms())
    }

    /// Empties and deletes the test's bucket, so old test buckets do not use up the gateway's
    /// volumes (SeaweedFS 4.56 refuses to delete a non-empty bucket). Fails the test if it can't.
    async fn drop_bucket(s: &S3Store) {
        s.drop_bucket().await.expect("empty and delete the test bucket");
    }

    /// Three stores on one bucket = three nodes sharing the DFS.
    async fn three(tag: &str, lease_ms: u64) -> Vec<Arc<S3Store>> {
        three_with(tag, lease_ms, 5).await
    }

    /// `three` with resources 1..=n.
    async fn three_with(tag: &str, lease_ms: u64, n: u64) -> Vec<Arc<S3Store>> {
        let c = cfg(&fresh_bucket(tag), lease_ms);
        let mut v = Vec::new();
        for _ in 0..3 {
            v.push(Arc::new(
                S3Store::connect(&c, resources(n))
                    .await
                    .expect("is the gateway running?"),
            ));
        }
        v
    }
    #[tokio::test]
    #[ignore]
    async fn resolve_releases_resource_for_another_incident() {
        let n = three("resolve-reuse", 10_000).await;

        assert_eq!(
            n[0].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );

        n[0].resolve("resolve-1", 1).await.unwrap();

        // The resource released by incident 1 can now be assigned to incident 2.
        assert_eq!(
            n[1].commit("r2", incident(2), plan(2, &[1])).await,
            CommitOutcome::Committed
        );

        let snap = n[2].snapshot().await.unwrap();
        assert_eq!(snap.assignments.len(), 1);
        assert_eq!(snap.assignments[0].resource_id, 1);
        // The snapshot only says "taken"; the claim itself says by whom.
        let (held, _) = n[2].get::<Claim>(&claim_key(1)).await.unwrap().unwrap();
        assert_eq!(held.assignment.incident_id, 2);

        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn repeated_resolve_does_not_release_another_incidents_resource() {
        let n = three("resolve-repeat", 10_000).await;

        assert_eq!(
            n[0].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );

        n[0].resolve("resolve-1", 1).await.unwrap();

        assert_eq!(
            n[1].commit("r2", incident(2), plan(2, &[1])).await,
            CommitOutcome::Committed
        );

        // Repeating the original resolve must not release incident 2's claim.
        n[2].resolve("resolve-1", 1).await.unwrap();

        let snap = n[0].snapshot().await.unwrap();
        assert_eq!(snap.assignments.len(), 1);
        assert_eq!(snap.assignments[0].resource_id, 1);
        let (held, _) = n[0].get::<Claim>(&claim_key(1)).await.unwrap().unwrap();
        assert_eq!(held.assignment.incident_id, 2);

        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn three_nodes_can_resolve_the_same_incident_concurrently() {
        let n = three("resolve-concurrent", 10_000).await;

        assert_eq!(
            n[0].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );

        // All three nodes receive the same resolve request, as in a real client call.
        let (a, b, c) = tokio::join!(
            n[0].resolve("resolve-1", 1),
            n[1].resolve("resolve-1", 1),
            n[2].resolve("resolve-1", 1),
        );

        a.unwrap();
        b.unwrap();
        c.unwrap();

        let snap = n[0].snapshot().await.unwrap();
        assert!(snap.assignments.is_empty());

        drop_bucket(&n[0]).await;
    }
    #[tokio::test]
    #[ignore]
    async fn same_request_committed_twice_leaves_one_record() {
        let n = three("dup", 10_000).await;
        assert_eq!(
            n[0].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );
        // A retry on another node with a different plan gets the first plan back.
        assert_eq!(
            n[1].commit("r1", incident(1), plan(1, &[2])).await,
            CommitOutcome::AlreadyCommitted(plan(1, &[1]))
        );
        assert_eq!(
            n[2].lookup_request("r1").await.unwrap(),
            Some(plan(1, &[1]))
        );
        // Resource 2 was never held.
        let snap = n[2].snapshot().await.unwrap();
        assert_eq!(
            snap.assignments
                .iter()
                .map(|a| a.resource_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn commit_race_exactly_one_committed_100_times() {
        // Every plan holds a resource of its own: an empty plan is queued (`Pending`) since
        // 7fdb9b1, and resources stay held after a round (its incident is never resolved).
        let n = three_with("race", 10_000, 300).await;
        for round in 0..100 {
            let id = format!("race-{round}");
            // Different plans per node: the losers must get the winner's plan, not their own.
            let tasks: Vec<_> = (0..3)
                .map(|i| {
                    let s = n[i].clone();
                    let id = id.clone();
                    tokio::spawn(
                        async move {
                            let mine = round * 3 + i as u64 + 1;
                            s.commit(&id, incident(round), plan(round, &[mine])).await
                        },
                    )
                })
                .collect();
            let outcomes: Vec<_> = join_all(tasks)
                .await
                .into_iter()
                .map(|r| r.unwrap())
                .collect();
            let won = outcomes
                .iter()
                .filter(|o| **o == CommitOutcome::Committed)
                .count();
            assert_eq!(won, 1, "round {round}: {outcomes:?}");
            assert!(outcomes.iter().all(|o| matches!(
                o,
                CommitOutcome::Committed | CommitOutcome::AlreadyCommitted(_)
            )));
            let stored = n[0].lookup_request(&id).await.unwrap().expect("the winner's plan is stored");
            for o in &outcomes {
                if let CommitOutcome::AlreadyCommitted(p) = o {
                    assert_eq!(p, &stored, "round {round}: a loser gets the winner's plan");
                }
            }
        }
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn resource_race_exactly_one_gets_it() {
        let n = three("res", 10_000).await;
        for r in 1..=5u64 {
            let tasks: Vec<_> = (0..3)
                .map(|i| {
                    let s = n[i].clone();
                    tokio::spawn(async move {
                        s.commit(
                            &format!("res{r}-node{i}"),
                            incident(r * 10 + i as u64),
                            plan(r * 10 + i as u64, &[r]),
                        )
                        .await
                    })
                })
                .collect();
            let outcomes: Vec<_> = join_all(tasks)
                .await
                .into_iter()
                .map(|x| x.unwrap())
                .collect();
            let won = outcomes
                .iter()
                .filter(|o| **o == CommitOutcome::Committed)
                .count();
            let taken = outcomes
                .iter()
                .filter(|o| matches!(o, CommitOutcome::ResourceTaken { .. }))
                .count();
            assert_eq!((won, taken), (1, 2), "resource {r}: {outcomes:?}");
        }
        assert_eq!(n[0].snapshot().await.unwrap().assignments.len(), 5);
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn abandoned_claim_blocks_until_the_lease_ends_then_frees() {
        // Short lease so the test is quick: 4 x the 1 s timeout is the minimum the config allows.
        let n = three("lease", 4_000).await;
        // A "node that died between claim and commit": claim resource 1, never write the record.
        let a = Assignment {
            incident_id: 9,
            resource_id: 1,
            score: 0.5,
        };
        assert!(matches!(n[0].claim("dead-request", "dead-attempt", &a).await.unwrap(), Claimed::Mine(_)));

        assert_eq!(
            n[1].commit("r-live", incident(1), plan(1, &[1])).await,
            CommitOutcome::ResourceTaken { resource_id: 1 }
        );
        assert_eq!(
            n[1].snapshot().await.unwrap().assignments.len(),
            1,
            "held while the lease runs"
        );

        tokio::time::sleep(Duration::from_millis(4_200)).await;
        // The snapshot is one listing and does not read leases: the abandoned claim still
        // shows as taken until a sweeper round removes it.
        assert_eq!(n[1].snapshot().await.unwrap().assignments.len(), 1);
        assert_eq!(n[2].sweep_claims().await.unwrap(), 1, "expired and never committed: freed");
        assert!(
            n[1].snapshot().await.unwrap().assignments.is_empty(),
            "expired and never committed: free"
        );
        assert_eq!(
            n[1].commit("r-live", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn retry_of_the_same_request_reuses_its_own_claim_at_once() {
        let n = three("retry", 10_000).await;
        let a = Assignment {
            incident_id: 1,
            resource_id: 1,
            score: 0.5,
        };
        // Node 0 claimed for r1, then was muted before writing the record.
        assert!(matches!(n[0].claim("r1", "muted-attempt", &a).await.unwrap(), Claimed::Mine(_)));
        // The client's retry lands on node 1, which plans the same resource: no waiting.
        assert_eq!(
            n[1].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn confirmed_claims_never_expire() {
        let n = three("confirm", 4_000).await;
        assert_eq!(
            n[0].commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::Committed
        );
        tokio::time::sleep(Duration::from_millis(4_200)).await;
        assert_eq!(
            n[1].commit("r2", incident(2), plan(2, &[1])).await,
            CommitOutcome::ResourceTaken { resource_id: 1 }
        );
        assert_eq!(n[2].snapshot().await.unwrap().assignments.len(), 1);
        drop_bucket(&n[0]).await;
    }

    #[tokio::test]
    #[ignore]
    async fn unreachable_gateway_is_state_unavailable_not_a_panic() {
        let n = three("down", 10_000).await;
        let broken = S3Store {
            http: Client::builder()
                .timeout(Duration::from_millis(300))
                .build()
                .unwrap(),
            base: "http://127.0.0.1:1/nothing".into(),
            lease: Duration::from_secs(10),
            resources: RwLock::new(resources(5)),
            inflight: tokio::sync::Semaphore::new(MAX_INFLIGHT_CALLS),
        };
        assert!(broken.snapshot().await.is_err());
        assert!(broken.lookup_request("r1").await.is_err());
        assert!(matches!(
            broken.commit("r1", incident(1), plan(1, &[1])).await,
            CommitOutcome::StateUnavailable(_)
        ));
        // And it wrote nothing that the real cluster can see.
        assert!(n[0].lookup_request("r1").await.unwrap().is_none());
        drop_bucket(&n[0]).await;
    }
    #[tokio::test]
    #[ignore]
    async fn resolving_unknown_incident_prevents_later_commit() {
        let n = three("resolve-unknown", 10_000).await;

        // Resolving an incident that does not exist yet should succeed.
        n[0].resolve("resolve-unknown-1", 999).await.unwrap();

        // A later commit for that incident must be rejected.
        assert_eq!(
            n[1].commit("r1", incident(999), plan(999, &[1])).await,
            CommitOutcome::IncidentResolved
        );

        let snap = n[2].snapshot().await.unwrap();
        assert!(snap.assignments.is_empty());

        drop_bucket(&n[0]).await;
    }
}
