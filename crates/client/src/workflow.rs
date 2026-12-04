//! The spec's client workflow, end to end (P1, #101): report an incident to the cloud, get its
//! plan, then get the resources directly from their owners.
//!
//! 1-3. `Submit` to all three nodes (`ClientMiddleware`): the elected node plans. An empty plan
//!      means the incident is queued (nothing free): the SAME request_id is sent again every
//!      `resend_every` until a plan comes or `queue_wait` runs out (#101, item 7).
//! 4.   For each responder with an owner: a Discovery query for that owner (the plan carries
//!      IDs only), which gives its endpoint and what the recommended resource is.
//! 5.   Ask that owner directly (`acquire_preferred`); refused or silent: the next owner. The
//!      owner's lease decides; the plan is a recommendation. A responder with owner 0 is a cloud
//!      resource: the cloud already committed it, there is nobody to ask.
//!
//! If no node answers, the client searches its peers directly instead (item 9). Closing the
//! incident (releasing the leases, then `Resolve`) is the caller's, when it is done (item 8).

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::conversions::incident_to_pb;
use common::domain::{Category, Incident, IncidentStatus, ResourceType, Zone};
use common::pb;
use uuid::Uuid;

use crate::acquire::{Acquired, Need, acquire_preferred};
use crate::peer::PeerCaller;
use crate::presence::Presence;
use crate::{ClientMiddleware, RetryPolicy, SubmitStatus};

#[derive(Debug, Clone, Copy)]
pub struct WorkflowSettings {
    /// The pause before a queued incident is asked about again (the nodes serve their queue
    /// every 200 ms, Phase 2 fix 6).
    pub resend_every: Duration,
    /// How long a queued incident is waited for; also the incident's time-to-live in the cloud.
    pub queue_wait: Duration,
}

impl Default for WorkflowSettings {
    fn default() -> Self {
        // Phase 2 fix 6 (docs/phase2-fixes-after-run.md): 500 ms, was 1 s. A node answers a
        // waiting incident "still waiting" without an election, and serves the queue every
        // 200 ms, so asking twice as often costs the cloud less than before and halves the wait.
        WorkflowSettings { resend_every: Duration::from_millis(500), queue_wait: Duration::from_secs(15) }
    }
}

/// The `Submit` rules for this workflow: shorter than the default, so an unreachable cloud
/// falls back to the peers within about ten seconds.
pub fn submit_policy() -> RetryPolicy {
    RetryPolicy { attempt_timeout: Duration::from_secs(3), attempts: 3, deadline: Duration::from_secs(10) }
}

/// How the incident got (or did not get) its plan.
#[derive(Debug, Clone, PartialEq)]
pub enum Via {
    /// The cloud's plan.
    Cloud,
    /// No node gave a plan: the peers were searched directly. Why the cloud failed.
    CloudUnreachable(String),
    /// Still queued when `queue_wait` ran out: no responders.
    QueuedTooLong,
    /// This client is disconnected: nothing was sent.
    Offline,
}

/// One responder of the plan.
#[derive(Debug, Clone)]
pub struct Responder {
    /// (owner, resource_id) the plan named; owner 0 = a cloud resource. None without a plan.
    pub recommended: Option<(u32, u64)>,
    /// What asking the owners gave; None for a cloud resource (nobody to ask).
    pub acquired: Option<Acquired>,
    /// From the plan's arrival until this responder was settled.
    pub took_us: u64,
}

impl Responder {
    /// The (owner, resource_id) that granted, if one did.
    pub fn granted(&self) -> Option<(u32, u64)> {
        match &self.acquired {
            Some(Acquired::Granted { candidate, lease, .. }) => Some((candidate.owner, lease.resource_id)),
            _ => None,
        }
    }

    /// Something else than the recommended owner's resource granted.
    pub fn used_fallback(&self) -> bool {
        self.granted().is_some_and(|g| self.recommended != Some(g))
    }
}

#[derive(Debug, Clone)]
pub struct IncidentReport {
    pub incident_id: u64,
    pub request_id: String,
    pub via: Via,
    /// Holder-local monotonic time when this incident was first submitted.
    pub submitted_at: Instant,
    /// Holder-local deadline matching the TTL sent to the cloud.
    pub expires_at: Instant,
    /// The first `Submit` that brought an answer.
    pub plan_us: u64,
    /// Time spent waiting for a queued incident's plan.
    pub queued_ms: u64,
    pub responders: Vec<Responder>,
}

/// What the client reports.
#[derive(Debug, Clone, Copy)]
pub struct Reported {
    pub category: Category,
    /// 1..10.
    pub severity: u8,
    pub zone: Zone,
}

/// The resource type that fits a category best (used when there is no plan to say it).
pub fn best_type(category: Category) -> ResourceType {
    use ResourceType::*;
    [Ambulance, FireTruck, RescueTeam, SupplyTruck]
        .into_iter()
        .max_by(|a, b| a.match_score(category).total_cmp(&b.match_score(category)))
        .expect("four types")
}

fn pb_type(t: ResourceType) -> pb::ResourceType {
    match t {
        ResourceType::Ambulance => pb::ResourceType::Ambulance,
        ResourceType::FireTruck => pb::ResourceType::FireTruck,
        ResourceType::RescueTeam => pb::ResourceType::RescueTeam,
        ResourceType::SupplyTruck => pb::ResourceType::SupplyTruck,
    }
}

/// Runs steps 1-5 for one incident. Never fails: how it went is in the report.
pub async fn run_incident(
    cloud: &ClientMiddleware,
    presence: &Arc<Presence>,
    caller: &PeerCaller,
    what: Reported,
    settings: WorkflowSettings,
) -> IncidentReport {
    let me = presence.client_id();
    let ttl_secs = settings.queue_wait.as_secs().max(1);
    let submitted_at = Instant::now();
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
    // Unique enough across clients: the time, then the client.
    let incident_id = now_ms * 100_000 + u64::from(me % 100_000);
    let request_id = Uuid::new_v4().to_string();
    let mut report = IncidentReport {
        incident_id,
        request_id: request_id.clone(),
        via: Via::Offline,
        submitted_at,
        expires_at: submitted_at + Duration::from_secs(ttl_secs),
        plan_us: 0,
        queued_ms: 0,
        responders: Vec::new(),
    };
    if caller.is_disconnected() {
        return report;
    }
    let incident = incident_to_pb(&Incident {
        id: incident_id,
        owner: me,
        category: what.category,
        location: what.zone,
        severity: what.severity,
        timestamp: now_ms,
        status: IncidentStatus::Open,
        ttl_secs,
    });
    let need = |resource_type| Need {
        resource_type: pb_type(resource_type),
        quantity: 1,
        urgency: u32::from(what.severity),
        duration_ms: 0, // the owner's default length
        zone: what.zone,
        incident_id: Some(incident_id),
    };

    // Steps 1-3.
    let started = submitted_at;
    let (mut first, mut resent) = (true, false);
    let plan = loop {
        let outcome = cloud.submit_with_id(request_id.clone(), incident.clone()).await;
        if first {
            report.plan_us = outcome.latency_us;
            first = false;
        }
        match (outcome.status, outcome.plan) {
            (SubmitStatus::Ok, Some(plan)) if !plan.assignments.is_empty() => break plan,
            (SubmitStatus::Ok, _) if started.elapsed() < settings.queue_wait => {
                resent = true;
                tokio::time::sleep(settings.resend_every).await;
            }
            (SubmitStatus::Ok, _) => {
                report.queued_ms = started.elapsed().as_millis() as u64;
                report.via = Via::QueuedTooLong;
                return report;
            }
            _ => {
                // Item 9: the cloud cannot be reached; search the peers directly.
                report.via = Via::CloudUnreachable(outcome.error.unwrap_or_else(|| "no plan".into()));
                let began = Instant::now();
                let acquired = acquire_preferred(presence, caller, &need(best_type(what.category)), None).await;
                report.responders.push(Responder {
                    recommended: None,
                    acquired: Some(acquired),
                    took_us: began.elapsed().as_micros() as u64,
                });
                return report;
            }
        }
    };
    report.via = Via::Cloud;
    if resent {
        report.queued_ms = started.elapsed().as_millis() as u64;
    }

    // Steps 4 and 5, one responder at a time.
    let planned = Instant::now();
    for a in &plan.assignments {
        let recommended = (a.owner, a.resource_id);
        let acquired = if a.owner == 0 {
            None
        } else {
            // Step 4: what is it, and where is its owner? (This also fills the endpoint cache.)
            let query = pb::QueryRequest { client_id: a.owner, ..Default::default() };
            let offered = presence.query(query).await.ok().and_then(|found| {
                found
                    .registrations
                    .iter()
                    .filter(|r| r.client_id == a.owner)
                    .flat_map(|r| &r.offers)
                    .find(|o| o.resource_id == a.resource_id)
                    .and_then(|o| pb::ResourceType::try_from(o.resource_type).ok())
            });
            // The owner is gone from the directory: look for what the category needs.
            let kind = offered.unwrap_or_else(|| pb_type(best_type(what.category)));
            let wanted = Need { resource_type: kind, ..need(best_type(what.category)) };
            Some(acquire_preferred(presence, caller, &wanted, Some(recommended)).await)
        };
        report.responders.push(Responder {
            recommended: Some(recommended),
            acquired,
            took_us: planned.elapsed().as_micros() as u64,
        });
    }
    report
}

#[cfg(test)]
#[path = "workflow_tests.rs"]
mod tests;
