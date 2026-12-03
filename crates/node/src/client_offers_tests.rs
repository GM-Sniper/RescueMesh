//! Design B (#100): Submit and the dispatcher plan over the free client offers. A cloud with no
//! resources of its own (`--resource-count 0`, the final system) plans with the clients' offers,
//! names each owner, and claims nothing of theirs (#99).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use common::config::ClusterConfig;
use common::conversions::incident_to_pb;
use common::domain::{Category, Incident, IncidentStatus, Zone};
use common::pb::node_server::Node;
use common::pb::{self, SubmitRequest, submit_request};
use common::shared_state::SharedState;
use tonic::Request;

use crate::assignments::AssignmentStore;
use crate::directory::DirectoryStore;
use crate::memory_first::MemoryFirstStore;
use crate::peers::Peers;
use crate::planner_offers::PlannerOffers;
use crate::service::NodeService;
use crate::state::NodeState;
use crate::store::InMemoryStore;

const OWNER: u32 = 10_001;
const AMBULANCE: u64 = 101;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

/// One node, a store with no cloud resources.
fn empty_cloud() -> (NodeService, Arc<NodeState>, Arc<InMemoryStore>) {
    let cfg = ClusterConfig::parse("[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n").unwrap();
    let peers = Peers::new(&cfg, 1).unwrap();
    let store = Arc::new(InMemoryStore::new(Vec::new()));
    let state = Arc::new(NodeState::new(1, cfg, peers).with_store(store.clone()));
    (NodeService::new(state.clone()), state, store)
}

/// The offers view with client OWNER registered now, offering one ambulance near (1, 1).
async fn hospital_offers() -> Arc<PlannerOffers> {
    let dir = Arc::new(MemoryFirstStore::new());
    let reg = pb::Registration {
        client_id: OWNER,
        role: "hospital".into(),
        zone: Some(pb::Zone { x: 1, y: 1 }),
        endpoint: "127.0.0.1:60001".into(),
        offers: vec![pb::Offer {
            resource_id: AMBULANCE,
            owner: OWNER,
            resource_type: pb::ResourceType::Ambulance as i32,
            quantity: 1,
            available: true,
            location: Some(pb::Zone { x: 1, y: 1 }),
            lease_ms: 10_000,
        }],
        epoch: 1,
        expires_at_ms: 0,
        suspect: None,
    };
    assert!(dir.put(reg, None, now_ms()).await.unwrap());
    let leases = Arc::new(AssignmentStore::new(None));
    leases.load_backup().await.unwrap();
    let offers = Arc::new(PlannerOffers::new(dir, leases));
    offers.set_cloud_ids([]); // the final system: the cloud owns nothing
    offers
}

fn medical(request_id: &str, id: u64) -> Request<SubmitRequest> {
    let incident = Incident {
        id,
        owner: 10_003,
        category: Category::Medical,
        location: Zone::new(2, 2),
        severity: 2, // wants one responder
        timestamp: now_ms(),
        status: IncidentStatus::Open,
        ttl_secs: 0,
    };
    Request::new(SubmitRequest { request_id: request_id.into(), kind: Some(submit_request::Kind::Incident(incident_to_pb(&incident))) })
}

#[tokio::test]
async fn an_empty_cloud_plans_with_a_client_offer_and_names_its_owner() {
    let (svc, state, store) = empty_cloud();
    let _ = state.planner_offers.set(hospital_offers().await);

    let reply = svc.submit(medical("r1", 1)).await.unwrap().into_inner();
    let plan = reply.plan.expect("a plan");
    let named: Vec<(u64, u32)> = plan.assignments.iter().map(|a| (a.resource_id, a.owner)).collect();
    assert_eq!(named, vec![(AMBULANCE, OWNER)], "the hospital's ambulance, with its owner");

    let snapshot = store.snapshot().await.unwrap();
    assert!(snapshot.assignments.is_empty(), "an owned resource is never claimed by the cloud");
    assert!(store.pending(10).await.unwrap().is_empty(), "planned, so not queued");

    // A second incident is recommended the same offer: the owner's lease decides who gets it.
    let again = svc.submit(medical("r2", 2)).await.unwrap().into_inner();
    let named: Vec<(u64, u32)> = again.plan.expect("a plan").assignments.iter().map(|a| (a.resource_id, a.owner)).collect();
    assert_eq!(named, vec![(AMBULANCE, OWNER)]);
}

#[tokio::test]
async fn a_queued_incident_is_planned_with_an_offer_that_appears_later() {
    let (svc, state, store) = empty_cloud();

    // No client offers known yet: nothing to plan with, so the incident waits in the queue.
    let reply = svc.submit(medical("r1", 1)).await.unwrap().into_inner();
    assert!(reply.plan.is_none_or(|p| p.assignments.is_empty()));
    assert_eq!(store.pending(10).await.unwrap().len(), 1);

    // The hospital registers; the next dispatcher round plans the waiting incident with it.
    let _ = state.planner_offers.set(hospital_offers().await);
    let round = crate::dispatch::run_once(&state, now_ms()).await.unwrap();
    assert_eq!(round.assigned, 1);
    let plan = store.lookup_request("r1").await.unwrap().expect("committed");
    let named: Vec<(u64, u32)> = plan.assignments.iter().map(|a| (a.resource_id, a.owner)).collect();
    assert_eq!(named, vec![(AMBULANCE, OWNER)]);
    assert!(store.pending(10).await.unwrap().is_empty());
}
