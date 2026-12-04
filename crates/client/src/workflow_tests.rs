use std::sync::Mutex;

use common::NodeId;
use common::pb::node_server::{Node, NodeServer};
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::*;
use crate::acquire::tests::{Reply, offer, peer, registration, requester};

/// A fake cloud: the first `queued` Submits get an empty plan, then `plan` (resource, owner).
struct Cloud {
    queued: usize,
    plan: Vec<(u64, u32)>,
    seen: Arc<Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl Node for Cloud {
    async fn submit(&self, req: Request<pb::SubmitRequest>) -> Result<Response<pb::SubmitReply>, Status> {
        let request_id = req.into_inner().request_id;
        let n = {
            let mut seen = self.seen.lock().unwrap();
            seen.push(request_id.clone());
            seen.len()
        };
        let plan = if n <= self.queued { &[][..] } else { &self.plan[..] };
        let assignments = plan.iter().map(|&(resource_id, owner)| pb::Assignment { resource_id, owner, ..Default::default() }).collect();
        Ok(Response::new(pb::SubmitReply {
            request_id,
            executor_node: 1,
            plan: Some(pb::Plan { assignments, ..Default::default() }),
            duplicate: false,
        }))
    }
    async fn heartbeat(&self, _: Request<pb::HeartbeatRequest>) -> Result<Response<pb::HeartbeatReply>, Status> {
        Err(Status::unimplemented("fake"))
    }
    async fn inject_fault(&self, _: Request<pb::FaultCommand>) -> Result<Response<pb::FaultAck>, Status> {
        Err(Status::unimplemented("fake"))
    }
    async fn exchange_bid(&self, _: Request<pb::BidRequest>) -> Result<Response<pb::Bid>, Status> {
        Err(Status::unimplemented("fake"))
    }
    async fn announce_winner(&self, _: Request<pb::Coordinator>) -> Result<Response<pb::CoordinatorAck>, Status> {
        Err(Status::unimplemented("fake"))
    }
}

fn client(addr: &str) -> ClientMiddleware {
    let policy = RetryPolicy { attempt_timeout: Duration::from_millis(300), attempts: 1, deadline: Duration::from_millis(500) };
    ClientMiddleware::for_nodes(&[(1 as NodeId, addr)], policy).unwrap()
}

async fn cloud(queued: usize, plan: Vec<(u64, u32)>) -> (ClientMiddleware, Arc<Mutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let fake = Cloud { queued, plan, seen: seen.clone() };
    tokio::spawn(tonic::transport::Server::builder().add_service(NodeServer::new(fake)).serve_with_incoming(TcpIncoming::from(listener)));
    (client(&addr), seen)
}

const FIRE: Reported = Reported { category: Category::Fire, severity: 8, zone: Zone { x: 2, y: 2 } };

fn fast() -> WorkflowSettings {
    WorkflowSettings { resend_every: Duration::from_millis(50), queue_wait: Duration::from_millis(400) }
}

fn truck(owner: u32, id: u64, x: u32) -> pb::Offer {
    offer(owner, id, pb::ResourceType::FireTruck, true, x, 2)
}

#[tokio::test]
async fn the_recommended_owner_is_asked_and_a_refusing_one_gives_a_fallback() {
    let near = peer(10_002, Reply::Grant).await;
    let recommended = peer(10_003, Reply::Grant).await;
    let busy = peer(10_004, Reply::Busy).await;
    let (presence, me, _) = requester(vec![
        registration(10_002, near.endpoint(), vec![truck(10_002, 21, 2)], false),
        registration(10_003, recommended.endpoint(), vec![truck(10_003, 31, 4)], false),
        registration(10_004, busy.endpoint(), vec![truck(10_004, 41, 4)], false),
    ])
    .await;
    let (cloud, _) = cloud(0, vec![(31, 10_003), (41, 10_004), (7, 0)]).await;
    let report = run_incident(&cloud, &presence, me.caller(), FIRE, fast()).await;
    assert_eq!((report.via, report.queued_ms), (Via::Cloud, 0));
    let got: Vec<_> = report.responders.iter().map(|r| (r.recommended, r.granted(), r.used_fallback())).collect();
    assert_eq!(
        got,
        vec![
            (Some((10_003, 31)), Some((10_003, 31)), false),
            (Some((10_004, 41)), Some((10_002, 21)), true),
            (Some((0, 7)), None, false),
        ]
    );
    assert!(report.responders[2].acquired.is_none(), "a cloud resource: nobody to ask");
}

#[tokio::test]
async fn an_owner_gone_from_the_directory_still_gives_a_fallback_by_category() {
    let other = peer(10_002, Reply::Grant).await;
    let (presence, me, _) = requester(vec![registration(10_002, other.endpoint(), vec![truck(10_002, 21, 2)], false)]).await;
    let (cloud, _) = cloud(0, vec![(91, 10_009)]).await;
    let report = run_incident(&cloud, &presence, me.caller(), FIRE, fast()).await;
    assert_eq!(report.responders[0].granted(), Some((10_002, 21)));
    assert!(report.responders[0].used_fallback());
}

#[tokio::test]
async fn a_queued_incident_is_asked_again_with_the_same_id_until_it_has_a_plan() {
    let (presence, me, _) = requester(Vec::new()).await;
    let (cloud, seen) = cloud(2, vec![(7, 0)]).await;
    let report = run_incident(&cloud, &presence, me.caller(), FIRE, fast()).await;
    assert_eq!(report.via, Via::Cloud);
    assert!(report.queued_ms >= 100, "{}", report.queued_ms);
    assert_eq!(report.expires_at.duration_since(report.submitted_at), Duration::from_secs(1));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|id| *id == report.request_id), "one request_id");
}

#[tokio::test]
async fn queued_too_long_gives_no_responders() {
    let (presence, me, _) = requester(Vec::new()).await;
    let (cloud, _) = cloud(usize::MAX, Vec::new()).await;
    let report = run_incident(&cloud, &presence, me.caller(), FIRE, fast()).await;
    assert_eq!(report.via, Via::QueuedTooLong);
    assert!(report.responders.is_empty());
}

#[tokio::test]
async fn with_no_cloud_the_peers_are_searched_directly_and_a_cut_off_client_sends_nothing() {
    let owner = peer(10_002, Reply::Grant).await;
    let (presence, me, _) = requester(vec![registration(10_002, owner.endpoint(), vec![truck(10_002, 21, 2)], false)]).await;
    let nobody = client("127.0.0.1:1");
    let report = run_incident(&nobody, &presence, me.caller(), FIRE, fast()).await;
    assert!(matches!(report.via, Via::CloudUnreachable(_)), "{:?}", report.via);
    assert_eq!(report.responders[0].granted(), Some((10_002, 21)));
    me.faults().disconnect();
    let report = run_incident(&nobody, &presence, me.caller(), FIRE, fast()).await;
    assert_eq!((report.via, report.responders.len()), (Via::Offline, 0));
}
