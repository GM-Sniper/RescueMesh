//! The `Directory` gRPC service (P1, Phase 2): a thin layer over `directory::DirectoryRules`.
//! Served next to `Node` on the node's port (one `add_service` line in main).
//!
//! Each call: mute gate -> the rules -> one row in the directory log -> mute gate -> reply.
//! The gate is the same as the `Node` service's (service.rs): a muted node holds the call until
//! the mute ends and then drops it, so a client sees silence, as from a crashed machine. The second
//! gate stops a reply from leaving if the node was muted while handling the call; the client then
//! retries, which is harmless because every directory call is safe to repeat.
//!
//! Errors: a request that breaks a rule -> `InvalidArgument` (retrying cannot help);
//! storage trouble -> `Unavailable` (the client tries another node).

use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use common::pb;
use common::pb::directory_server::Directory;
use tonic::{Request, Response, Status};

use crate::directory::{DirectoryError, DirectoryRules};
use crate::directory_log::{DirectoryLog, DirectoryLogRow};
use crate::state::NodeState;

pub struct DirectoryService {
    /// For the mute switch only.
    state: Arc<NodeState>,
    rules: Arc<DirectoryRules>,
    /// None in tests, so they write no files.
    log: Option<Arc<DirectoryLog>>,
}

impl DirectoryService {
    pub fn new(state: Arc<NodeState>, rules: Arc<DirectoryRules>) -> Self {
        DirectoryService { state, rules, log: None }
    }

    /// Turns on the directory CSV (main does this; tests leave it off).
    pub fn with_log(mut self, log: Arc<DirectoryLog>) -> Self {
        self.log = Some(log);
        self
    }

    /// Same gate as the Node service: muted = hold until the mute ends, then drop.
    async fn gate(&self) -> Result<(), Status> {
        if !self.state.is_muted() {
            return Ok(());
        }
        self.state.wait_while_muted().await;
        Err(Status::unavailable("dropped: node was muted"))
    }

    fn log(&self, row: DirectoryLogRow<'_>) {
        if let Some(log) = &self.log {
            log.record(row);
        }
    }
}

/// The node's wall clock in unix ms: registration and note expiry use it (Contract rule 3).
pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn to_status(e: DirectoryError) -> Status {
    match e {
        DirectoryError::Invalid(why) => Status::invalid_argument(why),
        DirectoryError::Unavailable(why) => Status::unavailable(why),
    }
}

/// The log's outcome word for a failed call: `error:invalid_argument`, `error:unavailable`.
fn error_word(e: &DirectoryError) -> &'static str {
    match e {
        DirectoryError::Invalid(_) => "error:invalid_argument",
        DirectoryError::Unavailable(_) => "error:unavailable",
    }
}

#[tonic::async_trait]
impl Directory for DirectoryService {
    async fn register(
        &self,
        request: Request<pb::RegisterRequest>,
    ) -> Result<Response<pb::RegisterReply>, Status> {
        self.gate().await?; // muted: arriving calls are held
        let req = request.into_inner();
        let (request_id, client_id, epoch) = (req.request_id.clone(), req.client_id, req.epoch);
        let start = Instant::now();
        let result = self.rules.register(req, now_ms()).await;
        self.log(DirectoryLogRow {
            call: "register",
            request_id: &request_id,
            client_id,
            epoch: Some(epoch),
            outcome: match &result {
                Ok((_, outcome)) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?; // muted meanwhile: the reply never leaves
        result.map(|(reply, _)| Response::new(reply)).map_err(to_status)
    }

    async fn query(
        &self,
        request: Request<pb::QueryRequest>,
    ) -> Result<Response<pb::QueryReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let start = Instant::now();
        let result = self.rules.query(&req, now_ms()).await;
        let outcome = match &result {
            Ok(found) => format!("found:{}", found.len()),
            Err(e) => error_word(e).to_string(),
        };
        self.log(DirectoryLogRow {
            call: "query",
            request_id: "", // a query changes nothing, so it carries no request_id
            client_id: 0,
            epoch: None,
            outcome: &outcome,
            took: start.elapsed(),
        });
        self.gate().await?;
        result
            .map(|registrations| Response::new(pb::QueryReply { registrations }))
            .map_err(to_status)
    }

    async fn report_suspect(
        &self,
        request: Request<pb::ReportSuspectRequest>,
    ) -> Result<Response<pb::ReportSuspectReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let start = Instant::now();
        let result = self.rules.report_suspect(&req, now_ms()).await;
        self.log(DirectoryLogRow {
            call: "report_suspect",
            request_id: &req.request_id,
            client_id: req.target,
            epoch: None,
            outcome: match &result {
                Ok(outcome) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?;
        result.map(|_| Response::new(pb::ReportSuspectReply {})).map_err(to_status)
    }

    async fn leave_note(
        &self,
        request: Request<pb::LeaveNoteRequest>,
    ) -> Result<Response<pb::LeaveNoteReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let request_id = req.request_id.clone();
        let to = req.note.as_ref().map(|n| n.to).unwrap_or(0);
        let start = Instant::now();
        let result = self.rules.leave_note(req, now_ms()).await;
        self.log(DirectoryLogRow {
            call: "leave_note",
            request_id: &request_id,
            client_id: to,
            epoch: None,
            outcome: match &result {
                Ok(outcome) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?;
        result.map(|_| Response::new(pb::LeaveNoteReply {})).map_err(to_status)
    }

    async fn ack_notes(
        &self,
        request: Request<pb::AckNotesRequest>,
    ) -> Result<Response<pb::AckNotesReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let start = Instant::now();
        let result = self.rules.ack_notes(&req).await;
        self.log(DirectoryLogRow {
            call: "ack_notes",
            request_id: &req.request_id,
            client_id: req.client_id,
            epoch: None,
            outcome: match &result {
                Ok(outcome) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?;
        result.map(|_| Response::new(pb::AckNotesReply {})).map_err(to_status)
    }

    /// Presence heartbeat (D-18, D-19a). The rules: `DirectoryRules::heartbeat`, and for client
    /// writers docs/p4-directory.md, "Presence rules (read this if you write client code)".
    async fn heartbeat(
        &self,
        request: Request<pb::PresenceHeartbeat>,
    ) -> Result<Response<pb::PresenceReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let start = Instant::now();
        let result = self.rules.heartbeat(&req, now_ms()).await;
        self.log(DirectoryLogRow {
            call: "heartbeat",
            request_id: "", // a heartbeat carries a seq, not a request_id
            client_id: req.client_id,
            epoch: Some(req.epoch),
            outcome: match &result {
                Ok((_, outcome)) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?;
        result.map(|(reply, _)| Response::new(reply)).map_err(to_status)
    }

    /// Deregister (D-18: removed, 60 s deleted marker). The rules: `DirectoryRules::deregister`,
    /// and docs/p4-directory.md, "Presence rules (read this if you write client code)".
    async fn deregister(
        &self,
        request: Request<pb::DeregisterRequest>,
    ) -> Result<Response<pb::DeregisterReply>, Status> {
        self.gate().await?;
        let req = request.into_inner();
        let start = Instant::now();
        let result = self.rules.deregister(&req, now_ms()).await;
        self.log(DirectoryLogRow {
            call: "deregister",
            request_id: &req.request_id,
            client_id: req.client_id,
            epoch: Some(req.epoch),
            outcome: match &result {
                Ok(outcome) => outcome.as_str(),
                Err(e) => error_word(e),
            },
            took: start.elapsed(),
        });
        self.gate().await?;
        result.map(|_| Response::new(pb::DeregisterReply {})).map_err(to_status)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common::config::ClusterConfig;

    use super::*;
    use crate::directory::MemoryDirectoryStore;
    use crate::peers::Peers;

    fn service() -> DirectoryService {
        let cfg = ClusterConfig::parse("[[nodes]]\nid = 1\naddr = \"127.0.0.1:50051\"\n").unwrap();
        let peers = Peers::new(&cfg, 1).unwrap();
        let rules = DirectoryRules::new(Arc::new(MemoryDirectoryStore::new()), cfg.directory);
        DirectoryService::new(Arc::new(NodeState::new(1, cfg, peers)), Arc::new(rules))
    }

    fn register_req(client_id: u32, epoch: u64) -> pb::RegisterRequest {
        pb::RegisterRequest {
            request_id: format!("r-{epoch}"),
            client_id,
            role: "hospital".into(),
            zone: Some(pb::Zone { x: 2, y: 3 }),
            endpoint: "127.0.0.1:60001".into(),
            offers: vec![],
            epoch,
        }
    }

    #[tokio::test]
    async fn register_then_query_through_the_service() {
        let svc = service();
        let reply = svc.register(Request::new(register_req(10_001, 100))).await.unwrap().into_inner();
        assert_eq!(reply.expires_in_ms, 30_000);
        let found = svc
            .query(Request::new(pb::QueryRequest { zone: Some(pb::Zone { x: 2, y: 3 }), ..Default::default() }))
            .await
            .unwrap()
            .into_inner()
            .registrations;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].client_id, 10_001);
    }

    #[tokio::test]
    async fn a_bad_request_is_invalid_argument() {
        let svc = service();
        let err = svc.register(Request::new(register_req(42, 100))).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    /// Over the network, as in the lab: one server on one port with both services, as main
    /// builds it. A client registers through `DirectoryClient`, queries back, and the same
    /// port still answers the Phase 1 `Node` service.
    #[tokio::test]
    async fn node_and_directory_share_one_port_over_real_grpc() {
        use common::pb::directory_client::DirectoryClient;
        use common::pb::directory_server::DirectoryServer;
        use common::pb::node_client::NodeClient;
        use common::pb::node_server::NodeServer;

        use crate::service::NodeService;

        // A free port from the OS, like the other network tests.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let cfg = ClusterConfig::parse(&format!("[[nodes]]\nid = 1\naddr = \"{addr}\"\n")).unwrap();
        let state = Arc::new(NodeState::new(1, cfg.clone(), Peers::new(&cfg, 1).unwrap()));
        let rules = DirectoryRules::new(Arc::new(MemoryDirectoryStore::new()), cfg.directory);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(NodeServer::new(NodeService::new(state.clone())))
                .add_service(DirectoryServer::new(DirectoryService::new(state, Arc::new(rules))))
                .serve(addr.parse().unwrap()),
        );
        tokio::time::sleep(Duration::from_millis(50)).await; // let it start listening

        let mut dir = DirectoryClient::connect(format!("http://{addr}")).await.unwrap();
        dir.register(register_req(10_001, 100)).await.unwrap();
        let found = dir.query(pb::QueryRequest::default()).await.unwrap().into_inner().registrations;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].endpoint, "127.0.0.1:60001");

        let mut node = NodeClient::connect(format!("http://{addr}")).await.unwrap();
        let hb = node.heartbeat(pb::HeartbeatRequest { from_node: 2, seq: 9 }).await.unwrap().into_inner();
        assert_eq!((hb.node_id, hb.seq), (1, 9));
    }

    #[tokio::test(start_paused = true)] // tokio's fake clock: the 5 s mute passes instantly
    async fn a_muted_node_drops_directory_calls_and_stores_nothing() {
        let svc = service();
        svc.state.mute_for(Duration::from_secs(5));
        let err = svc.register(Request::new(register_req(10_001, 100))).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        // The mute is over now: the held call was dropped, not applied.
        let found = svc.query(Request::new(pb::QueryRequest::default())).await.unwrap().into_inner();
        assert!(found.registrations.is_empty());
    }
}
