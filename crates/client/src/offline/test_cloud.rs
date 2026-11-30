//! Fake cloud nodes for the tests: a Directory service that records LeaveNote and AckNotes.
//! Register, Query and ReportSuspect are not needed here and answer "unimplemented".

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::pb::{self, directory_server::{Directory, DirectoryServer}};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

#[derive(Default)]
pub(crate) struct FakeNode {
    pub leaves: Mutex<Vec<pb::LeaveNoteRequest>>,
    pub acks: Mutex<Vec<pb::AckNotesRequest>>,
    /// True = take far longer than any caller waits (a muted node).
    pub silent: AtomicBool,
}

struct Svc(Arc<FakeNode>);

impl Svc {
    async fn wait_if_silent(&self) {
        if self.0.silent.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }
}

#[tonic::async_trait]
impl Directory for Svc {
    async fn register(&self, _: Request<pb::RegisterRequest>) -> Result<Response<pb::RegisterReply>, Status> {
        Err(Status::unimplemented("not in this fake"))
    }

    async fn query(&self, _: Request<pb::QueryRequest>) -> Result<Response<pb::QueryReply>, Status> {
        Err(Status::unimplemented("not in this fake"))
    }

    async fn report_suspect(
        &self,
        _: Request<pb::ReportSuspectRequest>,
    ) -> Result<Response<pb::ReportSuspectReply>, Status> {
        Err(Status::unimplemented("not in this fake"))
    }

    async fn leave_note(&self, r: Request<pb::LeaveNoteRequest>) -> Result<Response<pb::LeaveNoteReply>, Status> {
        self.wait_if_silent().await;
        self.0.leaves.lock().unwrap().push(r.into_inner());
        Ok(Response::new(pb::LeaveNoteReply {}))
    }

    async fn ack_notes(&self, r: Request<pb::AckNotesRequest>) -> Result<Response<pb::AckNotesReply>, Status> {
        self.wait_if_silent().await;
        self.0.acks.lock().unwrap().push(r.into_inner());
        Ok(Response::new(pb::AckNotesReply {}))
    }
}

/// Starts one fake node on a free local port. Returns its "host:port" and what it records.
pub(crate) async fn start() -> (String, Arc<FakeNode>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let node = Arc::new(FakeNode::default());
    let svc = Svc(node.clone());
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(DirectoryServer::new(svc))
            .serve_with_incoming(TcpIncoming::from(listener))
            .await;
    });
    (addr, node)
}

/// A local address with nothing listening (a node that is down).
pub(crate) async fn nobody_listening() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().to_string() // the listener closes when dropped here
}
