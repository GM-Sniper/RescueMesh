//! The client's side of the notes mailbox (P3, Phase 2): LeaveNote and AckNotes.
//!
//! Both are state-changing calls, so (Contract, as in Phase 1) they go to **all three nodes** at
//! once with one request_id. A retry reuses the same request_id and the same note_id: the cloud
//! stores a note with create-if-absent on note_id, so a retry, or the same note reaching all
//! three nodes, never makes a second note.
//!
//! A call is done once every node has answered or timed out, so it never takes longer than one
//! call timeout. It counts as sent if at least one node accepted it. Silence is not an error:
//! a node that did not answer is listed as missing and the caller moves on.
//!
//! The cloud side of the rules (120 s lifetime, 20 notes per client with the oldest dropped,
//! delivery in the Register reply, expired notes dropped on delivery) is in the directory rules
//! (P1, `directory.rs`) and the storage (P4, `s3_directory.rs`).

use std::sync::Arc;
use std::time::Duration;

use common::NodeId;
use common::config::ClusterConfig;
use common::pb::{self, directory_client::DirectoryClient};
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::peer::FaultSwitch;

/// How a LeaveNote or AckNotes went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sent {
    /// At least one node accepted. `by` lists every node that did, lowest ID first.
    Ok { by: Vec<NodeId> },
    /// This client is disconnected (fault injection): nothing was sent.
    Disconnected,
    /// No node accepted (silent, down or refused). `why` is from the last one that failed.
    NoNode(String),
}

/// One call, sent the same way to every node.
#[derive(Clone)]
enum Call {
    Leave(pb::LeaveNoteRequest),
    Ack(pb::AckNotesRequest),
}

pub struct Mailbox {
    me: u32,
    nodes: Vec<(NodeId, DirectoryClient<Channel>)>,
    call_timeout: Duration,
    faults: Arc<FaultSwitch>,
}

impl Mailbox {
    /// Connections to every node (lazy: a node that is down is just a failed call later).
    /// Call it inside the tokio runtime.
    pub fn new(
        me: u32,
        nodes: &[(NodeId, &str)],
        call_timeout: Duration,
        faults: Arc<FaultSwitch>,
    ) -> Result<Self, tonic::transport::Error> {
        let mut clients = Vec::new();
        for &(id, addr) in nodes {
            let endpoint = Endpoint::from_shared(format!("http://{addr}"))?.connect_timeout(call_timeout);
            clients.push((id, DirectoryClient::new(endpoint.connect_lazy())));
        }
        Ok(Mailbox { me, nodes: clients, call_timeout, faults })
    }

    // FLAG(P1 Ramy): this uses [timing] rpc_deadline_ms as the call timeout. Once Phase2/P1-Tasks
    // is merged, switch it to [directory] call_timeout_ms so Register and the mailbox wait the same.
    /// Every node in the cluster file.
    pub fn from_cluster(
        me: u32,
        cfg: &ClusterConfig,
        faults: Arc<FaultSwitch>,
    ) -> Result<Self, tonic::transport::Error> {
        let nodes: Vec<(NodeId, &str)> = cfg.nodes.iter().map(|n| (n.id, n.addr.as_str())).collect();
        Self::new(me, &nodes, cfg.timing.rpc_deadline(), faults)
    }

    /// A fresh request_id. Keep it and pass the same one again to retry.
    pub fn new_request_id() -> String {
        Uuid::new_v4().to_string()
    }

    // FLAG(P1 Ramy): on a Silent owner the middleware does ReportSuspect and then LeaveNote with
    // `need_note`. Spawn the LeaveNote (or do not wait on it) so the next candidate is tried at once.
    /// A NEED_RESOURCE note ("I need your resource") from this client to `to`, with a new note_id.
    pub fn need_note(&self, to: u32, resource_id: u64, urgency: u32) -> pb::Note {
        self.note(to, pb::NoteKind::NeedResource, resource_id, String::new(), urgency)
    }

    // FLAG(P2 Laila): when the owner wants a resource back from a holder that is silent, it
    // leaves this note; the holder handles it before anything else when it comes back.
    /// A RETURN_RESOURCE note ("give it back") from this client (the owner) to the holder `to`.
    pub fn return_note(&self, to: u32, resource_id: u64, lease_id: &str) -> pb::Note {
        self.note(to, pb::NoteKind::ReturnResource, resource_id, lease_id.to_string(), 0)
    }

    fn note(&self, to: u32, kind: pb::NoteKind, resource_id: u64, lease_id: String, urgency: u32) -> pb::Note {
        pb::Note {
            note_id: Uuid::new_v4().to_string(),
            to,
            from: self.me,
            kind: kind as i32,
            resource_id,
            lease_id,
            urgency,
            created_at_ms: 0, // set by the node that stores it
            expires_at_ms: 0, // set by the node that stores it
        }
    }

    /// Leaves `note` on every node. A retry passes the same `request_id` and the same note.
    pub async fn leave_note(&self, request_id: &str, note: &pb::Note) -> Sent {
        self.to_all(Call::Leave(pb::LeaveNoteRequest {
            request_id: request_id.to_string(),
            note: Some(note.clone()),
        }))
        .await
    }

    /// Tells every node that this client handled `note_ids`, so they are never delivered again.
    pub async fn ack_notes(&self, request_id: &str, note_ids: &[String]) -> Sent {
        self.to_all(Call::Ack(pb::AckNotesRequest {
            request_id: request_id.to_string(),
            client_id: self.me,
            note_ids: note_ids.to_vec(),
        }))
        .await
    }

    /// Sends `call` to every node at once and waits for each answer or its timeout.
    async fn to_all(&self, call: Call) -> Sent {
        if self.faults.is_disconnected() {
            return Sent::Disconnected;
        }
        let mut calls = JoinSet::new();
        for (id, client) in &self.nodes {
            let (id, client, call, timeout) = (*id, client.clone(), call.clone(), self.call_timeout);
            calls.spawn(async move { (id, call_one(client, call, timeout).await) });
        }
        let mut by = Vec::new();
        let mut why = String::from("no nodes configured");
        while let Some(joined) = calls.join_next().await {
            match joined {
                Ok((id, Ok(()))) => by.push(id),
                Ok((id, Err(e))) => why = format!("node {id}: {e}"),
                Err(_) => {} // the call task panicked: counts as no answer
            }
        }
        by.sort();
        if by.is_empty() { Sent::NoNode(why) } else { Sent::Ok { by } }
    }
}

/// One call to one node, waiting at most `timeout`.
async fn call_one(mut client: DirectoryClient<Channel>, call: Call, timeout: Duration) -> Result<(), String> {
    let sent = async {
        match call {
            Call::Leave(r) => client.leave_note(r).await.map(|_| ()),
            Call::Ack(r) => client.ack_notes(r).await.map(|_| ()),
        }
    };
    match tokio::time::timeout(timeout, sent).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(status)) => Err(format!("{:?}: {}", status.code(), status.message())),
        Err(_elapsed) => Err("silent".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offline::test_cloud;

    const TIMEOUT: Duration = Duration::from_millis(300);

    #[tokio::test]
    async fn a_note_goes_to_every_node_with_one_request_id_and_one_note_id() {
        let (a1, n1) = test_cloud::start().await;
        let (a2, n2) = test_cloud::start().await;
        let (a3, n3) = test_cloud::start().await;
        let mailbox =
            Mailbox::new(10001, &[(1, &a1), (2, &a2), (3, &a3)], TIMEOUT, Arc::new(FaultSwitch::new())).unwrap();
        let note = mailbox.need_note(10002, 77, 8);
        let rid = Mailbox::new_request_id();
        assert_eq!(mailbox.leave_note(&rid, &note).await, Sent::Ok { by: vec![1, 2, 3] });
        // A retry: same request_id, same note.
        assert_eq!(mailbox.leave_note(&rid, &note).await, Sent::Ok { by: vec![1, 2, 3] });

        for node in [&n1, &n2, &n3] {
            let seen = node.leaves.lock().unwrap().clone();
            assert_eq!(seen.len(), 2);
            for r in seen {
                assert_eq!(r.request_id, rid);
                let n = r.note.unwrap();
                assert_eq!((n.note_id.as_str(), n.to, n.from, n.resource_id, n.urgency), (note.note_id.as_str(), 10002, 10001, 77, 8));
                assert_eq!(n.kind, pb::NoteKind::NeedResource as i32);
            }
        }
    }

    #[tokio::test]
    async fn a_silent_or_dead_node_does_not_stop_the_note() {
        let (a1, _n1) = test_cloud::start().await;
        let (a2, n2) = test_cloud::start().await;
        n2.silent.store(true, std::sync::atomic::Ordering::SeqCst);
        let dead = test_cloud::nobody_listening().await;
        let mailbox =
            Mailbox::new(10001, &[(1, &a1), (2, &a2), (3, &dead)], TIMEOUT, Arc::new(FaultSwitch::new())).unwrap();
        let started = std::time::Instant::now();
        let sent = mailbox.leave_note(&Mailbox::new_request_id(), &mailbox.return_note(10002, 77, "L1")).await;
        assert_eq!(sent, Sent::Ok { by: vec![1] });
        assert!(started.elapsed() < TIMEOUT * 3, "waits about one call timeout, not more");
    }

    #[tokio::test]
    async fn no_node_answering_is_reported_and_disconnected_sends_nothing() {
        let dead = test_cloud::nobody_listening().await;
        let faults = Arc::new(FaultSwitch::new());
        let mailbox = Mailbox::new(10001, &[(1, &dead)], TIMEOUT, faults.clone()).unwrap();
        let note = mailbox.need_note(10002, 77, 3);
        assert!(matches!(mailbox.leave_note("r1", &note).await, Sent::NoNode(_)));

        let (a1, n1) = test_cloud::start().await;
        let mailbox = Mailbox::new(10001, &[(1, &a1)], TIMEOUT, faults.clone()).unwrap();
        faults.disconnect();
        assert_eq!(mailbox.leave_note("r2", &note).await, Sent::Disconnected);
        assert_eq!(mailbox.ack_notes("r3", &["x".into()]).await, Sent::Disconnected);
        assert!(n1.leaves.lock().unwrap().is_empty());
        assert!(n1.acks.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn acks_go_to_every_node_for_this_client() {
        let (a1, n1) = test_cloud::start().await;
        let (a2, n2) = test_cloud::start().await;
        let mailbox = Mailbox::new(10001, &[(1, &a1), (2, &a2)], TIMEOUT, Arc::new(FaultSwitch::new())).unwrap();
        let ids = vec!["n1".to_string(), "n2".to_string()];
        assert_eq!(mailbox.ack_notes("r1", &ids).await, Sent::Ok { by: vec![1, 2] });
        for node in [&n1, &n2] {
            let acks = node.acks.lock().unwrap().clone();
            assert_eq!(acks.len(), 1);
            assert_eq!((acks[0].client_id, &acks[0].note_ids), (10001, &ids));
        }
    }
}
