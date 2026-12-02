//! The `attempt` column (P5, Phase 2; grading: "log the message_id of every peer call and each
//! retry, so a call cut short by a failure can be shown to finish under the same ID").
//! Real listeners on localhost.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::config::PeerSettings;
use common::pb;

use super::*;

const OWNER: u32 = 10001;
const ASKER: u32 = 10002;

/// Grants every request (the lease ID names the resource).
struct Grants;

#[tonic::async_trait]
impl PeerHandler for Grants {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        pb::ResourceReply {
            status: pb::ResourceStatus::Granted as i32,
            lease: Some(pb::Lease {
                lease_id: format!("lease-{}", req.resource_id),
                resource_id: req.resource_id,
                version: 1,
                duration_ms: req.duration_ms,
            }),
            busy_for_ms: 0,
        }
    }
    async fn renew(&self, _req: pb::RenewRequest) -> pb::RenewReply {
        pb::RenewReply::default()
    }
    async fn release(&self, _req: pb::ReleaseRequest) -> pb::ReleaseReply {
        pb::ReleaseReply::default()
    }
    async fn on_update(&self, _update: pb::Update) {}
    async fn forward(&self, _msg: pb::ForwardMessage) {}
}

async fn start(id: u32, handler: Arc<dyn PeerHandler>, resolver: &Arc<StaticResolver>, log: &Arc<PeerLog>) -> Arc<PeerNode> {
    let settings = PeerSettings {
        contact_timeout_ms: 300,
        reply_memory_ms: 120_000,
        max_failed_pushes: 2,
    };
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node = PeerNode::start(PeerConfig::from_settings(id, listen, &settings), handler, resolver.clone(), log.clone())
        .await
        .unwrap();
    resolver.set(id, node.endpoint());
    node
}

fn ask(message_id: &str) -> pb::ResourceRequest {
    pb::ResourceRequest {
        message_id: message_id.into(),
        from: ASKER,
        resource_id: 7,
        quantity: 1,
        urgency: 5,
        duration_ms: 30_000,
        ..Default::default()
    }
}

/// (direction, attempt, result) of every row for this message_id, in log order.
fn trail(log: &PeerLog, message_id: &str) -> Vec<(&'static str, u32, String)> {
    log.rows()
        .into_iter()
        .filter(|r| r.message_id == message_id)
        .map(|r| (r.direction, r.attempt, r.result))
        .collect()
}

#[tokio::test]
async fn a_call_cut_short_finishes_under_the_same_message_id_on_attempt_2() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, Arc::new(Grants), &resolver, &log).await;
    let asker = start(ASKER, Arc::new(StandInHandler), &resolver, &log).await;

    // The owner drops off for 500 ms: the first attempt gets silence (300 ms timeout).
    owner.disconnect_for(Duration::from_millis(500));
    let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("r-1")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");

    // It is back: the retry reuses the message_id and is granted.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("r-1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");

    assert_eq!(
        trail(&log, "r-1"),
        vec![
            ("out", 1, "SILENT".to_string()),
            ("in", 1, "GRANTED".to_string()), // the owner saw it once: the first copy was held
            ("out", 2, "GRANTED".to_string()),
        ]
    );
}

#[tokio::test]
async fn a_repeat_that_reaches_the_owner_is_counted_on_both_sides() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, Arc::new(Grants), &resolver, &log).await;
    let asker = start(ASKER, Arc::new(StandInHandler), &resolver, &log).await;

    for _ in 0..3 {
        let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("r-2")).await;
        assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
    }
    let attempts = |dir: &str| -> Vec<u32> {
        log.rows()
            .into_iter()
            .filter(|r| r.message_id == "r-2" && r.direction == dir)
            .map(|r| r.attempt)
            .collect()
    };
    assert_eq!(attempts("out"), vec![1, 2, 3]);
    assert_eq!(attempts("in"), vec![1, 2, 3]);
    let repeats: Vec<bool> = log
        .rows()
        .into_iter()
        .filter(|r| r.message_id == "r-2" && r.direction == "in")
        .map(|r| r.repeat)
        .collect();
    assert_eq!(repeats, vec![false, true, true], "only the first was decided; the others got the stored grant");
}

#[tokio::test]
async fn different_message_ids_each_start_at_attempt_1() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, Arc::new(Grants), &resolver, &log).await;
    let asker = start(ASKER, Arc::new(StandInHandler), &resolver, &log).await;
    for id in ["a", "b", "c"] {
        asker.caller().request_resource(owner.endpoint(), OWNER, ask(id)).await;
    }
    assert!(log.rows().iter().all(|r| r.attempt == 1));
}
