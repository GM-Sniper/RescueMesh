//! Tests for P1's review points on the peer transport (P5, Phase 2): a crashing handler, and
//! the `[peer]` settings reaching the listener and the caller. Real listeners on localhost.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use common::config::PeerSettings;
use common::pb;
use tonic::Code;

use super::*;

const OWNER: u32 = 10001;
const ASKER: u32 = 10002;

/// Crashes on its first resource request (a bug in new owner code), grants afterwards.
struct CrashesOnce {
    calls: AtomicU32,
}

#[tonic::async_trait]
impl PeerHandler for CrashesOnce {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("owner bug (expected in this test)");
        }
        pb::ResourceReply {
            status: pb::ResourceStatus::Granted as i32,
            lease: Some(pb::Lease {
                lease_id: "lease-1".into(),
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

async fn start(id: u32, settings: &PeerSettings, handler: Arc<dyn PeerHandler>, resolver: &Arc<StaticResolver>, log: &Arc<PeerLog>) -> Arc<PeerNode> {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = PeerConfig::from_settings(id, listen, settings);
    let node = PeerNode::start(cfg, handler, resolver.clone(), log.clone()).await.unwrap();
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

#[tokio::test]
async fn a_crashing_handler_fails_one_call_and_the_retry_runs_it_again() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let settings = PeerSettings::default();
    let owner = Arc::new(CrashesOnce { calls: AtomicU32::new(0) });
    let a = start(OWNER, &settings, owner.clone(), &resolver, &log).await;
    let b = start(ASKER, &settings, Arc::new(StandInHandler), &resolver, &log).await;

    // The crash is reported as a failed call (not silence, and the caller does not crash).
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask("c1")).await;
    assert!(matches!(&out, ResourceOutcome::Failed(s) if s.code() == Code::Internal), "{out:?}");

    // The retry with the same message_id is handled again instead of failing for 120 s.
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask("c1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
    assert_eq!(owner.calls.load(Ordering::SeqCst), 2);

    let rows: Vec<(String, bool)> = log
        .rows()
        .into_iter()
        .filter(|r| r.client_id == OWNER && r.direction == "in" && r.message_id == "c1")
        .map(|r| (r.result, r.repeat))
        .collect();
    assert_eq!(rows, vec![("HANDLER_FAILED".to_string(), false), ("GRANTED".to_string(), false)]);
}

#[tokio::test]
async fn the_peer_table_sets_the_timeout_the_memory_and_the_push_limit() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let settings = PeerSettings {
        contact_timeout_ms: 150,
        reply_memory_ms: 1_500,
        max_failed_pushes: 1,
    };
    settings.check().unwrap();
    let owner = start(OWNER, &settings, Arc::new(StandInHandler), &resolver, &log).await;
    let sub = start(ASKER, &settings, Arc::new(StandInHandler), &resolver, &log).await;
    assert_eq!(owner.config().contact_timeout, Duration::from_millis(150));
    assert_eq!(owner.config().reply_memory, Duration::from_millis(1_500));

    // Contact timeout: a silent owner is given up on after 150 ms, not the 1 s default.
    owner.disconnect();
    let started = Instant::now();
    let out = sub.caller().request_resource(owner.endpoint(), OWNER, ask("s1")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");
    assert!(started.elapsed() < Duration::from_millis(600), "waited {:?}", started.elapsed());
    owner.reconnect();

    // Push limit: with max_failed_pushes = 1, one failed push drops the subscriber.
    let req = pb::SubscribeRequest {
        message_id: new_message_id(),
        resource_id: 7,
        from: ASKER,
    };
    assert!(matches!(sub.caller().subscribe(owner.endpoint(), OWNER, req).await, CallResult::Replied(_)));
    sub.disconnect();
    let report = owner.push_update(7, "lease-1", 2, pb::UpdateState::Renewed).await;
    assert_eq!(report.dropped, vec![ASKER]);
    assert!(owner.subscriptions().subscribers(7).is_empty());
}
