//! End-to-end tests of zone subscriptions (P5, Phase 2; Contract, "Zone subscriptions and
//! incident updates"). Real listeners on localhost.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use common::config::PeerSettings;
use common::pb;
use tonic::Code;

use super::*;

const OWNER: u32 = 10001;
const S1: u32 = 10002;
const S2: u32 = 10003;
const HOPS: u32 = 3;

fn z(x: u32, y: u32) -> pb::Zone {
    pb::Zone { x, y }
}

/// Keeps every forward it receives (stands in for P6's dissemination).
#[derive(Default)]
struct Recorder {
    forwards: Mutex<Vec<pb::ForwardMessage>>,
}

impl Recorder {
    fn got(&self) -> Vec<pb::ForwardMessage> {
        self.forwards.lock().unwrap().clone()
    }
}

#[tonic::async_trait]
impl PeerHandler for Recorder {
    async fn request_resource(&self, _req: pb::ResourceRequest) -> pb::ResourceReply {
        pb::ResourceReply::default()
    }
    async fn renew(&self, _req: pb::RenewRequest) -> pb::RenewReply {
        pb::RenewReply::default()
    }
    async fn release(&self, _req: pb::ReleaseRequest) -> pb::ReleaseReply {
        pb::ReleaseReply::default()
    }
    async fn on_update(&self, _update: pb::Update) {}
    async fn forward(&self, msg: pb::ForwardMessage) {
        self.forwards.lock().unwrap().push(msg);
    }
}

/// Clients on localhost sharing one log and one endpoint table. Short contact timeout.
struct Net {
    log: Arc<PeerLog>,
    resolver: Arc<StaticResolver>,
}

impl Net {
    fn new() -> Self {
        Net {
            log: Arc::new(PeerLog::in_memory()),
            resolver: Arc::new(StaticResolver::new()),
        }
    }

    async fn client(&self, id: u32, handler: Arc<dyn PeerHandler>) -> Arc<PeerNode> {
        let settings = PeerSettings {
            contact_timeout_ms: 300,
            reply_memory_ms: 120_000,
            max_failed_pushes: 2,
        };
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = PeerConfig::from_settings(id, listen, &settings);
        let node = PeerNode::start(cfg, handler, self.resolver.clone(), self.log.clone())
            .await
            .unwrap();
        self.resolver.set(id, node.endpoint());
        node
    }
}

fn target(node: &PeerNode) -> (u32, String) {
    (node.client_id(), node.endpoint().to_string())
}

#[tokio::test]
async fn a_summary_reaches_only_the_subscribers_of_that_zone() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let r1 = Arc::new(Recorder::default());
    let s1 = net.client(S1, r1.clone()).await;
    let r2 = Arc::new(Recorder::default());
    let s2 = net.client(S2, r2.clone()).await;

    assert_eq!(s1.subscribe_to_zones(&[z(1, 1)], &[target(&owner)]).await, vec![OWNER]);
    assert_eq!(s2.subscribe_to_zones(&[z(2, 2)], &[target(&owner)]).await, vec![OWNER]);
    assert_eq!(owner.zone_subscriptions().subscribers((1, 1)), vec![S1]);

    let report = owner.push_incident(&z(1, 1), b"fire at (1,1)".to_vec(), HOPS).await;
    assert_eq!((report.delivered, report.failed, report.dropped), (vec![S1], vec![], vec![]));

    let got = r1.got();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].kind, pb::ForwardKind::IncidentSummary as i32);
    assert_eq!(got[0].origin, OWNER);
    assert_eq!(got[0].zone_scope, Some(z(1, 1)));
    assert_eq!(got[0].payload, b"fire at (1,1)".to_vec());
    assert_eq!(got[0].hops_left, HOPS);
    assert!(r2.got().is_empty(), "zone (2,2) heard nothing about zone (1,1)");
}

#[tokio::test]
async fn one_subscription_can_cover_several_zones_and_be_narrowed() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let r = Arc::new(Recorder::default());
    let s = net.client(S1, r.clone()).await;

    s.subscribe_to_zones(&[z(0, 0), z(0, 1)], &[target(&owner)]).await;
    assert_eq!(owner.zone_subscriptions().zones_of(S1), vec![(0, 0), (0, 1)]);
    assert_eq!(owner.push_incident(&z(0, 0), b"a".to_vec(), HOPS).await.delivered, vec![S1]);
    assert_eq!(owner.push_incident(&z(0, 1), b"b".to_vec(), HOPS).await.delivered, vec![S1]);

    s.unsubscribe_from_zones(&[z(0, 1)]).await;
    assert_eq!(owner.zone_subscriptions().zones_of(S1), vec![(0, 0)]);
    assert!(owner.push_incident(&z(0, 1), b"c".to_vec(), HOPS).await.delivered.is_empty());
    assert_eq!(s.my_zone_subscriptions().zones(), vec![(0, 0)]);
    assert_eq!(r.got().len(), 2);
}

#[tokio::test]
async fn a_zone_subscriber_is_dropped_after_two_failed_pushes() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s1 = net.client(S1, Arc::new(Recorder::default())).await;
    let s2 = net.client(S2, Arc::new(Recorder::default())).await;
    s1.subscribe_to_zones(&[z(3, 3)], &[target(&owner)]).await;
    s2.subscribe_to_zones(&[z(3, 3)], &[target(&owner)]).await;

    s2.disconnect();
    let first = owner.push_incident(&z(3, 3), b"1".to_vec(), HOPS).await;
    assert_eq!((first.delivered, first.failed, first.dropped), (vec![S1], vec![S2], vec![]));
    let second = owner.push_incident(&z(3, 3), b"2".to_vec(), HOPS).await;
    assert_eq!((second.delivered, second.failed, second.dropped), (vec![S1], vec![S2], vec![S2]));
    assert_eq!(owner.zone_subscriptions().subscribers((3, 3)), vec![S1]);
}

#[tokio::test]
async fn every_subscriber_gets_the_same_message_id_so_relays_are_duplicates() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let r1 = Arc::new(Recorder::default());
    let s1 = net.client(S1, r1.clone()).await;
    let r2 = Arc::new(Recorder::default());
    let s2 = net.client(S2, r2.clone()).await;
    s1.subscribe_to_zones(&[z(4, 4)], &[target(&owner)]).await;
    s2.subscribe_to_zones(&[z(4, 4)], &[target(&owner)]).await;

    owner.push_incident(&z(4, 4), b"x".to_vec(), HOPS).await;
    let (m1, m2) = (r1.got().remove(0), r2.got().remove(0));
    assert_eq!(m1.message_id, m2.message_id);

    // s1 relays the same message to s2 (as P6's forwarding would): s2 sees a duplicate.
    let relay = pb::ForwardMessage { hops_left: m1.hops_left - 1, ..m1 };
    assert!(matches!(s1.caller().forward(s2.endpoint(), S2, relay).await, CallResult::Replied(_)));
    assert_eq!(r2.got().len(), 1, "the relayed copy did not reach the handler again");
}

#[tokio::test]
async fn moving_zone_moves_the_subscription() {
    let net = Net::new();
    let old_owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let new_owner = net.client(10009, Arc::new(StandInHandler)).await;
    let s = net.client(S1, Arc::new(Recorder::default())).await;

    s.subscribe_to_zones(&[z(0, 0)], &[target(&old_owner)]).await;
    let ok = s.move_zone_subscriptions(&[z(0, 0)], &[z(3, 4)], &[target(&new_owner)]).await;
    assert_eq!(ok, vec![10009]);
    assert!(old_owner.zone_subscriptions().subscribers((0, 0)).is_empty());
    assert_eq!(new_owner.zone_subscriptions().subscribers((3, 4)), vec![S1]);
    assert_eq!(s.my_zone_subscriptions().zones(), vec![(3, 4)]);

    // Deregistering ends every subscription.
    s.unsubscribe_from_all_zones().await;
    assert!(new_owner.zone_subscriptions().subscribers((3, 4)).is_empty());
    assert!(s.my_zone_subscriptions().zones().is_empty());
}

#[tokio::test]
async fn a_repeated_subscribe_is_one_subscription() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s = net.client(S1, Arc::new(Recorder::default())).await;
    let req = pb::SubscribeZonesRequest {
        message_id: "sz-1".into(),
        subscriber: S1,
        zones: vec![z(1, 2)],
    };
    for _ in 0..2 {
        let out = s.caller().subscribe_zones(owner.endpoint(), OWNER, req.clone()).await;
        assert!(matches!(out, CallResult::Replied(_)), "{out:?}");
    }
    assert_eq!(owner.zone_subscriptions().subscribers((1, 2)), vec![S1]);
    let repeats: Vec<bool> = net
        .log
        .rows()
        .into_iter()
        .filter(|r| r.client_id == OWNER && r.direction == "in" && r.message_id == "sz-1")
        .map(|r| r.repeat)
        .collect();
    assert_eq!(repeats, vec![false, true]);
}

#[tokio::test]
async fn bad_zone_calls_are_rejected() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s = net.client(S1, Arc::new(Recorder::default())).await;
    for (subscriber, zones) in [(0, vec![z(1, 1)]), (S1, vec![]), (S1, vec![z(5, 0)])] {
        let req = pb::SubscribeZonesRequest {
            message_id: new_message_id(),
            subscriber,
            zones,
        };
        let out = s.caller().subscribe_zones(owner.endpoint(), OWNER, req).await;
        assert!(matches!(&out, CallResult::Failed(st) if st.code() == Code::InvalidArgument), "{out:?}");
    }
    assert!(owner.zone_subscriptions().zones_of(S1).is_empty());
}

#[tokio::test]
async fn a_killed_client_forgets_its_zone_subscribers() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s = net.client(S1, Arc::new(Recorder::default())).await;
    s.subscribe_to_zones(&[z(2, 3)], &[target(&owner)]).await;
    assert_eq!(owner.zone_subscriptions().subscribers((2, 3)), vec![S1]);

    owner.kill().await;
    owner.rejoin().await.unwrap();
    assert!(owner.zone_subscriptions().subscribers((2, 3)).is_empty(), "memory was lost with the kill");
}
