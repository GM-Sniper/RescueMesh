//! End-to-end tests of the peer transport (P5, Phase 2): real listeners on localhost.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::pb;
use tonic::Code;

use super::*;

/// Short contact timeout so the silence tests stay fast.
const T: Duration = Duration::from_millis(300);
const OWNER: u32 = 10001;
const ASKER: u32 = 10002;

/// A test peer: grants (or refuses as busy), counts decisions, keeps what it was sent.
struct TestPeer {
    busy: bool,
    grants: AtomicU32,
    forwards: AtomicU32,
    updates: Mutex<Vec<pb::Update>>,
}

impl TestPeer {
    fn new(busy: bool) -> Arc<Self> {
        Arc::new(TestPeer {
            busy,
            grants: AtomicU32::new(0),
            forwards: AtomicU32::new(0),
            updates: Mutex::new(Vec::new()),
        })
    }
}

#[tonic::async_trait]
impl PeerHandler for TestPeer {
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
        if self.busy {
            return pb::ResourceReply {
                status: pb::ResourceStatus::RefusedBusy as i32,
                lease: None,
                busy_for_ms: 5_000,
            };
        }
        let n = self.grants.fetch_add(1, Ordering::SeqCst) + 1;
        pb::ResourceReply {
            status: pb::ResourceStatus::Granted as i32,
            lease: Some(pb::Lease {
                lease_id: format!("lease-{n}"),
                resource_id: req.resource_id,
                version: 1,
                duration_ms: req.duration_ms,
            }),
            busy_for_ms: 0,
        }
    }

    async fn renew(&self, req: pb::RenewRequest) -> pb::RenewReply {
        pb::RenewReply {
            status: pb::RenewStatus::Granted as i32,
            lease: Some(pb::Lease {
                lease_id: req.lease_id,
                resource_id: 0,
                version: req.version + 1,
                duration_ms: req.duration_ms,
            }),
        }
    }

    async fn release(&self, _req: pb::ReleaseRequest) -> pb::ReleaseReply {
        pb::ReleaseReply {
            status: pb::ReleaseStatus::Ok as i32,
        }
    }

    async fn on_update(&self, update: pb::Update) {
        self.updates.lock().unwrap().push(update);
    }

    async fn forward(&self, _msg: pb::ForwardMessage) {
        self.forwards.fetch_add(1, Ordering::SeqCst);
    }
}

/// Clients on localhost sharing one log and one endpoint table.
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
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut cfg = PeerConfig::new(id, listen);
        cfg.contact_timeout = T;
        let node = PeerNode::start(cfg, handler, self.resolver.clone(), self.log.clone())
            .await
            .unwrap();
        self.resolver.set(id, node.endpoint());
        node
    }

    /// Incoming rows at `client` for `message_id`, in the order they were logged.
    fn rows_in(&self, client: u32, message_id: &str) -> Vec<PeerLogRow> {
        self.log
            .rows()
            .into_iter()
            .filter(|r| r.client_id == client && r.direction == "in" && r.message_id == message_id)
            .collect()
    }
}

fn ask(from: u32, resource_id: u64, message_id: &str) -> pb::ResourceRequest {
    pb::ResourceRequest {
        message_id: message_id.into(),
        from,
        resource_id,
        quantity: 1,
        urgency: 5,
        duration_ms: 30_000,
        ..Default::default()
    }
}

#[tokio::test]
async fn two_clients_talk_directly_and_both_sides_log_it() {
    let net = Net::new();
    let owner = TestPeer::new(false);
    let a = net.client(OWNER, owner.clone()).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    match b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "m1")).await {
        ResourceOutcome::Granted(lease) => assert_eq!((lease.resource_id, lease.version), (7, 1)),
        other => panic!("expected a grant, got {other:?}"),
    }

    let rows = net.log.rows();
    let sent: Vec<&PeerLogRow> = rows.iter().filter(|r| r.direction == "out").collect();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        (sent[0].client_id, sent[0].peer_client, sent[0].peer_addr.as_str(), sent[0].result.as_str()),
        (ASKER, OWNER, a.endpoint(), "GRANTED"),
        "the asker called the owner's own listener, not the cloud"
    );
    let got = net.rows_in(OWNER, "m1");
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].peer_client, got[0].result.as_str(), got[0].repeat), (ASKER, "GRANTED", false));
    assert!(got[0].peer_addr.starts_with("127.0.0.1:"), "the caller is a client socket");
}

#[tokio::test]
async fn renew_and_release_go_through() {
    let net = Net::new();
    let a = net.client(OWNER, TestPeer::new(false)).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    let renew = pb::RenewRequest {
        message_id: new_message_id(),
        lease_id: "lease-1".into(),
        version: 1,
        duration_ms: 10_000,
        check_only: false,
    };
    match b.caller().renew(a.endpoint(), OWNER, renew).await {
        CallResult::Replied(r) => assert_eq!(r.lease.map(|l| l.version), Some(2)),
        other => panic!("{other:?}"),
    }
    let release = pb::ReleaseRequest {
        message_id: new_message_id(),
        lease_id: "lease-1".into(),
        version: 2,
    };
    match b.caller().release(a.endpoint(), OWNER, release).await {
        CallResult::Replied(r) => assert_eq!(r.status, pb::ReleaseStatus::Ok as i32),
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_message_id_gets_the_same_reply_and_the_owner_decides_once() {
    let net = Net::new();
    let owner = TestPeer::new(false);
    let a = net.client(OWNER, owner.clone()).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;
    let ep = a.endpoint();
    let c = b.caller();

    let first = c.request_resource(ep, OWNER, ask(ASKER, 7, "m1")).await;
    let again = c.request_resource(ep, OWNER, ask(ASKER, 7, "m1")).await;
    let (ResourceOutcome::Granted(l1), ResourceOutcome::Granted(l2)) = (first, again) else {
        panic!("both copies must be grants");
    };
    assert_eq!(l1.lease_id, l2.lease_id, "the retry got the stored grant");

    // Three copies of a new message at the same moment.
    let (x, y, z) = tokio::join!(
        c.request_resource(ep, OWNER, ask(ASKER, 8, "m2")),
        c.request_resource(ep, OWNER, ask(ASKER, 8, "m2")),
        c.request_resource(ep, OWNER, ask(ASKER, 8, "m2")),
    );
    let ids: Vec<String> = [x, y, z]
        .into_iter()
        .map(|o| match o {
            ResourceOutcome::Granted(l) => l.lease_id,
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(ids.iter().all(|i| *i == ids[0]));

    assert_eq!(owner.grants.load(Ordering::SeqCst), 2, "one decision per message_id");
    let repeats: Vec<bool> = net.rows_in(OWNER, "m1").iter().map(|r| r.repeat).collect();
    assert_eq!(repeats, vec![false, true]);
}

#[tokio::test]
async fn a_refusal_is_an_answer_but_silence_is_not() {
    let net = Net::new();
    let busy = net.client(OWNER, TestPeer::new(true)).await;
    let asker = net.client(ASKER, Arc::new(StandInHandler)).await;
    let c = asker.caller();

    let out = c.request_resource(busy.endpoint(), OWNER, ask(ASKER, 7, "r1")).await;
    assert!(matches!(out, ResourceOutcome::RefusedBusy { busy_for_ms: 5_000 }), "{out:?}");

    let stand_in = net.client(10003, Arc::new(StandInHandler)).await;
    let out = c.request_resource(stand_in.endpoint(), 10003, ask(ASKER, 7, "r2")).await;
    assert!(matches!(out, ResourceOutcome::RefusedUnknown), "{out:?}");

    // The owner is disconnected: the caller waits the contact timeout, and no longer.
    busy.disconnect();
    let started = Instant::now();
    let out = c.request_resource(busy.endpoint(), OWNER, ask(ASKER, 7, "r3")).await;
    let waited = started.elapsed();
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");
    assert!(
        waited >= T - Duration::from_millis(20) && waited < T + Duration::from_millis(500),
        "waited {waited:?}"
    );

    // Nobody listening at all is silence too.
    let out = c.request_resource("127.0.0.1:1", OWNER, ask(ASKER, 7, "r4")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");
}

#[tokio::test]
async fn a_disconnected_client_sends_nothing_until_it_reconnects() {
    let net = Net::new();
    let owner = TestPeer::new(false);
    let a = net.client(OWNER, owner.clone()).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    b.disconnect();
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "d1")).await;
    assert!(matches!(out, ResourceOutcome::Disconnected), "{out:?}");
    assert_eq!(owner.grants.load(Ordering::SeqCst), 0);
    assert!(net.rows_in(OWNER, "d1").is_empty(), "nothing reached the owner");

    b.reconnect();
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "d1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
}

#[tokio::test]
async fn a_timed_disconnect_ends_by_itself() {
    let net = Net::new();
    let a = net.client(OWNER, TestPeer::new(false)).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    a.disconnect_for(Duration::from_millis(500));
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "t1")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");
    tokio::time::sleep(Duration::from_millis(400)).await; // 300 ms timeout + 400 ms > 500 ms
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "t2")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
}

#[tokio::test]
async fn kill_forgets_everything_and_rejoin_answers_on_the_same_endpoint() {
    let net = Net::new();
    let owner = TestPeer::new(false);
    let a = net.client(OWNER, owner.clone()).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;
    let ep = a.endpoint().to_string();

    let out = b.caller().request_resource(&ep, OWNER, ask(ASKER, 7, "k1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");

    a.kill().await;
    assert!(!a.is_running().await);
    let out = b.caller().request_resource(&ep, OWNER, ask(ASKER, 7, "k2")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "a dead client is silent: {out:?}");
    let out = a.caller().request_resource(b.endpoint(), ASKER, ask(OWNER, 1, "k3")).await;
    assert!(matches!(out, ResourceOutcome::Disconnected), "a dead client sends nothing: {out:?}");

    a.rejoin().await.unwrap();
    assert!(a.is_running().await);
    assert_eq!(a.endpoint(), ep);
    let out = b.caller().request_resource(&ep, OWNER, ask(ASKER, 7, "k1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
    let repeats: Vec<bool> = net.rows_in(OWNER, "k1").iter().map(|r| r.repeat).collect();
    assert_eq!(repeats, vec![false, false], "after a kill the stored replies are gone");
    assert_eq!(owner.grants.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_delay_slows_answers_and_a_long_one_looks_like_silence() {
    let net = Net::new();
    let a = net.client(OWNER, TestPeer::new(false)).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    a.set_delay(Duration::from_millis(150));
    let started = Instant::now();
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "w1")).await;
    assert!(matches!(out, ResourceOutcome::Granted(_)), "{out:?}");
    assert!(started.elapsed() >= Duration::from_millis(140));

    a.set_delay(T + Duration::from_millis(200));
    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "w2")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "a reply later than the timeout is silence: {out:?}");
    a.set_delay(Duration::ZERO);
}

#[tokio::test]
async fn a_subscriber_is_dropped_after_two_failed_pushes() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s1h = TestPeer::new(false);
    let s1 = net.client(10002, s1h.clone()).await;
    let s2h = TestPeer::new(false);
    let s2 = net.client(10003, s2h.clone()).await;

    for s in [&s1, &s2] {
        let req = pb::SubscribeRequest {
            message_id: new_message_id(),
            resource_id: 7,
            from: s.client_id(),
        };
        let out = s.caller().subscribe(owner.endpoint(), OWNER, req).await;
        assert!(matches!(out, CallResult::Replied(_)), "{out:?}");
    }
    assert_eq!(owner.subscriptions().subscribers(7), vec![10002, 10003]);

    s2.disconnect();
    let first = owner.push_update(7, "lease-1", 2, pb::UpdateState::Renewed).await;
    assert_eq!((first.delivered, first.failed, first.dropped), (vec![10002], vec![10003], vec![]));
    let second = owner.push_update(7, "lease-1", 3, pb::UpdateState::Expired).await;
    assert_eq!((second.delivered, second.failed, second.dropped), (vec![10002], vec![10003], vec![10003]));
    assert_eq!(owner.subscriptions().subscribers(7), vec![10002]);

    let states: Vec<i32> = s1h.updates.lock().unwrap().iter().map(|u| u.state).collect();
    assert_eq!(states, vec![pb::UpdateState::Renewed as i32, pb::UpdateState::Expired as i32]);
    assert!(s2h.updates.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_push_that_gets_through_resets_the_count() {
    let net = Net::new();
    let owner = net.client(OWNER, Arc::new(StandInHandler)).await;
    let s = net.client(10002, TestPeer::new(false)).await;
    let req = pb::SubscribeRequest {
        message_id: new_message_id(),
        resource_id: 7,
        from: 10002,
    };
    assert!(matches!(s.caller().subscribe(owner.endpoint(), OWNER, req).await, CallResult::Replied(_)));

    s.disconnect();
    assert_eq!(owner.push_update(7, "l", 2, pb::UpdateState::Renewed).await.failed, vec![10002]);
    s.reconnect();
    assert_eq!(owner.push_update(7, "l", 3, pb::UpdateState::Renewed).await.delivered, vec![10002]);
    s.disconnect();
    let third = owner.push_update(7, "l", 4, pb::UpdateState::Renewed).await;
    assert_eq!((third.failed, third.dropped), (vec![10002], vec![]), "one failure after a success is not two in a row");
    assert_eq!(owner.subscriptions().subscribers(7), vec![10002]);
}

#[tokio::test]
async fn bad_calls_are_rejected_not_silent() {
    let net = Net::new();
    let a = net.client(OWNER, TestPeer::new(false)).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;

    let out = b.caller().request_resource(a.endpoint(), OWNER, ask(ASKER, 7, "")).await;
    assert!(matches!(&out, ResourceOutcome::Failed(s) if s.code() == Code::InvalidArgument), "{out:?}");

    let req = pb::SubscribeRequest {
        message_id: "s1".into(),
        resource_id: 7,
        from: 0,
    };
    let out = b.caller().subscribe(a.endpoint(), OWNER, req).await;
    assert!(matches!(&out, CallResult::Failed(s) if s.code() == Code::InvalidArgument), "{out:?}");
}

#[tokio::test]
async fn a_forward_that_arrives_twice_reaches_the_handler_once() {
    let net = Net::new();
    let p = TestPeer::new(false);
    let a = net.client(OWNER, p.clone()).await;
    let b = net.client(ASKER, Arc::new(StandInHandler)).await;
    let c = net.client(10003, Arc::new(StandInHandler)).await;

    // The same message reaches `a` from two neighbours (same message_id on every hop).
    let msg = pb::ForwardMessage {
        message_id: "f1".into(),
        origin: 10009,
        hops_left: 2,
        ..Default::default()
    };
    assert!(matches!(b.caller().forward(a.endpoint(), OWNER, msg.clone()).await, CallResult::Replied(_)));
    assert!(matches!(c.caller().forward(a.endpoint(), OWNER, msg).await, CallResult::Replied(_)));

    assert_eq!(p.forwards.load(Ordering::SeqCst), 1);
    let repeats: Vec<bool> = net.rows_in(OWNER, "f1").iter().map(|r| r.repeat).collect();
    assert_eq!(repeats, vec![false, true], "the log counts the duplicate for P6");
}
