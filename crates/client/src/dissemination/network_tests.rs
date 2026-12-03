//! Dissemination over real peer listeners (P5's transport) on 127.0.0.1.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::pb::{ForwardKind, ForwardMessage, Zone};
use tokio::sync::mpsc::UnboundedReceiver;

use super::{Config, Dissemination, DisseminationLog, Peer, StaticPeers, WithDissemination};
use crate::peer::{PeerConfig, PeerLog, PeerNode, StandInHandler, StaticResolver};

/// Long enough for a few local hops; a missing delivery is found by waiting this long.
const WAIT: Duration = Duration::from_millis(1500);

struct Client {
    diss: Arc<Dissemination>,
    delivered: UnboundedReceiver<ForwardMessage>,
    node: Arc<PeerNode>,
    peers: Arc<StaticPeers>,
}

struct Net {
    peer_log: Arc<PeerLog>,
    diss_log: Arc<DisseminationLog>,
    clients: Vec<Client>,
}

impl Net {
    /// `n` clients with IDs 10000.. (Contract: client IDs start at 10000), no peers known yet.
    async fn start(n: u32) -> Net {
        let peer_log = Arc::new(PeerLog::in_memory());
        let diss_log = Arc::new(DisseminationLog::in_memory());
        let resolver = Arc::new(StaticResolver::new());
        let mut clients = Vec::new();
        for i in 0..n {
            let id = 10_000 + i;
            let peers = Arc::new(StaticPeers::default());
            let (diss, delivered) = Dissemination::new(id, Config::default(), peers.clone(), diss_log.clone());
            let handler = Arc::new(WithDissemination::new(Arc::new(StandInHandler), diss.clone()));
            let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let mut cfg = PeerConfig::new(id, listen);
            cfg.contact_timeout = Duration::from_millis(500);
            let node = PeerNode::start(cfg, handler, resolver.clone(), peer_log.clone()).await.unwrap();
            resolver.set(id, node.endpoint());
            diss.attach_node(node.clone(), resolver.clone());
            clients.push(Client { diss, delivered, node, peers });
        }
        Net { peer_log, diss_log, clients }
    }

    fn peer(&self, i: usize) -> Peer {
        let c = &self.clients[i];
        Peer { client_id: c.diss.client_id(), endpoint: c.node.endpoint().to_string() }
    }

    /// Client `i` may forward to the clients in `to`.
    fn link(&self, i: usize, to: &[usize]) {
        self.clients[i].peers.set(to.iter().map(|&j| self.peer(j)).collect());
    }

    async fn summary_from(&self, i: usize) -> ForwardMessage {
        self.clients[i].diss.originate(ForwardKind::IncidentSummary, Zone { x: 1, y: 2 }, b"fire".to_vec()).await
    }
}

/// The first message client `i` receives, or None if nothing comes within WAIT.
async fn next(c: &mut Client) -> Option<ForwardMessage> {
    tokio::time::timeout(WAIT, c.delivered.recv()).await.ok().flatten()
}

#[tokio::test]
async fn every_peer_gets_the_message_once_over_the_network() {
    // 4 clients that all know each other: with fan-out 3 the origin reaches the other 3 at once,
    // and their forwards to each other are repeats. (With more clients, who is reached on which
    // hop depends on the random message ID, which would make the test flaky.)
    let mut net = Net::start(4).await;
    for i in 0..4 {
        net.link(i, &(0..4).filter(|&j| j != i).collect::<Vec<_>>());
    }
    let m = net.summary_from(0).await;

    for i in 1..4 {
        let got = next(&mut net.clients[i]).await.unwrap_or_else(|| panic!("client {i} got nothing"));
        assert_eq!(got.message_id, m.message_id); // the same ID on every hop
        assert_eq!(got.origin, 10_000);
    }
    tokio::time::sleep(Duration::from_millis(300)).await; // let the last copies land
    for c in net.clients.iter_mut().skip(1) {
        assert!(c.delivered.try_recv().is_err(), "a client got the message twice");
    }

    // Every Forward went from one client listener to another: the cloud is not in the path.
    let forwards: Vec<_> = net.peer_log.rows().into_iter().filter(|r| r.call == "Forward").collect();
    assert!(!forwards.is_empty());
    assert!(forwards.iter().all(|r| r.message_id == m.message_id && r.peer_addr.starts_with("127.0.0.1")));
    // A repeat is answered from P5's reply cache (repeat = true) and never reaches the handler.
    let handled = net.diss_log.rows().into_iter().filter(|r| r.event == "receive").count();
    assert_eq!(handled, 3, "each of the 3 other clients handled it exactly once");
    assert!(forwards.iter().any(|r| r.repeat), "their forwards to each other should be repeats");
}

#[tokio::test]
async fn a_chain_stops_after_three_hops() {
    // 0 -> 1 -> 2 -> 3 -> 4: each client knows only the next one.
    let mut net = Net::start(5).await;
    for i in 0..4 {
        net.link(i, &[i + 1]);
    }
    net.summary_from(0).await;

    for (i, hops) in [(1, 2), (2, 1), (3, 0)] {
        let got = next(&mut net.clients[i]).await.unwrap_or_else(|| panic!("client {i} got nothing"));
        assert_eq!(got.hops_left, hops, "client {i}");
    }
    assert!(next(&mut net.clients[4]).await.is_none(), "a 4th hop happened: the hop limit is 3");
}

#[tokio::test]
async fn a_disconnected_peer_is_skipped_and_the_rest_still_get_it() {
    let mut net = Net::start(4).await;
    net.link(0, &[1, 2, 3]);
    net.clients[2].node.disconnect(); // P5's fault switch: its listener goes silent
    net.summary_from(0).await;

    assert!(next(&mut net.clients[1]).await.is_some());
    assert!(next(&mut net.clients[3]).await.is_some());
    assert!(next(&mut net.clients[2]).await.is_none(), "a disconnected client got it");
    let silent = net.peer_log.rows().into_iter().any(|r| r.call == "Forward" && r.result == "SILENT");
    assert!(silent, "the send to the disconnected client should be logged as SILENT");
}

/// Contract, "Zone subscriptions and incident updates": the owner pushes a summary to its zone's
/// subscribers, and each receiver forwards it, so it also reaches subscribers the owner does not
/// know. Here nobody knows any peer from a zone Query: only subscriptions carry the message.
#[tokio::test]
async fn a_summary_reaches_zone_subscribers_and_the_subscribers_of_a_subscriber() {
    let mut net = Net::start(5).await;
    let zone = Zone { x: 1, y: 2 };
    let at = |i: usize| vec![(net.peer(i).client_id, net.peer(i).endpoint)];
    for i in 1..=3 {
        assert_eq!(net.clients[i].node.subscribe_to_zones(&[zone], &at(0)).await.len(), 1); // at the owner
    }
    assert_eq!(net.clients[4].node.subscribe_to_zones(&[zone], &at(1)).await.len(), 1); // only at client 1

    let m = net.summary_from(0).await;
    for i in 1..=3 {
        let got = next(&mut net.clients[i]).await.unwrap_or_else(|| panic!("subscriber {i} got nothing"));
        assert_eq!((got.message_id.as_str(), got.hops_left), (m.message_id.as_str(), 2)); // pushed: first hop
    }
    let via = next(&mut net.clients[4]).await.expect("the subscriber of a subscriber got nothing");
    assert_eq!((via.message_id, via.hops_left), (m.message_id.clone(), 1)); // forwarded by client 1
    let origin_row = net.diss_log.rows().into_iter().find(|r| r.event == "originate").unwrap();
    assert_eq!(origin_row.forwarded_to, 3); // every subscriber of the zone, not a fan-out pick
}

#[tokio::test]
async fn a_silent_subscriber_is_dropped_after_two_failed_pushes() {
    let net = Net::start(3).await;
    let zone = Zone { x: 1, y: 2 };
    let owner = vec![(net.peer(0).client_id, net.peer(0).endpoint)];
    for i in 1..=2 {
        net.clients[i].node.subscribe_to_zones(&[zone], &owner).await;
    }
    net.clients[2].node.disconnect(); // silent from now on
    let subs = || net.clients[0].node.zone_subscriptions().subscribers((1, 2));
    for _ in 0..2 {
        net.summary_from(0).await;
        tokio::time::sleep(Duration::from_millis(900)).await; // the push waits out the 500 ms contact timeout
    }
    assert_eq!(subs(), vec![10_001], "the silent subscriber should be dropped, the live one kept");
}

#[tokio::test]
async fn the_log_has_one_originate_row_and_a_receive_row_per_client() {
    let mut net = Net::start(3).await;
    net.link(0, &[1, 2]);
    net.link(1, &[2]);
    let m = net.summary_from(0).await;
    next(&mut net.clients[1]).await.unwrap();
    next(&mut net.clients[2]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let rows = net.diss_log.rows();
    let origin: Vec<_> = rows.iter().filter(|r| r.event == "originate").collect();
    assert_eq!(origin.len(), 1);
    assert_eq!((origin[0].client_id, origin[0].hops_left, origin[0].forwarded_to), (10_000, 2, 2));
    assert!(rows.iter().filter(|r| r.event == "receive").all(|r| r.message_id == m.message_id && r.result == "new"));
}
