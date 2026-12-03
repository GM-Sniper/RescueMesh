//! Seeded client faults applied to real clients on localhost (P5, Phase 2): the same seed gives
//! the same faults, and every applied fault is in the peer-call log.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::PeerSettings;
use common::pb;

use super::*;

const OWNER: u32 = 10001;
const ASKER: u32 = 10002;

/// Short ranges so the tests stay fast.
fn quick(seed: u64) -> SeededFaults {
    SeededFaults {
        seed,
        disconnect_ms: (300, 600),
        kill_ms: (300, 600),
        delay_ms: (400, 700),
    }
}

async fn start(id: u32, resolver: &Arc<StaticResolver>, log: &Arc<PeerLog>) -> Arc<PeerNode> {
    let settings = PeerSettings {
        contact_timeout_ms: 300,
        reply_memory_ms: 120_000,
        max_failed_pushes: 2,
    };
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node = PeerNode::start(
        PeerConfig::from_settings(id, listen, &settings),
        Arc::new(StandInHandler),
        resolver.clone(),
        log.clone(),
    )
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
        duration_ms: 10_000,
        ..Default::default()
    }
}

fn fault_rows(log: &PeerLog) -> Vec<PeerLogRow> {
    log.rows().into_iter().filter(|r| r.direction == "fault").collect()
}

#[tokio::test]
async fn the_same_seed_gives_the_same_faults_on_two_runs() {
    // Two separate "runs" with the same seed apply the same durations to the same clients.
    let mut runs = Vec::new();
    for _ in 0..2 {
        let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
        let a = start(OWNER, &resolver, &log).await;
        let plan = quick(42);
        let d1 = a.disconnect_seeded(&plan, 1);
        a.reconnect();
        let d2 = a.delay_seeded(&plan, 1);
        a.set_delay(Duration::ZERO);
        runs.push((d1, d2, fault_rows(&log)));
    }
    assert_eq!(runs[0].0, runs[1].0);
    assert_eq!(runs[0].1, runs[1].1);
    assert_eq!(runs[0].2, runs[1].2, "the fault rows are identical too");
}

#[tokio::test]
async fn a_seeded_disconnect_lasts_its_drawn_time_and_is_logged() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, &resolver, &log).await;
    let asker = start(ASKER, &resolver, &log).await;
    let plan = quick(7);

    let started = Instant::now();
    let d = owner.disconnect_seeded(&plan, 1);
    assert_eq!(d, plan.duration(FaultKind::Disconnect, OWNER, 1));
    let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("d1")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");

    owner.faults().wait_while_disconnected().await;
    let waited = started.elapsed();
    assert!(waited >= d && waited < d + Duration::from_millis(300), "waited {waited:?} for {d:?}");

    let rows = fault_rows(&log);
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!((r.client_id, r.call, r.result.as_str(), r.attempt), (OWNER, "DISCONNECT", "APPLIED", 1));
    assert_eq!(r.message_id, "seed7-disconnect-1");
    assert_eq!(r.latency_us, d.as_micros() as u64);
}

#[tokio::test]
async fn a_seeded_kill_comes_back_by_itself() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, &resolver, &log).await;
    let plan = quick(9);

    let d = owner.kill_seeded(&plan, 1).await;
    assert!(!owner.is_running().await, "dead right after the kill");
    tokio::time::sleep(d + Duration::from_millis(200)).await;
    assert!(owner.is_running().await, "rejoined after {d:?}");
    assert!(!owner.faults().is_disconnected());
    assert_eq!(fault_rows(&log)[0].call, "KILL");
}

#[tokio::test]
async fn a_seeded_delay_slows_every_answer_until_it_is_cleared() {
    let (resolver, log) = (Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()));
    let owner = start(OWNER, &resolver, &log).await;
    let asker = start(ASKER, &resolver, &log).await;
    let plan = quick(3);

    let d = owner.delay_seeded(&plan, 1);
    assert_eq!(owner.faults().delay(), d);
    // The drawn delay (400-700 ms) is longer than the 300 ms contact timeout: silence.
    let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("w1")).await;
    assert!(matches!(out, ResourceOutcome::Silent), "{out:?}");

    owner.set_delay(Duration::ZERO);
    let out = asker.caller().request_resource(owner.endpoint(), OWNER, ask("w2")).await;
    assert!(matches!(out, ResourceOutcome::RefusedUnknown), "back to normal: {out:?}");
}
