//! Getting a resource from another client (P1, Phase 2): candidate order.
//!
//! 1. `find_candidates`: ask the directory who offers the resource type (a Query, all three
//!    nodes, first answer), and rank the offers.
//! 2. `try_candidates`: ask the owners directly, peer to peer, one at a time, best first, and act
//!    on each answer:
//!
//! | Owner's answer | What happens |
//! |---|---|
//! | Granted | subscribe to that owner for this resource (so it can push EXPIRED / REVOKED), then done: the lease is returned |
//! | Busy | next candidate (how long it is busy is kept, so the caller can try again later) |
//! | Unknown resource | next candidate (the directory's offer was out of date) |
//! | Silent (contact timeout) | ReportSuspect and a NEED_RESOURCE note to that owner, both in the background; its other offers are skipped; next candidate |
//! | This client is disconnected | stop: nothing can be sent (offline work is P3's local log) |
//! | Failed (the call itself was rejected) | next candidate |
//!
//! One at a time, so the client never ends up holding leases it does not need. The worst case
//! is one contact timeout (1 s) per silent owner; ranking suspects last keeps that rare.
//!
//! Ranking (until meeting point 3.1 decides whether the cloud's planner ranks owners instead):
//! offers marked available first (the flag is only a hint from the owner's last registration,
//! meeting point 4.16), then owners nobody reported silent, then the nearest offer to the
//! incident (grid distance). Finding and trying are separate, so a ranked list from somewhere
//! else (the planner) can be tried the same way.
//!
//! Phase 2 fixes (docs/phase2-fixes-after-run.md):
//! - Fix 4: an owner that did not answer THIS client in the last `SILENT_FOR` (10 s) counts as
//!   suspected here too, so it is tried last, even before the directory has the report (and
//!   whatever the directory says: a suspect mark there is only cleared by a new registration).
//! - Fix 5: among offers equal on the three rules above, the order is a seeded shuffle (the
//!   client, the incident and the resource type), not the lowest client_id. Before, every
//!   client tried the same owner first (a "thundering herd"): it refused nearly everyone while
//!   equally good owners sat idle. The same seed gives the same order, so a run is repeatable.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use common::ClientId;
use common::conversions::zone_from_pb;
use common::domain::Zone;
use common::pb;
use uuid::Uuid;

use crate::peer::{CallResult, PeerCaller, ResourceOutcome, new_message_id};
use crate::presence::{Presence, PresenceError};

/// What the client needs.
#[derive(Debug, Clone)]
pub struct Need {
    pub resource_type: pb::ResourceType,
    pub quantity: u32,
    /// 1..10, the incident's severity scale; the owner grants the most urgent request.
    pub urgency: u32,
    /// How long the client wants the resource.
    pub duration_ms: u64,
    /// Where the incident is: nearer offers are tried first.
    pub zone: Zone,
    pub incident_id: Option<u64>,
}

/// One offer to try.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub owner: ClientId,
    /// The owner's peer listener, from its registration.
    pub endpoint: String,
    pub offer: pb::Offer,
    /// Someone reported the owner silent (its registration's suspect label).
    pub suspect: bool,
    /// Grid distance from the offer's zone to the incident.
    pub distance: u32,
    /// The owner's registration epoch in the Query: a suspect report names it (D-04).
    pub epoch: u64,
}

/// What one owner answered.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    Granted,
    Busy { busy_for_ms: u64 },
    UnknownResource,
    Silent,
    Failed(String),
}

/// One owner tried.
#[derive(Debug, Clone, PartialEq)]
pub struct Attempt {
    pub owner: ClientId,
    pub resource_id: u64,
    pub answer: Answer,
}

/// How getting a resource ended. Every variant lists the owners tried, in order.
#[derive(Debug, Clone)]
pub enum Acquired {
    Granted {
        candidate: Candidate,
        lease: pb::Lease,
        /// The owner accepted our Subscribe for this resource, so it will push RENEWED /
        /// EXPIRED / REVOKED updates. false = it did not answer (the lease logic should not
        /// count on updates and rely on its own lease timer).
        subscribed: bool,
        tried: Vec<Attempt>,
    },
    /// Every candidate refused or was silent (or there were none).
    NoneAvailable { tried: Vec<Attempt> },
    /// This client is disconnected: nothing more could be sent.
    Offline { tried: Vec<Attempt> },
    /// The directory could not be asked (no node answered, or it refused the query).
    NoDirectory(String),
}

/// Finds and ranks the candidates for `need`, then tries them (see the module comment).
pub async fn acquire(presence: &Arc<Presence>, caller: &PeerCaller, need: &Need) -> Acquired {
    acquire_preferred(presence, caller, need, None).await
}

/// `acquire`, but the `preferred` (owner, resource_id), the one the cloud's plan recommends, is
/// asked first. On refusal or silence the other offers follow in the usual order. A preferred
/// offer the directory no longer lists (or this client's own) is ignored.
pub async fn acquire_preferred(
    presence: &Arc<Presence>,
    caller: &PeerCaller,
    need: &Need,
    preferred: Option<(ClientId, u64)>,
) -> Acquired {
    match find_candidates(presence, need).await {
        Ok(mut candidates) => {
            if let Some((owner, resource_id)) = preferred {
                // Fix 4: an owner that just stayed silent for this client is not asked first.
                if !presence.recently_silent(owner) {
                    prefer(&mut candidates, owner, resource_id);
                }
            }
            try_candidates(presence, caller, need, &candidates).await
        }
        Err(PresenceError::Disconnected) => Acquired::Offline { tried: Vec::new() },
        Err(e) => Acquired::NoDirectory(e.to_string()),
    }
}

/// Every offer of `need.resource_type` with enough units, from other clients, ranked.
pub async fn find_candidates(presence: &Presence, need: &Need) -> Result<Vec<Candidate>, PresenceError> {
    let query = pb::QueryRequest { capability: need.resource_type as i32, ..Default::default() };
    let found = presence.query(query).await?;
    let me = presence.client_id();
    let mut candidates = Vec::new();
    for reg in found.registrations.into_iter().filter(|r| r.client_id != me) {
        for offer in &reg.offers {
            if offer.resource_type != need.resource_type as i32 || offer.quantity < need.quantity {
                continue;
            }
            // An offer without a valid zone is tried last among equals.
            let distance = offer
                .location
                .and_then(|z| zone_from_pb(z).ok())
                .map_or(u32::MAX, |z| z.distance(&need.zone));
            candidates.push(Candidate {
                owner: reg.client_id,
                endpoint: reg.endpoint.clone(),
                offer: offer.clone(),
                suspect: reg.suspect.is_some() || presence.recently_silent(reg.client_id), // fix 4
                distance,
                epoch: reg.epoch,
            });
        }
    }
    // Fix 5: the seed makes the shuffle differ per client and incident, and repeat per run.
    let seed = (u64::from(me) << 32) ^ need.incident_id.unwrap_or_else(next_call) ^ ((need.resource_type as u64) << 56);
    rank_spread(&mut candidates, seed);
    Ok(candidates)
}

/// A per-process count, the seed of a search with no incident (`--flow direct`).
fn next_call() -> u64 {
    static CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Fix 5: available first, then not suspected, then nearest; ties in a seeded shuffled order.
pub fn rank_spread(candidates: &mut [Candidate], seed: u64) {
    candidates.sort_by_key(|c| (!c.offer.available, c.suspect, c.distance, mix(seed, c.owner, c.offer.resource_id)));
}

/// A well-mixed 64-bit value of (seed, owner, resource) (SplitMix64's finalizer): the shuffle key.
fn mix(seed: u64, owner: ClientId, resource_id: u64) -> u64 {
    let mut z = seed ^ (u64::from(owner)).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ resource_id.rotate_left(17);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Available first, then not suspected, then nearest, then client_id and resource_id (a fixed
/// order, for a list from elsewhere and the tests; the search itself uses `rank_spread`).
pub fn rank(candidates: &mut [Candidate]) {
    candidates.sort_by_key(|c| (!c.offer.available, c.suspect, c.distance, c.owner, c.offer.resource_id));
}

/// Moves the offer `resource_id` of `owner` to the front; the others keep their order.
fn prefer(candidates: &mut [Candidate], owner: ClientId, resource_id: u64) {
    if let Some(i) = candidates.iter().position(|c| c.owner == owner && c.offer.resource_id == resource_id) {
        candidates[..=i].rotate_right(1);
    }
}

/// Asks the candidates one at a time, in the given order, until one grants.
pub async fn try_candidates(presence: &Arc<Presence>, caller: &PeerCaller, need: &Need, candidates: &[Candidate]) -> Acquired {
    let mut tried = Vec::new();
    // Silence is about the owner (its machine is unreachable), not one resource: once an owner
    // was silent, its other offers are skipped, so it costs one timeout, one report and one
    // note. Busy or unknown is about one resource only, so those owners' other offers are tried.
    let mut silent_owners: HashSet<ClientId> = HashSet::new();
    for c in candidates {
        if silent_owners.contains(&c.owner) {
            continue;
        }
        let request = pb::ResourceRequest {
            message_id: new_message_id(),
            from: presence.client_id(),
            resource_id: c.offer.resource_id,
            quantity: need.quantity,
            urgency: need.urgency,
            duration_ms: need.duration_ms,
            created_at_ms: now_ms(),
            incident_id: need.incident_id,
        };
        let answer = match caller.request_resource(&c.endpoint, c.owner, request).await {
            ResourceOutcome::Granted(lease) => {
                tried.push(Attempt { owner: c.owner, resource_id: c.offer.resource_id, answer: Answer::Granted });
                // Granting does not subscribe the borrower (P5's transport), and without a
                // subscription the owner cannot tell us about EXPIRED / REVOKED: subscribe now,
                // from the moment the lease starts, so no update is missed. The owner has just
                // answered, so this normally takes milliseconds (at most the contact timeout).
                let subscribe = pb::SubscribeRequest {
                    message_id: new_message_id(),
                    resource_id: c.offer.resource_id,
                    from: presence.client_id(),
                };
                let subscribed = matches!(caller.subscribe(&c.endpoint, c.owner, subscribe).await, CallResult::Replied(_));
                return Acquired::Granted { candidate: c.clone(), lease, subscribed, tried };
            }
            ResourceOutcome::Disconnected => return Acquired::Offline { tried },
            ResourceOutcome::RefusedBusy { busy_for_ms } => Answer::Busy { busy_for_ms },
            ResourceOutcome::RefusedUnknown => Answer::UnknownResource,
            ResourceOutcome::Failed(status) => Answer::Failed(format!("{:?}: {}", status.code(), status.message())),
            ResourceOutcome::Silent => {
                // The Contract's rule: report it and leave it a note right away, then move on.
                // Note: this may be revisited. The owner is told about the need even if another
                // owner grants a moment later; the note expires after 2 minutes, and the owner
                // decides what (if anything) to do with it.
                presence.report_suspect(c.owner, c.epoch);
                presence.leave_note(pb::Note {
                    note_id: Uuid::new_v4().to_string(),
                    to: c.owner,
                    from: presence.client_id(),
                    kind: pb::NoteKind::NeedResource as i32,
                    resource_id: c.offer.resource_id,
                    lease_id: String::new(),
                    urgency: need.urgency,
                    created_at_ms: 0, // set by the node
                    expires_at_ms: 0, // set by the node
                    ..Default::default()
                });
                silent_owners.insert(c.owner);
                Answer::Silent
            }
        };
        tried.push(Attempt { owner: c.owner, resource_id: c.offer.resource_id, answer });
    }
    Acquired::NoneAvailable { tried }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use super::*;
    use crate::peer::{PeerConfig, PeerHandler, PeerLog, PeerNode, StaticResolver};
    use crate::presence::StandInNoteHandler;
    use crate::presence::tests::{FakeState, Mode, start_with};

    const ME: ClientId = 10_001; // the requester (the fake directory's client identity)

    /// How a test owner answers RequestResource.
    #[derive(Clone, Copy)]
    pub(crate) enum Reply {
        Grant,
        Busy,
        Unknown,
    }

    struct Owner(Reply);

    #[tonic::async_trait]
    impl PeerHandler for Owner {
        async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply {
            let status = match self.0 {
                Reply::Grant => pb::ResourceStatus::Granted,
                Reply::Busy => pb::ResourceStatus::RefusedBusy,
                Reply::Unknown => pb::ResourceStatus::RefusedUnknown,
            };
            let lease = matches!(self.0, Reply::Grant).then(|| pb::Lease {
                lease_id: format!("lease-{}", req.resource_id),
                resource_id: req.resource_id,
                version: 1,
                duration_ms: req.duration_ms,
            });
            let busy_for_ms = if matches!(self.0, Reply::Busy) { 5_000 } else { 0 };
            pb::ResourceReply { status: status as i32, lease, busy_for_ms }
        }
        async fn renew(&self, _: pb::RenewRequest) -> pb::RenewReply {
            pb::RenewReply::default()
        }
        async fn release(&self, _: pb::ReleaseRequest) -> pb::ReleaseReply {
            pb::ReleaseReply::default()
        }
        async fn on_update(&self, _: pb::Update) {}
        async fn forward(&self, _: pb::ForwardMessage) {}
    }

    /// A peer on localhost with a short contact timeout.
    pub(crate) async fn peer(id: ClientId, reply: Reply) -> Arc<PeerNode> {
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut cfg = PeerConfig::new(id, listen);
        cfg.contact_timeout = Duration::from_millis(200);
        PeerNode::start(cfg, Arc::new(Owner(reply)), Arc::new(StaticResolver::new()), Arc::new(PeerLog::in_memory()))
            .await
            .unwrap()
    }

    pub(crate) fn offer(owner: ClientId, resource_id: u64, t: pb::ResourceType, available: bool, x: u32, y: u32) -> pb::Offer {
        pb::Offer {
            resource_id,
            owner,
            resource_type: t as i32,
            quantity: 1,
            available,
            location: Some(pb::Zone { x, y }),
            lease_ms: 10_000,
        }
    }

    pub(crate) fn registration(owner: ClientId, endpoint: &str, offers: Vec<pb::Offer>, suspect: bool) -> pb::Registration {
        pb::Registration {
            client_id: owner,
            endpoint: endpoint.into(),
            offers,
            expires_at_ms: u64::MAX,
            epoch: owner as u64 * 10, // each owner's registration, as the Query shows it
            suspect: suspect.then(|| pb::Suspect { reporter: 10_099, ..Default::default() }),
            ..Default::default()
        }
    }

    fn need() -> Need {
        Need {
            resource_type: pb::ResourceType::Ambulance,
            quantity: 1,
            urgency: 8,
            duration_ms: 30_000,
            zone: Zone::new(2, 2),
            incident_id: Some(42),
        }
    }

    /// A fake directory listing `regs`, a Presence over it, and the requester's peer side,
    /// sharing one fault switch (a disconnect cuts both, as in a real client).
    pub(crate) async fn requester(regs: Vec<pb::Registration>) -> (Arc<Presence>, Arc<PeerNode>, Arc<FakeState>) {
        let me = peer(ME, Reply::Unknown).await;
        let dir = Arc::new(FakeState::new(Mode::Ok).registrations(regs));
        let presence = start_with(&[dir.clone()], Arc::new(StandInNoteHandler), me.faults().clone()).await;
        (presence, me, dir)
    }

    fn answers(tried: &[Attempt]) -> Vec<(ClientId, Answer)> {
        tried.iter().map(|a| (a.owner, a.answer.clone())).collect()
    }

    #[test]
    fn ranking_is_available_then_healthy_then_near_then_by_id() {
        let c = |owner: ClientId, available, suspect, distance| Candidate {
            owner,
            endpoint: String::new(),
            offer: offer(owner, owner as u64, pb::ResourceType::Ambulance, available, 0, 0),
            suspect,
            distance,
            epoch: 1,
        };
        let mut list = vec![
            c(10_006, false, false, 0), // not available: last, however near
            c(10_005, true, true, 0),   // suspect: after every healthy one
            c(10_004, true, false, 3),
            c(10_003, true, false, 1),
            c(10_002, true, false, 1), // same distance as 10_003: lower id first
        ];
        rank(&mut list);
        let order: Vec<ClientId> = list.iter().map(|c| c.owner).collect();
        assert_eq!(order, vec![10_002, 10_003, 10_004, 10_005, 10_006]);
    }

    /// Fix 5: the search keeps the three rules, but equal offers are shuffled per seed, so
    /// different clients start at different owners; the same seed gives the same order.
    #[test]
    fn equal_offers_are_spread_over_owners_and_the_rules_still_hold() {
        let c = |owner: ClientId, available, suspect, distance| Candidate {
            owner,
            endpoint: String::new(),
            offer: offer(owner, owner as u64, pb::ResourceType::Ambulance, available, 0, 0),
            suspect,
            distance,
            epoch: 1,
        };
        let list = || {
            let mut v: Vec<Candidate> = (0..20).map(|i| c(20_000 + i, true, false, 1)).collect();
            v.push(c(10_001, true, false, 0)); // nearest: always first
            v.push(c(10_002, true, true, 0)); // suspect: after every healthy one
            v.push(c(10_003, false, false, 0)); // not available: last
            v
        };
        let mut firsts_after_nearest = std::collections::HashSet::new();
        for seed in 0..50u64 {
            let mut v = list();
            rank_spread(&mut v, seed);
            let order: Vec<ClientId> = v.iter().map(|c| c.owner).collect();
            assert_eq!(order[0], 10_001);
            assert_eq!(&order[21..], &[10_002, 10_003]);
            firsts_after_nearest.insert(order[1]);
            let mut again = list();
            rank_spread(&mut again, seed);
            assert_eq!(again, v, "same seed, same order");
        }
        assert!(firsts_after_nearest.len() >= 10, "the tie is spread: {} different owners asked first", firsts_after_nearest.len());
    }

    #[tokio::test]
    async fn the_preferred_offer_is_asked_first_and_the_usual_order_follows_if_it_refuses() {
        let near = peer(10_002, Reply::Grant).await;
        let far = peer(10_003, Reply::Grant).await;
        let busy = peer(10_004, Reply::Busy).await;
        let amb = pb::ResourceType::Ambulance;
        let (presence, me, _) = requester(vec![
            registration(10_002, near.endpoint(), vec![offer(10_002, 21, amb, true, 2, 2)], false),
            registration(10_003, far.endpoint(), vec![offer(10_003, 31, amb, true, 4, 4)], false),
            registration(10_004, busy.endpoint(), vec![offer(10_004, 41, amb, true, 4, 4)], false),
        ])
        .await;
        let asked = |a: Acquired| match a {
            Acquired::Granted { tried, .. } => tried.iter().map(|t| t.owner).collect::<Vec<_>>(),
            other => panic!("expected a grant, got {other:?}"),
        };
        let first = acquire_preferred(&presence, me.caller(), &need(), Some((10_003, 31))).await;
        assert_eq!(asked(first), vec![10_003], "recommended, although farther");
        let fallback = acquire_preferred(&presence, me.caller(), &need(), Some((10_004, 41))).await;
        assert_eq!(asked(fallback), vec![10_004, 10_002], "busy: then the nearest");
        let gone = acquire_preferred(&presence, me.caller(), &need(), Some((10_009, 91))).await;
        assert_eq!(asked(gone), vec![10_002], "not listed: the usual order");
    }

    #[tokio::test]
    async fn candidates_are_other_clients_offers_of_that_type_with_enough_units() {
        let (presence, _me, _) = requester(vec![
            registration(ME, "x:1", vec![offer(ME, 11, pb::ResourceType::Ambulance, true, 2, 2)], false), // mine
            registration(10_002, "x:2", vec![offer(10_002, 21, pb::ResourceType::FireTruck, true, 2, 2)], false), // other type
            registration(10_003, "x:3", vec![offer(10_003, 31, pb::ResourceType::Ambulance, true, 2, 2)], false),
            registration(10_004, "x:4", vec![offer(10_004, 41, pb::ResourceType::Ambulance, true, 4, 4)], false),
        ])
        .await;
        let found = find_candidates(&presence, &need()).await.unwrap();
        let got: Vec<(ClientId, u64, u32)> = found.iter().map(|c| (c.owner, c.offer.resource_id, c.distance)).collect();
        assert_eq!(got, vec![(10_003, 31, 0), (10_004, 41, 4)], "nearest first; not mine, not fire trucks");

        let mut two = need();
        two.quantity = 2;
        assert!(find_candidates(&presence, &two).await.unwrap().is_empty(), "nobody has 2 units");
    }

    #[tokio::test]
    async fn busy_and_unknown_owners_are_skipped_until_one_grants() {
        let busy = peer(10_002, Reply::Busy).await;
        let unknown = peer(10_003, Reply::Unknown).await;
        let grants = peer(10_004, Reply::Grant).await;
        let (presence, me, _) = requester(vec![
            registration(10_002, busy.endpoint(), vec![offer(10_002, 21, pb::ResourceType::Ambulance, true, 2, 2)], false),
            registration(10_003, unknown.endpoint(), vec![offer(10_003, 31, pb::ResourceType::Ambulance, true, 2, 3)], false),
            registration(10_004, grants.endpoint(), vec![offer(10_004, 41, pb::ResourceType::Ambulance, true, 4, 4)], false),
        ])
        .await;
        let Acquired::Granted { candidate, lease, subscribed, tried } = acquire(&presence, me.caller(), &need()).await else {
            panic!("expected a grant");
        };
        assert_eq!((candidate.owner, lease.resource_id, lease.lease_id.as_str()), (10_004, 41, "lease-41"));
        assert_eq!(
            answers(&tried),
            vec![(10_002, Answer::Busy { busy_for_ms: 5_000 }), (10_003, Answer::UnknownResource), (10_004, Answer::Granted)]
        );
        // Subscribed at the grant: the owner will push this lease's updates to us.
        assert!(subscribed);
        assert_eq!(grants.subscriptions().subscribers(41), vec![ME]);
    }

    #[tokio::test]
    async fn a_silent_owner_costs_one_timeout_but_a_busy_owner_s_other_offer_is_tried() {
        // 10002 (silent) and 10003 (busy) each list two ambulances; 10004 grants. The silent
        // owner's second offer is skipped; the busy owner's second offer is still asked.
        let silent = peer(10_002, Reply::Grant).await;
        silent.disconnect();
        let busy = peer(10_003, Reply::Busy).await;
        let grants = peer(10_004, Reply::Grant).await;
        let amb = pb::ResourceType::Ambulance;
        let (presence, me, dir) = requester(vec![
            registration(10_002, silent.endpoint(), vec![offer(10_002, 21, amb, true, 2, 2), offer(10_002, 22, amb, true, 2, 2)], false),
            registration(10_003, busy.endpoint(), vec![offer(10_003, 31, amb, true, 2, 3), offer(10_003, 32, amb, true, 2, 3)], false),
            registration(10_004, grants.endpoint(), vec![offer(10_004, 41, amb, true, 4, 4)], false),
        ])
        .await;
        let started = std::time::Instant::now();
        let Acquired::Granted { tried, .. } = acquire(&presence, me.caller(), &need()).await else {
            panic!("expected a grant");
        };
        let calls: Vec<(ClientId, u64)> = tried.iter().map(|a| (a.owner, a.resource_id)).collect();
        assert_eq!(calls, vec![(10_002, 21), (10_003, 31), (10_003, 32), (10_004, 41)], "#22 skipped, #32 still tried");
        assert!(started.elapsed() < Duration::from_millis(400), "one 200 ms timeout, not two: {:?}", started.elapsed());
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(dir.suspects.lock().unwrap().len(), 1, "one report");
        assert_eq!(dir.left_notes.lock().unwrap().len(), 1, "one note");
    }

    #[tokio::test]
    async fn a_silent_owner_is_reported_left_a_note_and_skipped() {
        let silent = peer(10_002, Reply::Grant).await;
        silent.disconnect(); // its cable is pulled: it would grant, but it is not heard
        let grants = peer(10_003, Reply::Grant).await;
        let (presence, me, dir) = requester(vec![
            registration(10_002, silent.endpoint(), vec![offer(10_002, 21, pb::ResourceType::Ambulance, true, 2, 2)], false),
            registration(10_003, grants.endpoint(), vec![offer(10_003, 31, pb::ResourceType::Ambulance, true, 4, 4)], false),
        ])
        .await;
        let Acquired::Granted { candidate, tried, .. } = acquire(&presence, me.caller(), &need()).await else {
            panic!("expected a grant");
        };
        assert_eq!(candidate.owner, 10_003);
        assert_eq!(answers(&tried), vec![(10_002, Answer::Silent), (10_003, Answer::Granted)]);

        tokio::time::sleep(Duration::from_millis(150)).await; // both are sent in the background
        let reports = dir.suspects.lock().unwrap().clone();
        assert_eq!(reports.len(), 1);
        assert_eq!((reports[0].reporter, reports[0].target), (ME, 10_002));
        assert_eq!(reports[0].epoch, 100_020, "names the registration seen in the Query (D-04)");
        let notes = dir.left_notes.lock().unwrap().clone();
        assert_eq!(notes.len(), 1);
        let note = notes[0].note.clone().unwrap();
        assert_eq!((note.to, note.from, note.resource_id, note.urgency), (10_002, ME, 21, 8));
        assert_eq!(note.kind, pb::NoteKind::NeedResource as i32);
    }

    #[tokio::test]
    async fn when_nobody_grants_every_attempt_is_listed() {
        let busy = peer(10_002, Reply::Busy).await;
        let (presence, me, _) = requester(vec![registration(
            10_002,
            busy.endpoint(),
            vec![offer(10_002, 21, pb::ResourceType::Ambulance, true, 2, 2)],
            false,
        )])
        .await;
        let Acquired::NoneAvailable { tried } = acquire(&presence, me.caller(), &need()).await else {
            panic!("expected none available");
        };
        assert_eq!(answers(&tried), vec![(10_002, Answer::Busy { busy_for_ms: 5_000 })]);

        let (empty, me2, _) = requester(vec![]).await;
        assert!(matches!(acquire(&empty, me2.caller(), &need()).await, Acquired::NoneAvailable { tried } if tried.is_empty()));
    }

    #[tokio::test]
    async fn a_disconnected_requester_sends_nothing() {
        let grants = peer(10_002, Reply::Grant).await;
        let (presence, me, dir) = requester(vec![registration(
            10_002,
            grants.endpoint(),
            vec![offer(10_002, 21, pb::ResourceType::Ambulance, true, 2, 2)],
            false,
        )])
        .await;
        let candidates = find_candidates(&presence, &need()).await.unwrap();
        me.disconnect();
        assert!(matches!(acquire(&presence, me.caller(), &need()).await, Acquired::Offline { tried } if tried.is_empty()));
        assert!(matches!(
            try_candidates(&presence, me.caller(), &need(), &candidates).await,
            Acquired::Offline { tried } if tried.is_empty()
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(dir.suspects.lock().unwrap().is_empty() && dir.left_notes.lock().unwrap().is_empty());
    }
}
