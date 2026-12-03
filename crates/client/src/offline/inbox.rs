//! What a note means to this client (P3, Phase 2). Delivery is P1's (`presence.rs`): the
//! Register reply's notes go, one at a time and oldest first, to the `NoteHandler`, which is
//! [`super::Offline`] calling [`Inbox::handle`], before the client goes back to normal work
//! (Contract: "must handle them before doing anything else"). P1 acks a note after it returns.
//!
//! | Note | What happens |
//! |---|---|
//! | RETURN_RESOURCE from the lease's owner | the lease copy is dropped, so the client stops using the resource |
//! | RETURN_RESOURCE for a lease no longer held | nothing to do (it ended or was given back already) |
//! | RETURN_RESOURCE from anyone else | ignored: only the owner can take its resource back |
//! | NEED_RESOURCE for a resource this client still owns | passed to the owner logic (P2) as an incoming request |
//! | NEED_RESOURCE for a resource it no longer owns | no longer relevant: dropped |
//! | PENDING_UPDATE newer than any from the same sender about the same incident | passed on to dissemination, as if it had arrived by Forward |
//! | PENDING_UPDATE not newer than one already passed on (same sender, same incident) | obsolete: dropped |
//!
//! PENDING_UPDATE times are compared only between updates from the same `update.origin`: each
//! origin stamps `created_at_ms` on its own clock, so two origins' times are never compared (#80).
//!
//! Notes are about the current state, not history: handling one never replays old actions.
//! P1's delivery already filters out the copies from the three nodes, but a note can still,
//! rarely, come twice (for example from a node that missed the ack), so handling must be safe to
//! repeat: the inbox remembers handled note_ids for the note lifetime and handles each one once.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use common::pb;

use super::held::HeldLeases;

/// The lease a NEED_RESOURCE note asks for: the Contract's default lease length. The owner still
/// caps it at its offer's `lease_ms`.
const DEFAULT_LEASE_MS: u64 = 10_000;

// FLAG(P2 Laila): your owner logic implements this so a NEED_RESOURCE note reaches it.
/// The owner side, as the inbox needs it.
#[tonic::async_trait]
pub trait OwnerInbox: Send + Sync + 'static {
    /// Does this client still own (offer) this resource?
    fn owns(&self, resource_id: u64) -> bool;

    // FLAG(P2 Laila, P5 Ziad): this request has no open call waiting for a reply: the requester
    // left the note while this owner was offline and moved on. If the owner grants it, the grant
    // has to reach the requester another way (for example an AVAILABLE push, or the requester's
    // next direct request). Decide which, and P3 will adapt the note handling if needed.
    /// A NEED_RESOURCE note, turned into a request that arrives now. Treat it like a
    /// RequestResource (it goes through the same decision window).
    async fn incoming_request(&self, req: pb::ResourceRequest);
}

// FLAG(P1 Ramy, P6 Habiba): connect this with `Offline::set_update_sink(diss.clone())`; the
// client's `Dissemination` already implements it (`handle_forward`).
/// Where a PENDING_UPDATE note's update goes: dissemination, as if it had arrived by Forward.
#[tonic::async_trait]
pub trait UpdateSink: Send + Sync + 'static {
    async fn deliver(&self, update: pb::ForwardMessage);
}

#[tonic::async_trait]
impl UpdateSink for crate::dissemination::Dissemination {
    async fn deliver(&self, update: pb::ForwardMessage) {
        self.handle_forward(update).await;
    }
}

/// Stand-in until P2's owner logic lands (and for clients that own nothing): owns nothing.
pub struct NoOwner;

#[tonic::async_trait]
impl OwnerInbox for NoOwner {
    fn owns(&self, _resource_id: u64) -> bool {
        false
    }

    async fn incoming_request(&self, _req: pb::ResourceRequest) {}
}

/// What happened to one note.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoteOutcome {
    /// RETURN_RESOURCE: the lease copy was dropped; the client stopped using the resource.
    LeaseDropped { lease_id: String },
    /// RETURN_RESOURCE for a lease this client does not hold (any more).
    LeaseAlreadyGone { lease_id: String },
    /// RETURN_RESOURCE from a client that is not the lease's owner: ignored.
    NotFromOwner { lease_id: String, owner: u32 },
    /// NEED_RESOURCE passed to the owner logic as an incoming request.
    PassedToOwner { resource_id: u64 },
    /// NEED_RESOURCE for a resource this client does not own (any more): no longer relevant.
    NotMine { resource_id: u64 },
    /// PENDING_UPDATE: newer than any from this origin about this incident, passed on.
    UpdatePassedOn { incident_id: u64, origin: u32 },
    /// PENDING_UPDATE: not newer than one from this origin already passed on: obsolete, dropped.
    UpdateSuperseded { incident_id: u64, origin: u32 },
    /// The same note_id was handled before (delivered again, e.g. by a node that missed the ack).
    AlreadyHandled,
    /// Addressed to another client, or of an unknown kind: ignored.
    Ignored(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandledNote {
    pub note_id: String,
    pub from: u32,
    pub kind: i32,
    pub outcome: NoteOutcome,
}

pub struct Inbox {
    me: u32,
    held: Arc<HeldLeases>,
    owner: Arc<dyn OwnerInbox>,
    /// note_id -> when it was handled. Kept for `seen_memory`, then forgotten.
    seen: Mutex<HashMap<String, Instant>>,
    seen_memory: Duration,
    /// (incident_id, origin) -> the newest update's `created_at_ms` passed on, and when. Kept
    /// for `seen_memory` (the note lifetime: an older note cannot arrive after that).
    newest_update: Mutex<HashMap<(u64, u32), (u64, Instant)>>,
    updates: OnceLock<Arc<dyn UpdateSink>>,
}

impl Inbox {
    pub fn new(me: u32, held: Arc<HeldLeases>, owner: Arc<dyn OwnerInbox>, seen_memory: Duration) -> Self {
        Inbox {
            me,
            held,
            owner,
            seen: Mutex::new(HashMap::new()),
            seen_memory,
            newest_update: Mutex::new(HashMap::new()),
            updates: OnceLock::new(),
        }
    }

    /// Where PENDING_UPDATE notes go. Only the first call counts.
    pub fn set_update_sink(&self, sink: Arc<dyn UpdateSink>) {
        let _ = self.updates.set(sink);
    }

    /// Handles one note. A note_id handled before (within `seen_memory`) is not handled again.
    pub async fn handle(&self, note: pb::Note) -> HandledNote {
        let now = Instant::now();
        let first = {
            // The lock is never held across an await.
            let mut seen = self.seen.lock().unwrap();
            seen.retain(|_, at| now.duration_since(*at) < self.seen_memory);
            note.to != self.me || seen.insert(note.note_id.clone(), now).is_none()
        };
        let outcome = if first { self.handle_one(&note).await } else { NoteOutcome::AlreadyHandled };
        eprintln!(
            "[offline] client {}: note {} from {} ({}): {:?}",
            self.me,
            note.note_id,
            note.from,
            kind_name(note.kind),
            outcome
        );
        HandledNote { note_id: note.note_id, from: note.from, kind: note.kind, outcome }
    }

    async fn handle_one(&self, note: &pb::Note) -> NoteOutcome {
        if note.to != self.me {
            return NoteOutcome::Ignored(format!("addressed to client {}", note.to));
        }
        match pb::NoteKind::try_from(note.kind) {
            Ok(pb::NoteKind::ReturnResource) => match self.held.get(&note.lease_id) {
                None => NoteOutcome::LeaseAlreadyGone { lease_id: note.lease_id.clone() },
                Some(copy) if copy.owner != note.from => {
                    NoteOutcome::NotFromOwner { lease_id: note.lease_id.clone(), owner: copy.owner }
                }
                Some(_) => {
                    self.held.drop_lease(&note.lease_id);
                    NoteOutcome::LeaseDropped { lease_id: note.lease_id.clone() }
                }
            },
            Ok(pb::NoteKind::NeedResource) => {
                if !self.owner.owns(note.resource_id) {
                    return NoteOutcome::NotMine { resource_id: note.resource_id };
                }
                self.owner.incoming_request(request_from(note)).await;
                NoteOutcome::PassedToOwner { resource_id: note.resource_id }
            }
            Ok(pb::NoteKind::PendingUpdate) => self.pending_update(note).await,
            _ => NoteOutcome::Ignored(format!("unknown kind {}", note.kind)),
        }
    }

    /// PENDING_UPDATE (#80): pass the update on, unless one at least as new from the same origin
    /// about the same incident was passed on already.
    async fn pending_update(&self, note: &pb::Note) -> NoteOutcome {
        let Some(update) = note.update.clone() else {
            return NoteOutcome::Ignored("PENDING_UPDATE without its update".into());
        };
        let Some(sink) = self.updates.get() else {
            return NoteOutcome::Ignored("PENDING_UPDATE: nothing connected to pass it on to".into());
        };
        let (incident_id, origin) = (note.incident_id, update.origin);
        {
            // The lock is never held across an await.
            let now = Instant::now();
            let mut newest = self.newest_update.lock().unwrap();
            newest.retain(|_, (_, at)| now.duration_since(*at) < self.seen_memory);
            match newest.get(&(incident_id, origin)) {
                Some((held, _)) if *held >= update.created_at_ms => {
                    return NoteOutcome::UpdateSuperseded { incident_id, origin };
                }
                _ => {
                    newest.insert((incident_id, origin), (update.created_at_ms, now));
                }
            }
        }
        sink.deliver(update).await;
        NoteOutcome::UpdatePassedOn { incident_id, origin }
    }
}

/// A NEED_RESOURCE note as the request the owner logic already understands.
fn request_from(note: &pb::Note) -> pb::ResourceRequest {
    pb::ResourceRequest {
        // The note's ID: if the same note reaches the owner twice, the owner's
        // one-reply-per-message_id rule treats it as one request.
        message_id: note.note_id.clone(),
        from: note.from,
        resource_id: note.resource_id,
        // FLAG(P1 Ramy): the Note has no quantity in the Contract; 1 until it gets one.
        quantity: 1,
        urgency: note.urgency,
        // FLAG(P2 Laila): the Note has no wanted duration, so it asks for the default lease (a
        // request for 0 ms is not a valid candidate in the owner's choice).
        duration_ms: DEFAULT_LEASE_MS,
        // The cloud node's clock when the note was stored. Only used to break urgency ties.
        created_at_ms: note.created_at_ms,
        incident_id: None,
    }
}

pub(super) fn kind_name(kind: i32) -> &'static str {
    match pb::NoteKind::try_from(kind) {
        Ok(pb::NoteKind::NeedResource) => "NEED_RESOURCE",
        Ok(pb::NoteKind::ReturnResource) => "RETURN_RESOURCE",
        Ok(pb::NoteKind::PendingUpdate) => "PENDING_UPDATE",
        _ => "UNKNOWN",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: u32 = 10001;

    /// Owns resource 5 and records the requests it gets.
    #[derive(Default)]
    struct FakeOwner {
        got: Mutex<Vec<pb::ResourceRequest>>,
    }

    #[tonic::async_trait]
    impl OwnerInbox for FakeOwner {
        fn owns(&self, resource_id: u64) -> bool {
            resource_id == 5
        }
        async fn incoming_request(&self, req: pb::ResourceRequest) {
            self.got.lock().unwrap().push(req);
        }
    }

    fn note(id: &str, from: u32, kind: pb::NoteKind, resource_id: u64, lease_id: &str) -> pb::Note {
        pb::Note {
            note_id: id.into(),
            to: ME,
            from,
            kind: kind as i32,
            resource_id,
            lease_id: lease_id.into(),
            urgency: if kind == pb::NoteKind::NeedResource { 9 } else { 0 },
            created_at_ms: 1_000,
            expires_at_ms: 121_000,
            ..Default::default()
        }
    }

    #[derive(Default)]
    struct FakeSink {
        got: Mutex<Vec<pb::ForwardMessage>>,
    }

    #[tonic::async_trait]
    impl UpdateSink for FakeSink {
        async fn deliver(&self, update: pb::ForwardMessage) {
            self.got.lock().unwrap().push(update);
        }
    }

    /// A PENDING_UPDATE about `incident` from `origin`, made at `made` on the origin's clock.
    fn update(id: &str, incident: u64, origin: u32, made: u64) -> pb::Note {
        pb::Note {
            kind: pb::NoteKind::PendingUpdate as i32,
            incident_id: incident,
            update: Some(pb::ForwardMessage {
                message_id: format!("m-{id}"),
                origin,
                kind: pb::ForwardKind::IncidentSummary as i32,
                created_at_ms: made,
                hops_left: 2,
                ..Default::default()
            }),
            ..note(id, origin, pb::NoteKind::PendingUpdate, 0, "")
        }
    }

    fn setup() -> (Arc<HeldLeases>, Arc<FakeOwner>, Inbox) {
        let held = Arc::new(HeldLeases::new());
        let owner = Arc::new(FakeOwner::default());
        let inbox = Inbox::new(ME, held.clone(), owner.clone(), Duration::from_secs(120));
        (held, owner, inbox)
    }

    fn lease(id: &str) -> pb::Lease {
        pb::Lease { lease_id: id.into(), resource_id: 7, version: 1, duration_ms: 10_000 }
    }

    #[tokio::test]
    async fn return_resource_from_the_owner_drops_the_lease() {
        let (held, _, inbox) = setup();
        held.on_grant(20002, &lease("L1"));
        let done = inbox.handle(note("n1", 20002, pb::NoteKind::ReturnResource, 7, "L1")).await;
        assert_eq!(done.outcome, NoteOutcome::LeaseDropped { lease_id: "L1".into() });
        assert!(held.check_use("L1").is_err(), "the client stopped using it");
    }

    #[tokio::test]
    async fn return_resource_from_someone_else_or_for_a_gone_lease_changes_nothing() {
        let (held, _, inbox) = setup();
        held.on_grant(20002, &lease("L1"));
        let other = inbox.handle(note("n1", 30003, pb::NoteKind::ReturnResource, 7, "L1")).await;
        let gone = inbox.handle(note("n2", 20002, pb::NoteKind::ReturnResource, 7, "L-old")).await;
        assert_eq!(other.outcome, NoteOutcome::NotFromOwner { lease_id: "L1".into(), owner: 20002 });
        assert_eq!(gone.outcome, NoteOutcome::LeaseAlreadyGone { lease_id: "L-old".into() });
        assert!(held.check_use("L1").is_ok());
    }

    #[tokio::test]
    async fn need_resource_reaches_the_owner_only_if_it_still_owns_it() {
        let (_, owner, inbox) = setup();
        let mine = inbox.handle(note("n1", 30003, pb::NoteKind::NeedResource, 5, "")).await;
        let not_mine = inbox.handle(note("n2", 30003, pb::NoteKind::NeedResource, 6, "")).await;
        assert_eq!(mine.outcome, NoteOutcome::PassedToOwner { resource_id: 5 });
        assert_eq!(not_mine.outcome, NoteOutcome::NotMine { resource_id: 6 });
        let got = owner.got.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert_eq!(
            (got[0].message_id.as_str(), got[0].from, got[0].resource_id, got[0].urgency, got[0].created_at_ms),
            ("n1", 30003, 5, 9, 1_000)
        );
        assert_eq!((got[0].quantity, got[0].duration_ms), (1, 10_000), "one unit for the default lease");
    }

    #[tokio::test]
    async fn a_pending_update_is_passed_on_unless_a_newer_one_from_its_origin_was() {
        let (_, _, inbox) = setup();
        let sink = Arc::new(FakeSink::default());
        inbox.set_update_sink(sink.clone());
        let outcome = |n: pb::Note| async { inbox.handle(n).await.outcome };
        let passed = |incident_id, origin| NoteOutcome::UpdatePassedOn { incident_id, origin };
        assert_eq!(outcome(update("u1", 42, 30003, 5_000)).await, passed(42, 30003));
        // Older from the same origin, about the same incident: obsolete.
        assert_eq!(
            outcome(update("u2", 42, 30003, 4_000)).await,
            NoteOutcome::UpdateSuperseded { incident_id: 42, origin: 30003 }
        );
        // Newer from it: passed on.
        assert_eq!(outcome(update("u3", 42, 30003, 6_000)).await, passed(42, 30003));
        // Another origin's clock is never compared: an earlier time from it still counts.
        assert_eq!(outcome(update("u4", 42, 40004, 1_000)).await, passed(42, 40004));
        // Another incident from the same origin is separate too.
        assert_eq!(outcome(update("u5", 43, 30003, 1_000)).await, passed(43, 30003));
        let ids: Vec<String> = sink.got.lock().unwrap().iter().map(|m| m.message_id.clone()).collect();
        assert_eq!(ids, ["m-u1", "m-u3", "m-u4", "m-u5"], "passed on as it was, the hop count kept");
        assert!(sink.got.lock().unwrap().iter().all(|m| m.hops_left == 2));
    }

    /// The one-line hook works with P6's real `Dissemination`: the update comes out of its
    /// delivered channel, as a Forward would.
    #[tokio::test]
    async fn a_pending_update_reaches_dissemination() {
        use crate::dissemination::{Dissemination, DisseminationLog, StaticPeers};
        let (_, _, inbox) = setup();
        let (diss, mut delivered) = Dissemination::new(
            ME,
            crate::dissemination::Config::default(),
            Arc::new(StaticPeers::new(Vec::new())),
            Arc::new(DisseminationLog::in_memory()),
        );
        inbox.set_update_sink(diss);
        inbox.handle(update("u1", 42, 30003, 5_000)).await;
        let got = delivered.try_recv().expect("delivered by dissemination");
        assert_eq!((got.message_id.as_str(), got.origin), ("m-u1", 30003));
    }

    #[tokio::test]
    async fn a_pending_update_with_nowhere_to_go_or_without_its_update_is_ignored() {
        let (_, _, inbox) = setup();
        assert!(matches!(inbox.handle(update("u1", 42, 30003, 5_000)).await.outcome, NoteOutcome::Ignored(_)));
        let sink = Arc::new(FakeSink::default());
        inbox.set_update_sink(sink.clone());
        let mut empty = update("u2", 42, 30003, 6_000);
        empty.update = None;
        assert!(matches!(inbox.handle(empty).await.outcome, NoteOutcome::Ignored(_)));
        // The first one was not counted as passed on, so an older update later still goes through.
        assert!(matches!(
            inbox.handle(update("u3", 42, 30003, 4_000)).await.outcome,
            NoteOutcome::UpdatePassedOn { .. }
        ));
        assert_eq!(sink.got.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_note_delivered_twice_is_handled_once() {
        let (_, owner, inbox) = setup();
        inbox.handle(note("n1", 30003, pb::NoteKind::NeedResource, 5, "")).await;
        let again = inbox.handle(note("n1", 30003, pb::NoteKind::NeedResource, 5, "")).await;
        assert_eq!(again.outcome, NoteOutcome::AlreadyHandled);
        assert_eq!(owner.got.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_note_for_another_client_is_ignored() {
        let (_, owner, inbox) = setup();
        let mut n = note("n1", 30003, pb::NoteKind::NeedResource, 5, "");
        n.to = 44444;
        assert!(matches!(inbox.handle(n).await.outcome, NoteOutcome::Ignored(_)));
        assert!(owner.got.lock().unwrap().is_empty());
    }
}
