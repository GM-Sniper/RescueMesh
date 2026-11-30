//! Handles the notes that arrive in the Register reply (P3, Phase 2). Runs before any other
//! action after a Register (Contract: "must handle them before doing anything else").
//!
//! | Note | What happens |
//! |---|---|
//! | RETURN_RESOURCE from the lease's owner | the lease copy is dropped, so the client stops using the resource |
//! | RETURN_RESOURCE for a lease no longer held | nothing to do (it ended or was given back already) |
//! | RETURN_RESOURCE from anyone else | ignored: only the owner can take its resource back |
//! | NEED_RESOURCE for a resource this client still owns | passed to the owner logic (P2) as an incoming request |
//! | NEED_RESOURCE for a resource it no longer owns | no longer relevant: dropped |
//!
//! Notes are about the current state, not history: handling one never replays old actions.
//! Every handled note is acked. With the in-memory directory stand-in each node keeps its own
//! notes, so the same note can arrive again from another node before the ack reaches it; the
//! inbox remembers handled note_ids for a while and handles each one once.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::pb;

use super::held::HeldLeases;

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
    /// The same note_id was handled before (delivered again before the ack arrived).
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InboxReport {
    /// Every note, in the order it arrived (the cloud sends the oldest first).
    pub handled: Vec<HandledNote>,
    /// The note_ids to ack (every note addressed to this client).
    pub ack: Vec<String>,
}

pub struct Inbox {
    me: u32,
    held: Arc<HeldLeases>,
    owner: Arc<dyn OwnerInbox>,
    /// note_id -> when it was handled. Kept for `seen_memory`, then forgotten.
    seen: Mutex<HashMap<String, Instant>>,
    seen_memory: Duration,
}

impl Inbox {
    pub fn new(me: u32, held: Arc<HeldLeases>, owner: Arc<dyn OwnerInbox>, seen_memory: Duration) -> Self {
        Inbox { me, held, owner, seen: Mutex::new(HashMap::new()), seen_memory }
    }

    /// Handles `notes` in order and says what to ack.
    pub async fn handle(&self, notes: Vec<pb::Note>) -> InboxReport {
        let now = Instant::now();
        // Mark them seen first (the lock is never held across an await).
        let marked: Vec<(pb::Note, bool)> = {
            let mut seen = self.seen.lock().unwrap();
            seen.retain(|_, at| now.duration_since(*at) < self.seen_memory);
            notes
                .into_iter()
                .map(|n| {
                    let first = n.to != self.me || seen.insert(n.note_id.clone(), now).is_none();
                    (n, first)
                })
                .collect()
        };

        let mut report = InboxReport::default();
        for (note, first) in marked {
            let outcome = if first { self.handle_one(&note).await } else { NoteOutcome::AlreadyHandled };
            if note.to == self.me {
                report.ack.push(note.note_id.clone());
            }
            eprintln!(
                "[offline] client {}: note {} from {} ({}): {:?}",
                self.me,
                note.note_id,
                note.from,
                kind_name(note.kind),
                outcome
            );
            report.handled.push(HandledNote { note_id: note.note_id, from: note.from, kind: note.kind, outcome });
        }
        report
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
            _ => NoteOutcome::Ignored(format!("unknown kind {}", note.kind)),
        }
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
        // FLAG(P2 Laila): the Note has no wanted duration; 0 here means "the owner's default lease length".
        duration_ms: 0,
        // The cloud node's clock when the note was stored. Only used to break urgency ties.
        created_at_ms: note.created_at_ms,
        incident_id: None,
    }
}

fn kind_name(kind: i32) -> &'static str {
    match pb::NoteKind::try_from(kind) {
        Ok(pb::NoteKind::NeedResource) => "NEED_RESOURCE",
        Ok(pb::NoteKind::ReturnResource) => "RETURN_RESOURCE",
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
        let report = inbox.handle(vec![note("n1", 20002, pb::NoteKind::ReturnResource, 7, "L1")]).await;
        assert_eq!(report.handled[0].outcome, NoteOutcome::LeaseDropped { lease_id: "L1".into() });
        assert_eq!(report.ack, vec!["n1".to_string()]);
        assert!(held.check_use("L1").is_err(), "the client stopped using it");
    }

    #[tokio::test]
    async fn return_resource_from_someone_else_or_for_a_gone_lease_changes_nothing() {
        let (held, _, inbox) = setup();
        held.on_grant(20002, &lease("L1"));
        let report = inbox
            .handle(vec![
                note("n1", 30003, pb::NoteKind::ReturnResource, 7, "L1"),
                note("n2", 20002, pb::NoteKind::ReturnResource, 7, "L-old"),
            ])
            .await;
        assert_eq!(report.handled[0].outcome, NoteOutcome::NotFromOwner { lease_id: "L1".into(), owner: 20002 });
        assert_eq!(report.handled[1].outcome, NoteOutcome::LeaseAlreadyGone { lease_id: "L-old".into() });
        assert_eq!(report.ack.len(), 2, "both are acked: neither will ever become relevant");
        assert!(held.check_use("L1").is_ok());
    }

    #[tokio::test]
    async fn need_resource_reaches_the_owner_only_if_it_still_owns_it() {
        let (_, owner, inbox) = setup();
        let report = inbox
            .handle(vec![
                note("n1", 30003, pb::NoteKind::NeedResource, 5, ""),
                note("n2", 30003, pb::NoteKind::NeedResource, 6, ""),
            ])
            .await;
        assert_eq!(report.handled[0].outcome, NoteOutcome::PassedToOwner { resource_id: 5 });
        assert_eq!(report.handled[1].outcome, NoteOutcome::NotMine { resource_id: 6 });
        let got = owner.got.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert_eq!(
            (got[0].message_id.as_str(), got[0].from, got[0].resource_id, got[0].urgency, got[0].created_at_ms),
            ("n1", 30003, 5, 9, 1_000)
        );
    }

    #[tokio::test]
    async fn a_note_delivered_twice_is_handled_once_but_acked_again() {
        let (_, owner, inbox) = setup();
        inbox.handle(vec![note("n1", 30003, pb::NoteKind::NeedResource, 5, "")]).await;
        let again = inbox.handle(vec![note("n1", 30003, pb::NoteKind::NeedResource, 5, "")]).await;
        assert_eq!(again.handled[0].outcome, NoteOutcome::AlreadyHandled);
        assert_eq!(again.ack, vec!["n1".to_string()]);
        assert_eq!(owner.got.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_note_for_another_client_is_ignored_and_not_acked() {
        let (_, owner, inbox) = setup();
        let mut n = note("n1", 30003, pb::NoteKind::NeedResource, 5, "");
        n.to = 44444;
        let report = inbox.handle(vec![n]).await;
        assert!(matches!(report.handled[0].outcome, NoteOutcome::Ignored(_)));
        assert!(report.ack.is_empty());
        assert!(owner.got.lock().unwrap().is_empty());
    }
}
