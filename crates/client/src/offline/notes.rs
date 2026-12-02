//! Building the two kinds of note (P3, Phase 2).
//!
//! Delivery is P1's (`presence.rs`): `Presence::leave_note` sends a note to all three nodes,
//! done at the first OK, and keeps resending to a silent node; notes come back in the Register
//! reply and are acked after this module's handler (`inbox.rs`) has handled them. The cloud
//! stores each note with create-if-absent on note_id, so a retry never makes a second note.
//!
//! This file only builds the notes, with a fresh note_id made by the sender. A retry must reuse
//! the same note (same note_id), not build a new one.

use common::pb;
use uuid::Uuid;

/// A NEED_RESOURCE note ("I need your resource") from `from` to the owner `to`.
pub fn need_note(from: u32, to: u32, resource_id: u64, urgency: u32) -> pb::Note {
    note(from, to, pb::NoteKind::NeedResource, resource_id, String::new(), urgency)
}

// FLAG(P2 Laila): when the owner wants a resource back from a holder that is silent, build this
// note and send it with `Presence::leave_note`; the holder handles it before anything else when
// it comes back.
/// A RETURN_RESOURCE note ("give it back") from the owner `from` to the holder `to`.
pub fn return_note(from: u32, to: u32, resource_id: u64, lease_id: &str) -> pb::Note {
    note(from, to, pb::NoteKind::ReturnResource, resource_id, lease_id.to_string(), 0)
}

fn note(from: u32, to: u32, kind: pb::NoteKind, resource_id: u64, lease_id: String, urgency: u32) -> pb::Note {
    pb::Note {
        note_id: Uuid::new_v4().to_string(),
        to,
        from,
        kind: kind as i32,
        resource_id,
        lease_id,
        urgency,
        created_at_ms: 0, // set by the node that stores it
        expires_at_ms: 0, // set by the node that stores it
        update: None,   // PENDING_UPDATE only
        incident_id: 0, // PENDING_UPDATE only
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_two_kinds_carry_what_the_contract_asks() {
        let need = need_note(10001, 10002, 77, 8);
        assert_eq!((need.from, need.to, need.resource_id, need.urgency), (10001, 10002, 77, 8));
        assert_eq!(need.kind, pb::NoteKind::NeedResource as i32);
        assert!(need.lease_id.is_empty());

        let back = return_note(10002, 10001, 77, "L1");
        assert_eq!((back.from, back.to, back.resource_id, back.lease_id.as_str()), (10002, 10001, 77, "L1"));
        assert_eq!(back.kind, pb::NoteKind::ReturnResource as i32);
        assert_eq!(back.urgency, 0);
        assert_eq!((back.created_at_ms, back.expires_at_ms), (0, 0), "the node stamps the times");
    }

    #[test]
    fn every_note_gets_its_own_note_id() {
        assert_ne!(need_note(1, 2, 3, 4).note_id, need_note(1, 2, 3, 4).note_id);
    }
}
