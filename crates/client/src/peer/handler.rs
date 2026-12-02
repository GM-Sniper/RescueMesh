//! What a peer call means: supplied by the owners of each piece (P5 only carries the calls).
//!
//! * P2 (owner decisions and leases): `request_resource`, `renew`, `release`.
//! * P1/P3 (middleware, holder side): `on_update`, an owner's push about a lease or resource.
//! * P6 (dissemination): `forward`.
//!
//! Each method returns the reply to send. The transport stores it under the call's
//! message_id, so a method is called at most once per message_id: no idempotency code needed
//! in the handler. `Subscribe` is handled by the transport itself.
//!
//! The caller waits at most the contact timeout (1 s), so a handler must answer well within
//! it. P2: the owner's "collect requests for a short window" must stay well under 1 s.

use common::pb;

#[tonic::async_trait]
pub trait PeerHandler: Send + Sync + 'static {
    /// Owner side: someone asks for one of my resources.
    async fn request_resource(&self, req: pb::ResourceRequest) -> pb::ResourceReply;

    /// Owner side: a holder asks to keep a lease longer.
    async fn renew(&self, req: pb::RenewRequest) -> pb::RenewReply;

    /// Owner side: a holder gives a resource back.
    async fn release(&self, req: pb::ReleaseRequest) -> pb::ReleaseReply;

    /// Holder side: an owner pushed a change about a resource I subscribed to.
    async fn on_update(&self, update: pb::Update);

    /// Dissemination: a forwarded incident summary or acknowledgement (first copy only).
    async fn forward(&self, msg: pb::ForwardMessage);
}

/// Stand-in until P2's and P6's pieces land (and for tests): owns nothing, so every
/// resource request is REFUSED_UNKNOWN; renewals and releases are STALE (no such lease);
/// updates and forwards are accepted and ignored.
pub struct StandInHandler;

#[tonic::async_trait]
impl PeerHandler for StandInHandler {
    async fn request_resource(&self, _req: pb::ResourceRequest) -> pb::ResourceReply {
        pb::ResourceReply {
            status: pb::ResourceStatus::RefusedUnknown as i32,
            lease: None,
            busy_for_ms: 0,
        }
    }

    async fn renew(&self, _req: pb::RenewRequest) -> pb::RenewReply {
        pb::RenewReply {
            status: pb::RenewStatus::Stale as i32,
            lease: None,
        }
    }

    async fn release(&self, _req: pb::ReleaseRequest) -> pb::ReleaseReply {
        pb::ReleaseReply {
            status: pb::ReleaseStatus::Stale as i32,
        }
    }

    async fn on_update(&self, _update: pb::Update) {}

    async fn forward(&self, _msg: pb::ForwardMessage) {}
}
