//! The `Peer` listener (P5, Phase 2): every incoming call goes through the same steps.
//!
//! 1. Fault switch: while this client is disconnected the call is held, and its reply never
//!    leaves (the caller sees silence, as with a pulled cable). A delay is added if set.
//! 2. A call without a message_id is rejected (`invalid_argument`).
//! 3. `ReplyCache`: the handler runs once per message_id; a repeat gets the stored reply.
//!    A handler that crashes gives `internal` (the caller sees `Failed`), and a retry with the
//!    same message_id runs the handler again.
//! 4. Disconnected meanwhile: the reply is dropped, like a reply lost on the wire.
//! 5. One log row with the handling time.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use common::pb::{self, peer_server::Peer};
use tonic::{Request, Response, Status};

use super::caller::status_name;
use super::dedup::ReplyCache;
use super::faults::FaultSwitch;
use super::handler::PeerHandler;
use super::log::{AttemptCounter, PeerLog, PeerLogRow};
use super::subscriptions::Subscriptions;
use super::zones::{ZoneSubscriptions, check_zones};

pub(crate) struct PeerService {
    pub me: u32,
    /// False once this listener's client was killed. A connection opened before the kill can
    /// outlive it; it must then refuse at once, never answer from the dead client's memory.
    pub alive: Arc<AtomicBool>,
    pub handler: Arc<dyn PeerHandler>,
    pub faults: Arc<FaultSwitch>,
    pub log: Arc<PeerLog>,
    /// How often each message_id was received, for the log's `attempt` column.
    pub received: AttemptCounter,
    pub subs: Arc<Subscriptions>,
    pub zone_subs: Arc<ZoneSubscriptions>,
    pub resource_replies: ReplyCache<pb::ResourceReply>,
    pub renew_replies: ReplyCache<pb::RenewReply>,
    pub release_replies: ReplyCache<pb::ReleaseReply>,
    pub subscribe_replies: ReplyCache<pb::SubscribeReply>,
    pub update_replies: ReplyCache<pb::UpdateAck>,
    pub forward_replies: ReplyCache<pb::ForwardAck>,
    pub subscribe_zones_replies: ReplyCache<pb::SubscribeZonesReply>,
    pub unsubscribe_zones_replies: ReplyCache<pb::UnsubscribeZonesReply>,
}

impl PeerService {
    /// Steps 1, 2, 4 and 5 around one call; `run` is step 3.
    #[allow(clippy::too_many_arguments)]
    async fn serve<T, Fut>(
        &self,
        call: &'static str,
        remote: Option<SocketAddr>,
        peer_client: u32,
        message_id: &str,
        cache: &ReplyCache<T>,
        run: impl FnOnce() -> Fut,
        describe: impl Fn(&T) -> String,
    ) -> Result<Response<T>, Status>
    where
        T: Clone + Send + Sync + 'static,
        Fut: Future<Output = T> + Send + 'static,
    {
        self.check_alive()?;
        self.hold_while_disconnected().await?;
        self.check_alive()?;
        let started = Instant::now();
        if message_id.is_empty() {
            return Err(Status::invalid_argument("message_id is empty"));
        }
        let attempt = self.received.next(message_id);
        self.faults.apply_delay().await;
        let outcome = cache.run_once(message_id, run).await;
        self.hold_while_disconnected().await?;
        self.check_alive()?;
        let (result, repeat) = match &outcome {
            Ok((reply, repeat)) => (describe(reply), *repeat),
            Err(_) => ("HANDLER_FAILED".to_string(), false),
        };
        self.log.record(PeerLogRow {
            client_id: self.me,
            direction: "in",
            call,
            peer_client,
            peer_addr: remote.map(|a| a.to_string()).unwrap_or_default(),
            message_id: message_id.to_string(),
            result,
            repeat,
            latency_us: started.elapsed().as_micros() as u64,
            attempt,
        });
        match outcome {
            Ok((reply, _)) => Ok(Response::new(reply)),
            Err(_) => Err(Status::internal("the handler failed; a retry with the same message_id runs it again")),
        }
    }

    /// A killed client answers nothing (the caller sees silence).
    fn check_alive(&self) -> Result<(), Status> {
        if self.alive.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(Status::unavailable("client was killed"))
        }
    }

    /// Disconnected: wait, then fail. The caller gave up after its contact timeout long ago.
    async fn hold_while_disconnected(&self) -> Result<(), Status> {
        if !self.faults.is_disconnected() {
            return Ok(());
        }
        self.faults.wait_while_disconnected().await;
        Err(Status::unavailable("client was disconnected; reply dropped"))
    }
}

#[tonic::async_trait]
impl Peer for PeerService {
    async fn request_resource(&self, req: Request<pb::ResourceRequest>) -> Result<Response<pb::ResourceReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        let (id, from, h) = (r.message_id.clone(), r.from, self.handler.clone());
        self.serve("RequestResource", remote, from, &id, &self.resource_replies, move || async move { h.request_resource(r).await }, |rep| {
            status_name(pb::ResourceStatus::try_from(rep.status).map(|s| s.as_str_name()), "RESOURCE_STATUS_")
        })
        .await
    }

    async fn renew(&self, req: Request<pb::RenewRequest>) -> Result<Response<pb::RenewReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        let (id, h) = (r.message_id.clone(), self.handler.clone());
        self.serve("Renew", remote, 0, &id, &self.renew_replies, move || async move { h.renew(r).await }, |rep| {
            status_name(pb::RenewStatus::try_from(rep.status).map(|s| s.as_str_name()), "RENEW_STATUS_")
        })
        .await
    }

    async fn release(&self, req: Request<pb::ReleaseRequest>) -> Result<Response<pb::ReleaseReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        let (id, h) = (r.message_id.clone(), self.handler.clone());
        self.serve("Release", remote, 0, &id, &self.release_replies, move || async move { h.release(r).await }, |rep| {
            status_name(pb::ReleaseStatus::try_from(rep.status).map(|s| s.as_str_name()), "RELEASE_STATUS_")
        })
        .await
    }

    async fn subscribe(&self, req: Request<pb::SubscribeRequest>) -> Result<Response<pb::SubscribeReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        if r.from == 0 {
            return Err(Status::invalid_argument("subscribe needs `from`, the subscriber's client_id"));
        }
        let (id, from, subs) = (r.message_id.clone(), r.from, self.subs.clone());
        self.serve("Subscribe", remote, from, &id, &self.subscribe_replies, move || async move {
            subs.add(r.resource_id, r.from);
            pb::SubscribeReply {}
        }, |_| "OK".into())
        .await
    }

    async fn push_update(&self, req: Request<pb::Update>) -> Result<Response<pb::UpdateAck>, Status> {
        let remote = req.remote_addr();
        let u = req.into_inner();
        let (id, h) = (u.message_id.clone(), self.handler.clone());
        self.serve("PushUpdate", remote, 0, &id, &self.update_replies, move || async move {
            h.on_update(u).await;
            pb::UpdateAck {}
        }, |_| "OK".into())
        .await
    }

    async fn forward(&self, req: Request<pb::ForwardMessage>) -> Result<Response<pb::ForwardAck>, Status> {
        let remote = req.remote_addr();
        let m = req.into_inner();
        let (id, origin, h) = (m.message_id.clone(), m.origin, self.handler.clone());
        self.serve("Forward", remote, origin, &id, &self.forward_replies, move || async move {
            h.forward(m).await;
            pb::ForwardAck {}
        }, |_| "OK".into())
        .await
    }

    /// Contract, "Zone subscriptions and incident updates": remember the subscriber for these
    /// zones; `PeerNode::push_incident` then sends it this client's incident summaries.
    async fn subscribe_zones(
        &self,
        req: Request<pb::SubscribeZonesRequest>,
    ) -> Result<Response<pb::SubscribeZonesReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        if r.subscriber == 0 {
            return Err(Status::invalid_argument("SubscribeZones needs `subscriber`, the subscriber's client_id"));
        }
        let zones = check_zones(&r.zones).map_err(|e| Status::invalid_argument(e))?;
        let (id, who, table) = (r.message_id.clone(), r.subscriber, self.zone_subs.clone());
        self.serve("SubscribeZones", remote, who, &id, &self.subscribe_zones_replies, move || async move {
            table.add(&zones, who);
            pb::SubscribeZonesReply {}
        }, |_| "OK".into())
        .await
    }

    async fn unsubscribe_zones(
        &self,
        req: Request<pb::UnsubscribeZonesRequest>,
    ) -> Result<Response<pb::UnsubscribeZonesReply>, Status> {
        let remote = req.remote_addr();
        let r = req.into_inner();
        if r.subscriber == 0 {
            return Err(Status::invalid_argument("UnsubscribeZones needs `subscriber`, whose subscription to drop"));
        }
        let zones = check_zones(&r.zones).map_err(|e| Status::invalid_argument(e))?;
        let (id, who, table) = (r.message_id.clone(), r.subscriber, self.zone_subs.clone());
        self.serve("UnsubscribeZones", remote, who, &id, &self.unsubscribe_zones_replies, move || async move {
            table.remove(&zones, who);
            pb::UnsubscribeZonesReply {}
        }, |_| "OK".into())
        .await
    }
}
