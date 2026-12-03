//! Calling a peer (P5, Phase 2): every call waits at most the contact timeout and ends in one
//! of four distinct results, so P1's fallback knows what to do:
//!
//! | Result | Meaning | P1's middleware |
//! |---|---|---|
//! | `Replied(reply)` | The peer answered. A refusal (`REFUSED_BUSY`, `STALE`, ...) is a reply | Act on the reply |
//! | `Silent` | No answer within the contact timeout, or nobody listening at the endpoint | ReportSuspect, LeaveNote, next candidate |
//! | `Disconnected` | *This* client is disconnected (fault injection): nothing was sent | Work offline (P3's local log) |
//! | `Failed(status)` | The peer rejected the call itself (e.g. empty message_id) | A bug: log it, next candidate |
//!
//! A retry must reuse the same message_id: the peer then returns its stored reply.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::pb::{self, peer_client::PeerClient};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use super::faults::FaultSwitch;
use super::log::{ATTEMPT_MEMORY, AttemptCounter, PeerLog, PeerLogRow};

/// A fresh message_id (UUID v4, made by the sender: Contract rule 2).
pub fn new_message_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[derive(Debug, Clone)]
pub enum CallResult<T> {
    Replied(T),
    Silent,
    Disconnected,
    Failed(Status),
}

impl<T> CallResult<T> {
    pub fn is_silent(&self) -> bool {
        matches!(self, CallResult::Silent)
    }
}

/// `RequestResource`, already read for P1's fallback.
#[derive(Debug, Clone)]
pub enum ResourceOutcome {
    Granted(pb::Lease),
    RefusedBusy { busy_for_ms: u64 },
    RefusedUnknown,
    Silent,
    Disconnected,
    Failed(Status),
}

impl From<CallResult<pb::ResourceReply>> for ResourceOutcome {
    fn from(r: CallResult<pb::ResourceReply>) -> Self {
        match r {
            CallResult::Replied(reply) => match pb::ResourceStatus::try_from(reply.status) {
                Ok(pb::ResourceStatus::Granted) => match reply.lease {
                    Some(lease) => ResourceOutcome::Granted(lease),
                    None => ResourceOutcome::Failed(Status::internal("GRANTED without a lease")),
                },
                Ok(pb::ResourceStatus::RefusedBusy) => ResourceOutcome::RefusedBusy {
                    busy_for_ms: reply.busy_for_ms,
                },
                Ok(pb::ResourceStatus::RefusedUnknown) => ResourceOutcome::RefusedUnknown,
                _ => ResourceOutcome::Failed(Status::internal("reply without a status")),
            },
            CallResult::Silent => ResourceOutcome::Silent,
            CallResult::Disconnected => ResourceOutcome::Disconnected,
            CallResult::Failed(s) => ResourceOutcome::Failed(s),
        }
    }
}

/// Outgoing calls of one client. Connections are opened on first use and reused.
pub struct PeerCaller {
    me: u32,
    timeout: Duration,
    faults: Arc<FaultSwitch>,
    log: Arc<PeerLog>,
    channels: Mutex<HashMap<String, Channel>>,
    /// How often each message_id was sent, for the log's `attempt` column (retries reuse the ID).
    sent: AttemptCounter,
}

impl PeerCaller {
    /// This client is cut off (the fault switch): nothing can be sent.
    pub fn is_disconnected(&self) -> bool {
        self.faults.is_disconnected()
    }

    pub fn new(me: u32, timeout: Duration, faults: Arc<FaultSwitch>, log: Arc<PeerLog>) -> Self {
        PeerCaller {
            me,
            timeout,
            faults,
            log,
            channels: Mutex::new(HashMap::new()),
            sent: AttemptCounter::new(ATTEMPT_MEMORY),
        }
    }

    pub fn client_id(&self) -> u32 {
        self.me
    }

    /// Ask the owner at `endpoint` (client `owner`) for a resource.
    pub async fn request_resource(&self, endpoint: &str, owner: u32, req: pb::ResourceRequest) -> ResourceOutcome {
        let id = req.message_id.clone();
        self.call(endpoint, owner, "RequestResource", &id, |mut c| async move { c.request_resource(req).await }, |r: &pb::ResourceReply| {
            status_name(pb::ResourceStatus::try_from(r.status).map(|s| s.as_str_name()), "RESOURCE_STATUS_")
        })
        .await
        .into()
    }

    pub async fn renew(&self, endpoint: &str, owner: u32, req: pb::RenewRequest) -> CallResult<pb::RenewReply> {
        let id = req.message_id.clone();
        self.call(endpoint, owner, "Renew", &id, |mut c| async move { c.renew(req).await }, |r: &pb::RenewReply| {
            status_name(pb::RenewStatus::try_from(r.status).map(|s| s.as_str_name()), "RENEW_STATUS_")
        })
        .await
    }

    pub async fn release(&self, endpoint: &str, owner: u32, req: pb::ReleaseRequest) -> CallResult<pb::ReleaseReply> {
        let id = req.message_id.clone();
        self.call(endpoint, owner, "Release", &id, |mut c| async move { c.release(req).await }, |r: &pb::ReleaseReply| {
            status_name(pb::ReleaseStatus::try_from(r.status).map(|s| s.as_str_name()), "RELEASE_STATUS_")
        })
        .await
    }

    pub async fn subscribe(&self, endpoint: &str, owner: u32, req: pb::SubscribeRequest) -> CallResult<pb::SubscribeReply> {
        let id = req.message_id.clone();
        self.call(endpoint, owner, "Subscribe", &id, |mut c| async move { c.subscribe(req).await }, |_| "OK".into())
            .await
    }

    /// Subscribe to incident updates for these zones at the client at `endpoint` (one that is
    /// registered in them, found by a zone Query).
    pub async fn subscribe_zones(&self, endpoint: &str, peer: u32, req: pb::SubscribeZonesRequest) -> CallResult<pb::SubscribeZonesReply> {
        let id = req.message_id.clone();
        self.call(endpoint, peer, "SubscribeZones", &id, |mut c| async move { c.subscribe_zones(req).await }, |_| "OK".into())
            .await
    }

    pub async fn unsubscribe_zones(&self, endpoint: &str, peer: u32, req: pb::UnsubscribeZonesRequest) -> CallResult<pb::UnsubscribeZonesReply> {
        let id = req.message_id.clone();
        self.call(endpoint, peer, "UnsubscribeZones", &id, |mut c| async move { c.unsubscribe_zones(req).await }, |_| "OK".into())
            .await
    }

    pub async fn push_update(&self, endpoint: &str, subscriber: u32, update: pb::Update) -> CallResult<pb::UpdateAck> {
        let id = update.message_id.clone();
        self.call(endpoint, subscriber, "PushUpdate", &id, |mut c| async move { c.push_update(update).await }, |_| "OK".into())
            .await
    }

    pub async fn forward(&self, endpoint: &str, peer: u32, msg: pb::ForwardMessage) -> CallResult<pb::ForwardAck> {
        let id = msg.message_id.clone();
        self.call(endpoint, peer, "Forward", &id, |mut c| async move { c.forward(msg).await }, |_| "OK".into())
            .await
    }

    /// The common path of every call: fault switch, delay, contact timeout, classify, log.
    async fn call<T, F, Fut>(
        &self,
        endpoint: &str,
        peer: u32,
        call: &'static str,
        message_id: &str,
        send: F,
        describe: impl Fn(&T) -> String,
    ) -> CallResult<T>
    where
        F: FnOnce(PeerClient<Channel>) -> Fut,
        Fut: Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let started = Instant::now();
        let attempt = self.sent.next(message_id);
        let result = if self.faults.is_disconnected() {
            CallResult::Disconnected // cable pulled: nothing leaves this client
        } else {
            self.faults.apply_delay().await;
            match self.channel(endpoint) {
                Err(status) => CallResult::Failed(status),
                Ok(channel) => match tokio::time::timeout(self.timeout, send(PeerClient::new(channel))).await {
                    Err(_elapsed) => CallResult::Silent,
                    Ok(Ok(reply)) => CallResult::Replied(reply.into_inner()),
                    // Nobody listening (connection refused), or the connection dropped: silence.
                    Ok(Err(s)) if matches!(s.code(), Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded) => {
                        CallResult::Silent
                    }
                    Ok(Err(s)) => CallResult::Failed(s),
                },
            }
        };
        if result.is_silent() {
            // The peer may have died or come back on a fresh listener: open a new connection
            // next time instead of reusing one that may lead to a dead listener.
            self.channels.lock().unwrap().remove(endpoint);
        }
        let text = match &result {
            CallResult::Replied(r) => describe(r),
            CallResult::Silent => "SILENT".into(),
            CallResult::Disconnected => "DISCONNECTED".into(),
            CallResult::Failed(s) => format!("FAILED:{:?}", s.code()),
        };
        self.log.record(PeerLogRow {
            client_id: self.me,
            direction: "out",
            call,
            peer_client: peer,
            peer_addr: endpoint.to_string(),
            message_id: message_id.to_string(),
            result: text,
            repeat: false,
            latency_us: started.elapsed().as_micros() as u64,
            attempt,
        });
        result
    }

    /// The connection to `endpoint`, opened lazily (connecting counts against the contact timeout).
    fn channel(&self, endpoint: &str) -> Result<Channel, Status> {
        let mut channels = self.channels.lock().unwrap();
        if let Some(ch) = channels.get(endpoint) {
            return Ok(ch.clone());
        }
        let ch = Endpoint::from_shared(format!("http://{endpoint}"))
            .map_err(|e| Status::invalid_argument(format!("bad endpoint {endpoint}: {e}")))?
            .connect_timeout(self.timeout)
            .connect_lazy();
        channels.insert(endpoint.to_string(), ch.clone());
        Ok(ch)
    }
}

/// "RESOURCE_STATUS_GRANTED" -> "GRANTED"; an unknown value -> "UNSPECIFIED".
pub(crate) fn status_name<E>(name: Result<&'static str, E>, prefix: &str) -> String {
    match name {
        Ok(n) => n.strip_prefix(prefix).unwrap_or(n).to_string(),
        Err(_) => "UNSPECIFIED".to_string(),
    }
}
