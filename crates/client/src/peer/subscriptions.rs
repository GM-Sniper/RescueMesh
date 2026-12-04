//! Subscriptions (P5, Phase 2), kept by the owner: who wants updates about which resource.
//!
//! Only the two parties involved take part: a holder subscribes to the owner of the resource
//! it holds or waits for, and the owner pushes `Update`s to that holder alone. No broadcast.
//! A subscriber whose pushes fail `MAX_FAILED_PUSHES` (2) times in a row is dropped: it is
//! offline, and it will learn the current state from its notes and its lease check when it
//! returns (P3). A push that gets through resets its count.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use common::pb;

use super::caller::{CallResult, PeerCaller, new_message_id};

/// Finds a client's listener address. P1's middleware answers from the directory (Query);
/// the subscriber's endpoint is not in `SubscribeRequest` (proto v4: "the owner finds its
/// endpoint in the directory").
#[tonic::async_trait]
pub trait EndpointResolver: Send + Sync + 'static {
    async fn endpoint_of(&self, client_id: u32) -> Option<String>;

    /// `client_id` did not answer at the endpoint given: a resolver that caches drops it.
    fn forget(&self, _client_id: u32) {}
}

/// A fixed table of endpoints: for tests and for the simulator, which knows every client.
#[derive(Default)]
pub struct StaticResolver(Mutex<HashMap<u32, String>>);

impl StaticResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self, client_id: u32, endpoint: impl Into<String>) {
        self.0.lock().unwrap().insert(client_id, endpoint.into());
    }
}

#[tonic::async_trait]
impl EndpointResolver for StaticResolver {
    async fn endpoint_of(&self, client_id: u32) -> Option<String> {
        self.0.lock().unwrap().get(&client_id).cloned()
    }
}

/// What one push did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PushReport {
    pub delivered: Vec<u32>,
    pub failed: Vec<u32>,
    /// Subscribers removed by this push (their second failure in a row).
    pub dropped: Vec<u32>,
}

/// resource_id -> subscriber -> failed pushes in a row.
pub struct Subscriptions {
    max_failures: u32,
    table: Mutex<HashMap<u64, BTreeMap<u32, u32>>>,
}

impl Subscriptions {
    pub fn new(max_failures: u32) -> Self {
        Subscriptions {
            max_failures,
            table: Mutex::new(HashMap::new()),
        }
    }

    /// Adds (or keeps) a subscriber; a repeat subscribe resets its failure count.
    pub fn add(&self, resource_id: u64, client_id: u32) {
        self.table.lock().unwrap().entry(resource_id).or_default().insert(client_id, 0);
    }

    pub fn remove(&self, resource_id: u64, client_id: u32) {
        let mut table = self.table.lock().unwrap();
        if let Some(subs) = table.get_mut(&resource_id) {
            subs.remove(&client_id);
            if subs.is_empty() {
                table.remove(&resource_id);
            }
        }
    }

    pub fn subscribers(&self, resource_id: u64) -> Vec<u32> {
        self.table
            .lock()
            .unwrap()
            .get(&resource_id)
            .map(|s| s.keys().copied().collect())
            .unwrap_or_default()
    }

    pub fn clear(&self) {
        self.table.lock().unwrap().clear();
    }

    /// Pushes one change to every subscriber of `resource_id`, all at once, each waiting at
    /// most the contact timeout. Each subscriber gets its own message_id.
    pub async fn push(
        self: &Arc<Self>,
        caller: &Arc<PeerCaller>,
        resolver: &Arc<dyn EndpointResolver>,
        resource_id: u64,
        lease_id: &str,
        version: u64,
        state: pb::UpdateState,
    ) -> PushReport {
        let mut tasks = tokio::task::JoinSet::new();
        for client in self.subscribers(resource_id) {
            let (caller, resolver) = (caller.clone(), resolver.clone());
            let update = pb::Update {
                message_id: new_message_id(),
                resource_id,
                lease_id: lease_id.to_string(),
                version,
                state: state as i32,
            };
            tasks.spawn(async move {
                let ok = match resolver.endpoint_of(client).await {
                    Some(endpoint) => matches!(caller.push_update(&endpoint, client, update).await, CallResult::Replied(_)),
                    None => false, // no known endpoint counts as a failed push
                };
                (client, ok)
            });
        }
        let mut report = PushReport::default();
        while let Some(done) = tasks.join_next().await {
            let (client, ok) = done.expect("push task does not panic");
            if ok {
                report.delivered.push(client);
            } else {
                resolver.forget(client);
                report.failed.push(client);
            }
        }
        // Update the counts under one lock: a reset on success, a drop at the limit.
        let mut table = self.table.lock().unwrap();
        if let Some(subs) = table.get_mut(&resource_id) {
            for c in &report.delivered {
                if let Some(n) = subs.get_mut(c) {
                    *n = 0;
                }
            }
            for c in &report.failed {
                if let Some(n) = subs.get_mut(c) {
                    *n += 1;
                    if *n >= self.max_failures {
                        subs.remove(c);
                        report.dropped.push(*c);
                    }
                }
            }
            if subs.is_empty() {
                table.remove(&resource_id);
            }
        }
        report.delivered.sort_unstable();
        report.failed.sort_unstable();
        report.dropped.sort_unstable();
        report
    }
}
