use std::collections::HashMap;

use uuid::Uuid;

/// Default lease duration: 10 seconds.
pub const DEFAULT_LEASE_MS: u64 = 10_000;

/// How long the owner waits to collect competing requests.
pub const DECISION_WINDOW_MS: u64 = 1_000;
/// How long duplicate message IDs are remembered.
pub const SEEN_MESSAGE_TTL_MS: u64 = 120_000;

/// The state of a lease owned by this client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseState {
    Active,
    Expired,
    Released,
    Revoked,
    InReconciliation,
}

/// A resource that this client owns and can lend.
#[derive(Debug, Clone)]
pub struct ResourceOffer {
    pub resource_id: u64,
    pub total_quantity: u32,
    pub max_lease_ms: u64,
}

/// A request sent by another client.
#[derive(Debug, Clone)]
pub struct ResourceRequest {
    pub message_id: String,
    pub client_id: u32,
    pub resource_id: u64,
    pub quantity: u32,
    pub urgency: u8,
    pub duration_ms: u64,
    pub created_at_ms: u64,
}

/// A lease stored by the resource owner.
#[derive(Debug, Clone)]
pub struct Lease {
    pub lease_id: String,
    pub resource_id: u64,
    pub holder: u32,
    pub quantity: u32,
    pub version: u64,
    pub granted_at_ms: u64,
    pub expires_at_ms: u64,
    pub holder_urgency: u8,
    pub state: LeaseState,
}

/// An action performed using a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseAction {
    Renew,
    Release,
    UseResource,
}

/// A record of an action performed with an outdated lease version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciliationRecord {
    pub lease_id: String,
    pub attempted_version: u64,
    pub current_version: u64,
    pub action: LeaseAction,
    pub recorded_at_ms: u64,
}
/// Result of processing a resource request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestResult {
    Granted {
        lease_id: String,
        version: u64,
        duration_ms: u64,
    },
    RefusedUnknown,
    RefusedBusy {
        busy_for_ms: u64,
    },
}
/// A stored response and the time it was recorded.
#[derive(Debug, Clone)]
struct CachedResponse {
    response: RequestResult,
    remembered_at_ms: u64,
}
/// A cached result from a lease renewal or release.
#[derive(Debug, Clone)]
struct CachedLeaseResponse {
    response: Result<u64, &'static str>,
    remembered_at_ms: u64,
}
/// The owner-side lease manager.
#[derive(Debug, Default)]
pub struct LeaseManager {
    resources: HashMap<u64, ResourceOffer>,
    leases: HashMap<String, Lease>,
    processed_messages: HashMap<String, CachedResponse>,
    processed_lease_operations: HashMap<String, CachedLeaseResponse>,
    reconciliation_records: Vec<ReconciliationRecord>,
}

impl LeaseManager {
    /// Create an empty lease manager.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a resource that this client owns.
    pub fn add_resource(&mut self, offer: ResourceOffer) {
        self.resources.insert(offer.resource_id, offer);
    }

    /// Return the amount of a resource that is currently available.
    pub fn available_quantity(&self, resource_id: u64) -> u32 {
        let Some(offer) = self.resources.get(&resource_id) else {
            return 0;
        };

        let leased_quantity: u32 = self
            .leases
            .values()
            .filter(|lease| {
                lease.resource_id == resource_id
                    && matches!(
                        lease.state,
                        LeaseState::Active | LeaseState::InReconciliation
                    )
            })
            .map(|lease| lease.quantity)
            .sum();

        offer.total_quantity.saturating_sub(leased_quantity)
    }

    /// Select the winning request.
    ///
    /// Priority:
    /// 1. Higher urgency.
    /// 2. Earlier creation time.
    /// 3. Lower client ID.
    pub fn choose_winner(&self, requests: &[ResourceRequest]) -> Option<ResourceRequest> {
        let mut candidates: Vec<&ResourceRequest> = requests
            .iter()
            .filter(|request| {
                request.urgency >= 1
                    && request.urgency <= 10
                    && request.quantity > 0
                    && request.duration_ms > 0
            })
            .collect();

        candidates.sort_by(|a, b| {
            b.urgency
                .cmp(&a.urgency)
                .then_with(|| a.created_at_ms.cmp(&b.created_at_ms))
                .then_with(|| a.client_id.cmp(&b.client_id))
        });

        candidates.first().map(|request| (*request).clone())
    }

    /// Process the collected requests and grant the winning request.
    ///
    /// The caller must collect requests for DECISION_WINDOW_MS before
    /// calling this method. This method does not implement the timer itself.

    /// Process collected requests and grant the winning request.
    ///
    /// The caller must collect requests for DECISION_WINDOW_MS first.
    /// Each message ID receives a cached response for duplicate detection.
    pub fn decide_requests(
        &mut self,
        resource_id: u64,
        requests: &[ResourceRequest],
        now_ms: u64,
    ) -> RequestResult {
        let matching_requests: Vec<ResourceRequest> = requests
            .iter()
            .filter(|request| request.resource_id == resource_id)
            .cloned()
            .collect();

        if matching_requests.is_empty() {
            return RequestResult::RefusedBusy { busy_for_ms: 0 };
        }

        // Separate previously processed requests from new requests.
        let mut fresh_requests = Vec::new();
        let mut cached_results = Vec::new();

        for request in &matching_requests {
            if let Some(response) = self.cached_response(&request.message_id, now_ms) {
                cached_results.push(response);
            } else {
                fresh_requests.push(request.clone());
            }
        }

        // If a previous request in this batch was already granted,
        // return that original grant instead of creating another lease.
        if let Some(granted) = cached_results
            .iter()
            .find(|response| matches!(response, RequestResult::Granted { .. }))
        {
            return granted.clone();
        }

        // If every request was already processed, return its stored answer.
        if fresh_requests.is_empty() {
            return cached_results
                .into_iter()
                .next()
                .unwrap_or(RequestResult::RefusedBusy { busy_for_ms: 0 });
        }

        // Unknown resources receive a cached refusal.
        let Some(offer) = self.resources.get(&resource_id).cloned() else {
            for request in &fresh_requests {
                self.remember_response(
                    request.message_id.clone(),
                    RequestResult::RefusedUnknown,
                    now_ms,
                );
            }

            return RequestResult::RefusedUnknown;
        };

        let Some(winner) = self.choose_winner(&fresh_requests) else {
            let response = RequestResult::RefusedBusy { busy_for_ms: 0 };

            for request in &fresh_requests {
                self.remember_response(request.message_id.clone(), response.clone(), now_ms);
            }

            return response;
        };

        if winner.quantity > self.available_quantity(resource_id) {
            let response = RequestResult::RefusedBusy { busy_for_ms: 0 };

            for request in &fresh_requests {
                self.remember_response(request.message_id.clone(), response.clone(), now_ms);
            }

            return response;
        }

        let duration_ms = winner.duration_ms.min(offer.max_lease_ms);

        if duration_ms == 0 {
            let response = RequestResult::RefusedBusy { busy_for_ms: 0 };

            for request in &fresh_requests {
                self.remember_response(request.message_id.clone(), response.clone(), now_ms);
            }

            return response;
        }

        // Create exactly one lease for the winning request.
        let lease_id = Uuid::new_v4().to_string();

        let lease = Lease {
            lease_id: lease_id.clone(),
            resource_id,
            holder: winner.client_id,
            quantity: winner.quantity,
            version: 1,
            granted_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(duration_ms),
            holder_urgency: winner.urgency,
            state: LeaseState::Active,
        };

        self.leases.insert(lease_id.clone(), lease);

        let granted_response = RequestResult::Granted {
            lease_id,
            version: 1,
            duration_ms,
        };

        // Cache the grant for the winner and busy refusals for the others.
        for request in &fresh_requests {
            if request.message_id == winner.message_id {
                self.remember_response(
                    request.message_id.clone(),
                    granted_response.clone(),
                    now_ms,
                );
            } else {
                self.remember_response(
                    request.message_id.clone(),
                    RequestResult::RefusedBusy { busy_for_ms: 0 },
                    now_ms,
                );
            }
        }

        granted_response
    }

    /// Return a previously stored response for a duplicate message.

    /// Return a stored response if the message is still within its 2-minute lifetime.
    pub fn cached_response(&mut self, message_id: &str, now_ms: u64) -> Option<RequestResult> {
        let cached = self.processed_messages.get(message_id)?;

        if now_ms.saturating_sub(cached.remembered_at_ms) >= SEEN_MESSAGE_TTL_MS {
            self.processed_messages.remove(message_id);
            return None;
        }

        Some(cached.response.clone())
    }

    /// Store a response and its timestamp for duplicate-message detection.
    pub fn remember_response(&mut self, message_id: String, response: RequestResult, now_ms: u64) {
        // Remove expired entries to prevent the cache growing indefinitely.
        self.processed_messages.retain(|_, cached| {
            now_ms.saturating_sub(cached.remembered_at_ms) < SEEN_MESSAGE_TTL_MS
        });

        self.processed_messages
            .entry(message_id)
            .or_insert(CachedResponse {
                response,
                remembered_at_ms: now_ms,
            });
    }

    /// Renew an active lease if its version is current and no
    /// higher-urgency request is waiting for the same resource.
    ///
    /// Returns the new lease version on success.

    pub fn renew_lease(
        &mut self,
        message_id: &str,
        lease_id: &str,
        version: u64,
        extra_duration_ms: u64,
        waiting_requests: &[ResourceRequest],
        now_ms: u64,
    ) -> Result<u64, &'static str> {
        // Return the original result if this message was already processed.
        if let Some(cached) = self.processed_lease_operations.get(message_id) {
            if now_ms.saturating_sub(cached.remembered_at_ms) < SEEN_MESSAGE_TTL_MS {
                return cached.response;
            }
        }

        // Remove expired operation-cache entries.
        self.processed_lease_operations.retain(|_, cached| {
            now_ms.saturating_sub(cached.remembered_at_ms) < SEEN_MESSAGE_TTL_MS
        });

        let result = (|| {
            let lease = self.leases.get(lease_id).ok_or("lease not found")?;

            if lease.state != LeaseState::Active {
                return Err("lease is not active");
            }

            if lease.version != version {
                return Err("stale lease version");
            }

            if now_ms >= lease.expires_at_ms {
                let lease = self.leases.get_mut(lease_id).unwrap();
                lease.state = LeaseState::Expired;
                lease.version += 1;
                return Err("lease has expired");
            }

            if extra_duration_ms == 0 {
                return Err("renewal duration must be positive");
            }

            let resource_id = lease.resource_id;
            let holder_urgency = lease.holder_urgency;

            let higher_urgency_waiting = waiting_requests.iter().any(|request| {
                request.resource_id == resource_id
                    && request.urgency > holder_urgency
                    && request.urgency <= 10
                    && request.quantity > 0
                    && request.duration_ms > 0
            });

            if higher_urgency_waiting {
                return Err("higher-urgency request is waiting");
            }

            let max_lease_ms = self
                .resources
                .get(&resource_id)
                .ok_or("resource not found")?
                .max_lease_ms;

            let extension = extra_duration_ms.min(max_lease_ms);

            let lease = self.leases.get_mut(lease_id).unwrap();
            lease.expires_at_ms = lease.expires_at_ms.saturating_add(extension);
            lease.version += 1;

            Ok(lease.version)
        })();

        self.processed_lease_operations.insert(
            message_id.to_string(),
            CachedLeaseResponse {
                response: result,
                remembered_at_ms: now_ms,
            },
        );

        result
    }

    /// Release an active lease if its version is current.
    ///
    /// Returns the new lease version on success.

    pub fn release_lease(
        &mut self,
        message_id: &str,
        lease_id: &str,
        version: u64,
        now_ms: u64,
    ) -> Result<u64, &'static str> {
        // Return the original result if this message was already processed.
        if let Some(cached) = self.processed_lease_operations.get(message_id) {
            if now_ms.saturating_sub(cached.remembered_at_ms) < SEEN_MESSAGE_TTL_MS {
                return cached.response;
            }
        }

        // Remove expired operation-cache entries.
        self.processed_lease_operations.retain(|_, cached| {
            now_ms.saturating_sub(cached.remembered_at_ms) < SEEN_MESSAGE_TTL_MS
        });

        let result = (|| {
            let lease = self.leases.get(lease_id).ok_or("lease not found")?;

            if lease.state != LeaseState::Active {
                return Err("lease is not active");
            }

            if lease.version != version {
                return Err("stale lease version");
            }

            if now_ms >= lease.expires_at_ms {
                let lease = self.leases.get_mut(lease_id).unwrap();
                lease.state = LeaseState::Expired;
                lease.version += 1;
                return Err("lease has expired");
            }

            let lease = self.leases.get_mut(lease_id).unwrap();

            lease.state = LeaseState::Released;
            lease.version += 1;

            Ok(lease.version)
        })();

        self.processed_lease_operations.insert(
            message_id.to_string(),
            CachedLeaseResponse {
                response: result,
                remembered_at_ms: now_ms,
            },
        );

        result
    }
    /// Record an action attempted with an outdated lease version.
    pub fn mark_action_in_reconciliation(
        &mut self,
        lease_id: &str,
        attempted_version: u64,
        action: LeaseAction,
        now_ms: u64,
    ) -> Result<(), &'static str> {
        let lease = self.leases.get(lease_id).ok_or("lease not found")?;
        let current_version = lease.version;

        if attempted_version >= current_version {
            return Err("action version is not stale");
        }

        let lease = self.leases.get_mut(lease_id).unwrap();
        lease.state = LeaseState::InReconciliation;

        self.reconciliation_records.push(ReconciliationRecord {
            lease_id: lease_id.to_string(),
            attempted_version,
            current_version,
            action,
            recorded_at_ms: now_ms,
        });

        Ok(())
    }
    /// Return all recorded reconciliation cases.
    pub fn reconciliation_records(&self) -> &[ReconciliationRecord] {
        &self.reconciliation_records
    }
    /// Expire all active leases whose owner-clock deadline has passed.
    ///
    /// Returns the IDs of leases that expired.
    /// Get a lease by its ID.
    pub fn get_lease(&self, lease_id: &str) -> Option<&Lease> {
        self.leases.get(lease_id)
    }
    pub fn expire_leases(&mut self, now_ms: u64) -> Vec<String> {
        let mut expired = Vec::new();

        for lease in self.leases.values_mut() {
            if lease.state == LeaseState::Active && now_ms >= lease.expires_at_ms {
                lease.state = LeaseState::Expired;
                lease.version += 1;
                expired.push(lease.lease_id.clone());
            }
        }

        expired
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_request(
        message_id: &str,
        client_id: u32,
        urgency: u8,
        created_at_ms: u64,
    ) -> ResourceRequest {
        ResourceRequest {
            message_id: message_id.to_string(),
            client_id,
            resource_id: 1,
            quantity: 1,
            urgency,
            duration_ms: 5_000,
            created_at_ms,
        }
    }

    fn test_manager() -> LeaseManager {
        let mut manager = LeaseManager::new();

        manager.add_resource(ResourceOffer {
            resource_id: 1,
            total_quantity: 2,
            max_lease_ms: DEFAULT_LEASE_MS,
        });

        manager
    }

    #[test]
    fn higher_urgency_request_wins() {
        let manager = test_manager();

        let requests = vec![
            test_request("msg-1", 1001, 5, 100),
            test_request("msg-2", 1002, 9, 200),
        ];

        let winner = manager.choose_winner(&requests).unwrap();

        assert_eq!(winner.client_id, 1002);
    }

    #[test]
    fn earlier_request_wins_when_urgency_is_equal() {
        let manager = test_manager();

        let requests = vec![
            test_request("msg-1", 1001, 8, 200),
            test_request("msg-2", 1002, 8, 100),
        ];

        let winner = manager.choose_winner(&requests).unwrap();

        assert_eq!(winner.client_id, 1002);
    }

    #[test]
    fn renewal_increments_lease_version() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let new_version = manager
            .renew_lease("renew-1", &lease_id, 1, 2_000, &[], 2_000)
            .unwrap();

        assert_eq!(new_version, 2);

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.version, 2);
        assert_eq!(lease.expires_at_ms, 8_000);
    }

    #[test]
    fn release_lease_marks_it_released_and_frees_resource() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        assert_eq!(manager.available_quantity(1), 1);

        let new_version = manager
            .release_lease("release-1", &lease_id, 1, 2_000)
            .unwrap();

        assert_eq!(new_version, 2);

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::Released);
        assert_eq!(lease.version, 2);

        assert_eq!(manager.available_quantity(1), 2);
    }

    #[test]
    fn duplicate_renewal_message_does_not_renew_twice() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);
        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let first = manager.renew_lease("renew-duplicate", &lease_id, 1, 2_000, &[], 2_000);

        let retry = manager.renew_lease("renew-duplicate", &lease_id, 1, 2_000, &[], 3_000);

        assert_eq!(first, Ok(2));
        assert_eq!(retry, first);

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.version, 2);
        assert_eq!(lease.expires_at_ms, 8_000);
    }

    #[test]
    fn duplicate_release_message_does_not_release_twice() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);
        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let first = manager.release_lease("release-duplicate", &lease_id, 1, 2_000);

        let retry = manager.release_lease("release-duplicate", &lease_id, 1, 3_000);

        assert_eq!(first, Ok(2));
        assert_eq!(retry, first);

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::Released);
        assert_eq!(lease.version, 2);
        assert_eq!(manager.available_quantity(1), 2);
    }

    #[test]
    fn stale_release_does_not_change_lease() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        // Version 2 is incorrect; the current version is 1.
        let result = manager.release_lease("release-stale", &lease_id, 2, 2_000);

        assert!(result.is_err());

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::Active);
        assert_eq!(lease.version, 1);
        assert_eq!(manager.available_quantity(1), 1);
    }
    #[test]
    fn higher_urgency_waiting_request_blocks_renewal() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 5, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let waiting = test_request("msg-2", 1002, 9, 200);

        let result = manager.renew_lease("renew-blocked", &lease_id, 1, 2_000, &[waiting], 2_000);

        assert!(result.is_err());
    }

    #[test]
    fn expired_lease_releases_resource_quantity() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        assert_eq!(manager.available_quantity(1), 1);

        let expired = manager.expire_leases(6_000);

        assert_eq!(expired, vec![lease_id.clone()]);
        assert_eq!(manager.available_quantity(1), 2);

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::Expired);
        assert_eq!(lease.version, 2);
    }

    #[test]
    fn duplicate_message_returns_cached_response() {
        let mut manager = test_manager();

        let response = RequestResult::RefusedUnknown;

        manager.remember_response("message-1".to_string(), response.clone(), 1_000);

        let cached = manager.cached_response("message-1", 2_000);

        assert_eq!(cached, Some(response));
    }

    #[test]
    fn cached_message_expires_after_two_minutes() {
        let mut manager = test_manager();

        let response = RequestResult::RefusedUnknown;

        manager.remember_response("message-1".to_string(), response, 1_000);

        // Still valid before 120 seconds have passed.
        assert!(manager.cached_response("message-1", 120_999).is_some());

        // Expired exactly 120 seconds after being remembered.
        assert!(manager.cached_response("message-1", 121_000).is_none());
    }

    #[test]
    fn lower_client_id_wins_when_urgency_and_time_are_equal() {
        let manager = test_manager();

        let requests = vec![
            test_request("msg-1", 1005, 8, 100),
            test_request("msg-2", 1002, 8, 100),
            test_request("msg-3", 1003, 8, 100),
        ];

        let winner = manager.choose_winner(&requests).unwrap();

        assert_eq!(winner.client_id, 1002);
    }

    #[test]
    fn duplicate_resource_request_does_not_create_another_lease() {
        let mut manager = test_manager();

        let request = test_request("same-message-id", 1001, 8, 100);

        let first_result = manager.decide_requests(1, &[request.clone()], 1_000);

        let second_result = manager.decide_requests(1, &[request], 2_000);

        assert_eq!(first_result, second_result);

        // Only one unit should be leased, not two.
        assert_eq!(manager.available_quantity(1), 1);

        // The original lease should still be version 1.
        if let RequestResult::Granted {
            lease_id, version, ..
        } = first_result
        {
            assert_eq!(version, 1);
            assert_eq!(manager.get_lease(&lease_id).unwrap().version, 1);
        } else {
            panic!("expected a granted lease");
        }
    }
    #[test]
    fn stale_action_moves_lease_into_reconciliation() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let available_before = manager.available_quantity(1);

        let result =
            manager.mark_action_in_reconciliation(&lease_id, 0, LeaseAction::UseResource, 2_000);

        assert!(result.is_ok());

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::InReconciliation);
        assert_eq!(lease.version, 1);

        let records = manager.reconciliation_records();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].lease_id, lease_id);
        assert_eq!(records[0].attempted_version, 0);
        assert_eq!(records[0].current_version, 1);
        assert_eq!(records[0].action, LeaseAction::UseResource);
        assert_eq!(records[0].recorded_at_ms, 2_000);

        assert_eq!(manager.available_quantity(1), available_before);
    }

    #[test]
    fn invalid_reconciliation_version_is_rejected() {
        let mut manager = test_manager();

        let request = test_request("msg-1", 1001, 7, 100);

        let result = manager.decide_requests(1, &[request], 1_000);

        let lease_id = match result {
            RequestResult::Granted { lease_id, .. } => lease_id,
            _ => panic!("expected a granted lease"),
        };

        let result =
            manager.mark_action_in_reconciliation(&lease_id, 1, LeaseAction::UseResource, 2_000);

        assert!(result.is_err());

        let lease = manager.get_lease(&lease_id).unwrap();

        assert_eq!(lease.state, LeaseState::Active);
        assert_eq!(lease.version, 1);
        assert!(manager.reconciliation_records().is_empty());
    }
}
