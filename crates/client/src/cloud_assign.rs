//! Sends lease records to the cloud and reads them back (P2, using P4's calls).
//!
//! `Directory.UpdateAssignment` is already served. There is no separate sender to borrow:
//! this client calls that RPC on each node. `Assignments.AuditAssignments` is used for recovery
//! so a newer release or expiry record can defeat a stale active copy.

use std::future::Future;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::pb::{self, assignments_client::AssignmentsClient, directory_client::DirectoryClient};
use tonic::transport::{Channel, Endpoint};

const MIN_RECOVERY_RESPONSES: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushFailure {
    pub address: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushResult {
    pub configured_destinations: usize,
    pub distinct_destinations: usize,
    pub successful_acknowledgements: usize,
    pub failed_destinations: Vec<PushFailure>,
    pub quorum_reached: bool,
    pub superseded: bool,
}

impl PushResult {
    fn update_quorum(&mut self) {
        self.quorum_reached = self.configured_destinations == 3
            && self.distinct_destinations == 3
            && self.successful_acknowledgements >= 2;
    }
}

#[derive(Clone, Copy)]
struct LatestUpdate {
    version: u64,
    active: bool,
}

#[derive(Default, Clone)]
struct RetryState(Arc<Mutex<HashMap<String, LatestUpdate>>>);

impl RetryState {
    fn mark(&self, update: &pb::AssignmentUpdate) -> bool {
        let mut latest = self.0.lock().unwrap();
        if latest.get(&update.lease_id).is_some_and(|sent| sent.version > update.version) {
            return false;
        }
        latest.insert(
            update.lease_id.clone(),
            LatestUpdate {
                version: update.version,
                active: update.state == pb::LeaseState::Active as i32,
            },
        );
        true
    }

    fn can_retry(&self, update: &pb::AssignmentUpdate) -> bool {
        self.0.lock().unwrap().get(&update.lease_id).is_some_and(|latest| {
            latest.version == update.version && latest.active && update.state == pb::LeaseState::Active as i32
        })
    }
}

#[derive(Clone)]
struct Destination {
    address: String,
    channel: Channel,
}

/// Reuses one lazy channel per configured cloud node for all lease reports.
#[derive(Clone)]
pub struct AssignmentSender {
    addresses: Arc<Vec<String>>,
    destinations: Arc<Vec<Destination>>,
    retry_state: RetryState,
    lease_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
}

impl AssignmentSender {
    pub fn new(addresses: &[String]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut destinations = Vec::new();
        for address in addresses {
            if destinations.iter().any(|destination: &Destination| destination.address == *address) {
                continue;
            }
            let endpoint = Endpoint::from_shared(format!("http://{address}"))?
                .connect_timeout(Duration::from_millis(400))
                .timeout(Duration::from_millis(800));
            destinations.push(Destination { address: address.clone(), channel: endpoint.connect_lazy() });
        }
        Ok(Self {
            addresses: Arc::new(addresses.to_vec()),
            destinations: Arc::new(destinations),
            retry_state: RetryState::default(),
            lease_locks: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub async fn push_assignment(&self, update: pb::AssignmentUpdate) -> PushResult {
        let lock = self.lease_lock(&update.lease_id);
        let _guard = lock.lock().await;
        if !self.retry_state.mark(&update) {
            return PushResult {
                configured_destinations: self.addresses.len(),
                distinct_destinations: self.destinations.len(),
                successful_acknowledgements: 0,
                failed_destinations: Vec::new(),
                quorum_reached: false,
                superseded: true,
            };
        }

        let destinations = self.destinations.clone();
        push_assignment_with(&self.addresses, update, move |address, update| {
            let destinations = destinations.clone();
            async move { send_reused(&destinations, &address, update).await }
        })
        .await
    }

    /// Retries only failed nodes while this is still the newest active lease version.
    pub async fn retry_assignment(&self, result: &mut PushResult, update: pb::AssignmentUpdate) -> bool {
        let lock = self.lease_lock(&update.lease_id);
        let _guard = lock.lock().await;
        if !self.retry_state.can_retry(&update) {
            result.failed_destinations.clear();
            return false;
        }

        let destinations = self.destinations.clone();
        retry_assignment_with(result, update.clone(), move |address, update| {
            let destinations = destinations.clone();
            async move { send_reused(&destinations, &address, update).await }
        })
        .await;
        self.retry_state.can_retry(&update)
    }

    fn lease_lock(&self, lease_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.lease_locks.lock().unwrap();
        locks.entry(lease_id.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
    }
}

pub fn spawn_retries<F>(
    sender: AssignmentSender,
    mut result: PushResult,
    update: pb::AssignmentUpdate,
    lease_is_active: F,
) where
    F: Fn() -> bool + Send + Sync + 'static,
{
    if result.superseded
        || result.failed_destinations.is_empty()
        || update.state != pb::LeaseState::Active as i32
    {
        return;
    }
    let lease_is_active = Arc::new(lease_is_active);
    tokio::spawn(async move {
        while !result.failed_destinations.is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if !lease_is_active() {
                break;
            }
            let had_quorum = result.quorum_reached;
            if !sender.retry_assignment(&mut result, update.clone()).await {
                break;
            }
            if !had_quorum && result.quorum_reached {
                eprintln!(
                    "INFO assignment update quorum reached after retry lease={} v{} acknowledgements={}/3",
                    update.lease_id, update.version, result.successful_acknowledgements
                );
            }
            for failure in &result.failed_destinations {
                eprintln!(
                    "WARN assignment update retry lease={} v{} node={} failed: {}",
                    update.lease_id, update.version, failure.address, failure.reason
                );
            }
        }
    });
}

async fn send_reused(destinations: &[Destination], address: &str, update: pb::AssignmentUpdate) -> Result<(), String> {
    let Some(destination) = destinations.iter().find(|destination| destination.address == address) else {
        return Err(format!("unconfigured assignment destination {address}"));
    };
    let mut client = DirectoryClient::new(destination.channel.clone());
    tokio::time::timeout(Duration::from_millis(800), client.update_assignment(update))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoverySnapshot {
    pub active_assignments: Vec<pb::AssignmentUpdate>,
    pub answered_nodes: usize,
    pub failed_nodes: Vec<PushFailure>,
    pub conflicting_leases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryError {
    pub answered_nodes: usize,
    pub required_nodes: usize,
    pub failed_nodes: Vec<PushFailure>,
}

impl std::fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "assignment audit quorum not reached: {}/{} successful responses",
            self.answered_nodes, self.required_nodes
        )
    }
}

impl std::error::Error for RecoveryError {}

/// Sends to each distinct configured address once. An RPC OK means accepted in memory, not
/// persisted in S3.
pub async fn push_assignment(addrs: &[String], update: pb::AssignmentUpdate) -> PushResult {
    push_assignment_with(addrs, update, |addr, update| async move {
        send_one(&addr, update).await
    })
    .await
}

async fn push_assignment_with<F, Fut>(
    addrs: &[String],
    update: pb::AssignmentUpdate,
    mut send: F,
) -> PushResult
where
    F: FnMut(String, pb::AssignmentUpdate) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let mut destinations = Vec::with_capacity(addrs.len());
    for addr in addrs {
        if !destinations.contains(addr) {
            destinations.push(addr.clone());
        }
    }

    let mut result = PushResult {
        configured_destinations: addrs.len(),
        distinct_destinations: destinations.len(),
        successful_acknowledgements: 0,
        failed_destinations: Vec::new(),
        quorum_reached: false,
        superseded: false,
    };
    for addr in destinations {
        match send(addr.clone(), update.clone()).await {
            Ok(()) => result.successful_acknowledgements += 1,
            Err(reason) => result
                .failed_destinations
                .push(PushFailure { address: addr, reason }),
        }
    }
    result.update_quorum();
    result
}

pub async fn retry_assignment(result: &mut PushResult, update: pb::AssignmentUpdate) {
    retry_assignment_with(result, update, |addr, update| async move {
        send_one(&addr, update).await
    })
    .await;
}

async fn retry_assignment_with<F, Fut>(
    result: &mut PushResult,
    update: pb::AssignmentUpdate,
    mut send: F,
) where
    F: FnMut(String, pb::AssignmentUpdate) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    if update.state != pb::LeaseState::Active as i32 {
        return;
    }
    let failures = std::mem::take(&mut result.failed_destinations);
    for failure in failures {
        match send(failure.address.clone(), update.clone()).await {
            Ok(()) => result.successful_acknowledgements += 1,
            Err(reason) => result.failed_destinations.push(PushFailure {
                address: failure.address,
                reason,
            }),
        }
    }
    result.update_quorum();
}

async fn send_one(addr: &str, update: pb::AssignmentUpdate) -> Result<(), String> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .map_err(|e| e.to_string())?
        .connect_timeout(Duration::from_millis(400))
        .timeout(Duration::from_millis(800));
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    let mut client = DirectoryClient::new(channel);
    tokio::time::timeout(Duration::from_millis(800), client.update_assignment(update))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Queries every configured node. Two ready, complete audits are required; an empty audit is
/// accepted only when returned by a ready node.
pub async fn load_for_recovery(
    addrs: &[String],
    owner: u32,
) -> Result<RecoverySnapshot, RecoveryError> {
    let mut responses = Vec::with_capacity(addrs.len());
    for addr in addrs {
        responses.push((addr.clone(), load_one(addr, owner).await));
    }
    recovery_from_responses(responses, owner)
}

async fn load_one(addr: &str, owner: u32) -> Result<Vec<pb::AssignmentUpdate>, String> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .map_err(|e| e.to_string())?
        .connect_timeout(Duration::from_millis(400))
        .timeout(Duration::from_millis(800));
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    let mut client = AssignmentsClient::new(channel);
    let reply = tokio::time::timeout(
        Duration::from_millis(800),
        client.audit_assignments(pb::AuditAssignmentsRequest { owner }),
    )
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())?;
    Ok(reply.into_inner().records)
}

fn recovery_from_responses(
    responses: Vec<(String, Result<Vec<pb::AssignmentUpdate>, String>)>,
    owner: u32,
) -> Result<RecoverySnapshot, RecoveryError> {
    let mut answered_nodes = 0;
    let mut failed_nodes = Vec::new();
    let mut records = Vec::new();
    for (address, response) in responses {
        match response {
            Ok(node_records) => match validate_node_records(&node_records, owner) {
                Ok(()) => {
                    answered_nodes += 1;
                    records.extend(node_records);
                }
                Err(reason) => failed_nodes.push(PushFailure { address, reason }),
            },
            Err(reason) => failed_nodes.push(PushFailure { address, reason }),
        }
    }
    if answered_nodes < MIN_RECOVERY_RESPONSES {
        return Err(RecoveryError {
            answered_nodes,
            required_nodes: MIN_RECOVERY_RESPONSES,
            failed_nodes,
        });
    }

    let (active_assignments, conflicting_leases) = merge_latest_active(records, owner);
    Ok(RecoverySnapshot {
        active_assignments,
        answered_nodes,
        failed_nodes,
        conflicting_leases,
    })
}

fn validate_node_records(records: &[pb::AssignmentUpdate], owner: u32) -> Result<(), String> {
    let mut lease_ids = std::collections::HashSet::with_capacity(records.len());
    for record in records {
        if record.owner != owner {
            return Err(format!(
                "audit returned lease {} for owner {}, expected {}",
                record.lease_id, record.owner, owner
            ));
        }
        if record.lease_id.is_empty() {
            return Err("audit returned a record with an empty lease_id".into());
        }
        if record.version == 0 {
            return Err(format!(
                "audit returned lease {} with version 0",
                record.lease_id
            ));
        }
        let state = pb::LeaseState::try_from(record.state).map_err(|_| {
            format!(
                "audit returned lease {} with unknown state {}",
                record.lease_id, record.state
            )
        })?;
        if state == pb::LeaseState::Unspecified {
            return Err(format!(
                "audit returned lease {} with unspecified state",
                record.lease_id
            ));
        }
        if !lease_ids.insert(record.lease_id.as_str()) {
            return Err(format!(
                "audit returned duplicate lease_id {}",
                record.lease_id
            ));
        }
    }
    Ok(())
}

#[derive(Clone)]
struct AssignmentCandidate {
    record: pb::AssignmentUpdate,
    conflicting: bool,
}

fn merge_latest_active(
    records: Vec<pb::AssignmentUpdate>,
    owner: u32,
) -> (Vec<pb::AssignmentUpdate>, Vec<String>) {
    let mut latest = std::collections::HashMap::<String, AssignmentCandidate>::new();
    for record in records {
        if record.owner != owner || record.lease_id.is_empty() || record.version == 0 {
            continue;
        }
        match latest.get_mut(&record.lease_id) {
            Some(candidate) if record.version < candidate.record.version => {}
            Some(candidate) if record.version == candidate.record.version => {
                if !same_assignment(&candidate.record, &record) {
                    candidate.conflicting = true;
                }
            }
            _ => {
                latest.insert(
                    record.lease_id.clone(),
                    AssignmentCandidate {
                        record,
                        conflicting: false,
                    },
                );
            }
        }
    }

    let mut active_assignments = Vec::new();
    let mut conflicting_leases = Vec::new();
    for (lease_id, candidate) in latest {
        if candidate.conflicting {
            conflicting_leases.push(lease_id);
        } else if candidate.record.state == pb::LeaseState::Active as i32 {
            active_assignments.push(candidate.record);
        }
    }
    active_assignments.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
    conflicting_leases.sort();
    (active_assignments, conflicting_leases)
}

fn same_assignment(a: &pb::AssignmentUpdate, b: &pb::AssignmentUpdate) -> bool {
    a.lease_id == b.lease_id
        && a.resource_id == b.resource_id
        && a.owner == b.owner
        && a.holder == b.holder
        && a.incident_id == b.incident_id
        && a.version == b.version
        && a.state == b.state
        && a.created_at_ms == b.created_at_ms
        && a.expires_at_ms == b.expires_at_ms
        && a.units.max(1) == b.units.max(1)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn record(version: u64, state: pb::LeaseState) -> pb::AssignmentUpdate {
        record_with_units(version, state, 1)
    }

    fn record_with_units(
        version: u64,
        state: pb::LeaseState,
        units: u32,
    ) -> pb::AssignmentUpdate {
        pb::AssignmentUpdate {
            lease_id: "lease-a".into(),
            owner: 10_001,
            version,
            state: state as i32,
            units,
            ..Default::default()
        }
    }

    #[test]
    fn retry_state_stops_old_versions_and_terminal_leases() {
        let state = RetryState::default();
        let active = record(1, pb::LeaseState::Active);
        assert!(state.mark(&active));
        assert!(state.can_retry(&active));

        let newer = record(2, pb::LeaseState::Active);
        assert!(state.mark(&newer));
        assert!(!state.can_retry(&active), "a newer version supersedes the older retry");
        assert!(state.can_retry(&newer));

        let expired = record(3, pb::LeaseState::Expired);
        assert!(state.mark(&expired));
        assert!(!state.can_retry(&newer), "terminal state stops retries of the previous active version");
        assert!(!state.can_retry(&expired), "ended leases are not retried");
    }

    #[test]
    fn recovery_selects_the_highest_version_across_nodes() {
        let merged = recovery_from_responses(
            vec![
                ("node1".into(), Ok(vec![record(1, pb::LeaseState::Active)])),
                ("node2".into(), Ok(vec![record(3, pb::LeaseState::Active)])),
                ("node3".into(), Ok(vec![record(2, pb::LeaseState::Active)])),
            ],
            10_001,
        )
        .unwrap();
        assert_eq!(merged.active_assignments.len(), 1);
        assert_eq!(
            (
                merged.active_assignments[0].lease_id.as_str(),
                merged.active_assignments[0].version
            ),
            ("lease-a", 3)
        );
    }

    #[test]
    fn released_and_expired_tombstones_override_older_active_records_in_any_order() {
        for state in [pb::LeaseState::Released, pb::LeaseState::Expired] {
            for records in [
                vec![record(1, pb::LeaseState::Active), record(2, state)],
                vec![record(2, state), record(1, pb::LeaseState::Active)],
            ] {
                let merged = merge_latest_active(records, 10_001);
                assert!(
                    merged.0.is_empty(),
                    "a version-2 {state:?} tombstone must win"
                );
                assert!(merged.1.is_empty());
            }
        }
    }

    #[test]
    fn same_version_duplicates_are_idempotent_but_conflicting_records_fail_closed() {
        let duplicate = recovery_from_responses(
            vec![
                ("node1".into(), Ok(vec![record(2, pb::LeaseState::Active)])),
                ("node2".into(), Ok(vec![record(2, pb::LeaseState::Active)])),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap();
        assert_eq!(duplicate.active_assignments.len(), 1);
        assert!(duplicate.conflicting_leases.is_empty());

        let conflict = recovery_from_responses(
            vec![
                ("node1".into(), Ok(vec![record(2, pb::LeaseState::Active)])),
                ("node2".into(), Ok(vec![record(2, pb::LeaseState::Released)])),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap();
        assert!(conflict.active_assignments.is_empty());
        assert_eq!(conflict.conflicting_leases, vec!["lease-a".to_string()]);
    }

    #[test]
    fn same_version_quantity_conflicts_are_detected_and_legacy_zero_equals_one() {
        let conflict = recovery_from_responses(
            vec![
                (
                    "node1".into(),
                    Ok(vec![record_with_units(2, pb::LeaseState::Active, 3)]),
                ),
                (
                    "node2".into(),
                    Ok(vec![record_with_units(2, pb::LeaseState::Active, 2)]),
                ),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap();
        assert!(conflict.active_assignments.is_empty());
        assert_eq!(conflict.conflicting_leases, vec!["lease-a".to_string()]);

        let legacy_equivalent = recovery_from_responses(
            vec![
                (
                    "node1".into(),
                    Ok(vec![record_with_units(2, pb::LeaseState::Active, 0)]),
                ),
                (
                    "node2".into(),
                    Ok(vec![record_with_units(2, pb::LeaseState::Active, 1)]),
                ),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap();
        assert_eq!(legacy_equivalent.active_assignments.len(), 1);
        assert!(legacy_equivalent.conflicting_leases.is_empty());
    }

    #[test]
    fn highest_version_wins_independently_of_quantity() {
        let merged = merge_latest_active(
            vec![
                record_with_units(4, pb::LeaseState::Active, 1),
                record_with_units(3, pb::LeaseState::Active, 5),
            ],
            10_001,
        );
        assert_eq!(merged.0.len(), 1);
        assert_eq!(merged.0[0].version, 4);
        assert_eq!(merged.0[0].units, 1);
        assert!(merged.1.is_empty());
    }

    #[test]
    fn recovery_requires_two_successful_responses_from_three_nodes() {
        let none = recovery_from_responses(
            vec![
                ("node1".into(), Err("offline".into())),
                ("node2".into(), Err("timeout".into())),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap_err();
        assert_eq!(none.answered_nodes, 0);
        assert_eq!(none.failed_nodes.len(), 3);

        let one = recovery_from_responses(
            vec![
                ("node1".into(), Ok(Vec::new())),
                ("node2".into(), Err("timeout".into())),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap_err();
        assert_eq!(one.answered_nodes, 1);
        assert_eq!(one.failed_nodes.len(), 2);

        let two = recovery_from_responses(
            vec![
                ("node1".into(), Ok(Vec::new())),
                ("node2".into(), Ok(Vec::new())),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        )
        .unwrap();
        assert_eq!(two.answered_nodes, 2);
        assert!(two.active_assignments.is_empty());
        assert_eq!(two.failed_nodes.len(), 1);

        let three = recovery_from_responses(
            vec![
                ("node1".into(), Ok(Vec::new())),
                ("node2".into(), Ok(Vec::new())),
                ("node3".into(), Ok(Vec::new())),
            ],
            10_001,
        )
        .unwrap();
        assert_eq!(three.answered_nodes, 3);
        assert!(three.failed_nodes.is_empty());
    }

    #[test]
    fn malformed_or_incomplete_audits_do_not_count_as_successful_empty_responses() {
        let mut malformed = record(1, pb::LeaseState::Active);
        malformed.lease_id.clear();
        let result = recovery_from_responses(
            vec![
                ("node1".into(), Ok(Vec::new())),
                ("node2".into(), Ok(vec![malformed])),
                ("node3".into(), Err("unavailable".into())),
            ],
            10_001,
        );
        let error = result.unwrap_err();
        assert_eq!(error.answered_nodes, 1);
        assert_eq!(error.failed_nodes.len(), 2);

        let mut unknown_state = record(1, pb::LeaseState::Active);
        unknown_state.state = i32::MAX;
        assert!(validate_node_records(&[unknown_state], 10_001).is_err());
        assert!(validate_node_records(&[record(0, pb::LeaseState::Active)], 10_001).is_err());
        assert!(validate_node_records(&[record(1, pb::LeaseState::Unspecified)], 10_001).is_err());
        assert!(validate_node_records(&[record(1, pb::LeaseState::Active)], 10_002).is_err());
        assert!(
            validate_node_records(
                &[
                    record(1, pb::LeaseState::Active),
                    record(1, pb::LeaseState::Active)
                ],
                10_001
            )
            .is_err()
        );
    }

    #[test]
    fn tombstones_from_one_node_defeat_older_active_records_from_another() {
        for state in [pb::LeaseState::Released, pb::LeaseState::Expired] {
            let result = recovery_from_responses(
                vec![
                    ("node1".into(), Ok(vec![record(1, pb::LeaseState::Active)])),
                    ("node2".into(), Ok(vec![record(2, state)])),
                    ("node3".into(), Err("unavailable".into())),
                ],
                10_001,
            )
            .unwrap();
            assert!(result.active_assignments.is_empty());
            assert!(result.conflicting_leases.is_empty());
        }
    }

    #[tokio::test]
    async fn assignment_sender_reports_three_successful_acknowledgements() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let result = push_assignment_with(&addrs, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async { Ok(()) }
            }
        })
        .await;
        assert_eq!(*observed.lock().unwrap(), vec!["node1", "node2", "node3"]);
        assert_eq!(result.configured_destinations, 3);
        assert_eq!(result.distinct_destinations, 3);
        assert_eq!(result.successful_acknowledgements, 3);
        assert!(result.failed_destinations.is_empty());
        assert!(result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_reaches_quorum_and_retries_the_remaining_failure() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut result = push_assignment_with(&addrs, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async move {
                    if address == "node3" {
                        Err("unavailable".into())
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await;
        assert_eq!(result.successful_acknowledgements, 2);
        assert_eq!(result.failed_destinations.len(), 1);
        assert_eq!(result.failed_destinations[0].address, "node3");
        assert!(result.quorum_reached);

        observed.lock().unwrap().clear();
        retry_assignment_with(&mut result, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async { Ok(()) }
            }
        })
        .await;
        assert_eq!(*observed.lock().unwrap(), vec!["node3"]);
        assert_eq!(result.successful_acknowledgements, 3);
        assert!(result.failed_destinations.is_empty());
        assert!(result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_does_not_reach_quorum_with_one_acknowledgement() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let result = push_assignment_with(
            &addrs,
            record(1, pb::LeaseState::Active),
            |address, _| async move {
                if address == "node1" {
                    Ok(())
                } else {
                    Err("unavailable".into())
                }
            },
        )
        .await;
        assert_eq!(result.successful_acknowledgements, 1);
        assert_eq!(result.failed_destinations.len(), 2);
        assert!(!result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_does_not_reach_quorum_when_all_nodes_fail() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let result =
            push_assignment_with(&addrs, record(1, pb::LeaseState::Active), |_, _| async {
                Err("unavailable".into())
            })
            .await;
        assert_eq!(result.successful_acknowledgements, 0);
        assert_eq!(result.failed_destinations.len(), 3);
        assert!(!result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_retries_only_failed_destinations() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let result = push_assignment_with(
            &addrs,
            record(1, pb::LeaseState::Active),
            |address, _| async move {
                if address == "node1" {
                    Ok(())
                } else {
                    Err("unavailable".into())
                }
            },
        )
        .await;
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut result = result;
        retry_assignment_with(&mut result, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async move {
                    if address == "node2" {
                        Err("still unavailable".into())
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await;
        assert_eq!(*observed.lock().unwrap(), vec!["node2", "node3"]);
        assert_eq!(result.successful_acknowledgements, 2);
        assert_eq!(result.failed_destinations.len(), 1);
        assert_eq!(result.failed_destinations[0].address, "node2");
        assert!(result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_never_reaches_quorum_with_fewer_than_three_destinations() {
        let addrs = vec!["node1".into(), "node2".into()];
        let result =
            push_assignment_with(&addrs, record(1, pb::LeaseState::Active), |_, _| async {
                Ok(())
            })
            .await;
        assert_eq!(result.configured_destinations, 2);
        assert_eq!(result.distinct_destinations, 2);
        assert_eq!(result.successful_acknowledgements, 2);
        assert!(!result.quorum_reached);
    }

    #[tokio::test]
    async fn assignment_sender_never_reaches_quorum_with_duplicate_destinations() {
        let addrs = vec!["node1".into(), "node2".into(), "node2".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let result = push_assignment_with(&addrs, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async { Ok(()) }
            }
        })
        .await;
        assert_eq!(result.configured_destinations, 3);
        assert_eq!(result.distinct_destinations, 2);
        assert_eq!(*observed.lock().unwrap(), vec!["node1", "node2"]);
        assert_eq!(result.successful_acknowledgements, 2);
        assert!(!result.quorum_reached);
    }

    #[tokio::test]
    async fn expired_assignment_sender_does_not_retry_a_terminal_update() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut result = push_assignment_with(&addrs, record(2, pb::LeaseState::Expired), {
            let observed = observed.clone();
            move |address, update| {
                observed
                    .lock()
                    .unwrap()
                    .push((address.clone(), update.state));
                async move {
                    if address == "node2" {
                        Err("connection refused".into())
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await;
        assert!(result.quorum_reached);
        observed.lock().unwrap().clear();
        retry_assignment_with(&mut result, record(2, pb::LeaseState::Expired), {
            let observed = observed.clone();
            move |address, update| {
                observed
                    .lock()
                    .unwrap()
                    .push((address.clone(), update.state));
                async { Ok(()) }
            }
        })
        .await;
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(result.successful_acknowledgements, 2);
        assert_eq!(result.failed_destinations.len(), 1);
        assert!(result.quorum_reached);
    }

    #[tokio::test]
    async fn owner_expiry_update_uses_the_sender_but_is_not_retried_after_lease_end() {
        use std::time::{Duration, Instant};

        let owner = crate::owner::TempOwner::new(&[pb::Offer {
            resource_id: 7,
            owner: 10_001,
            quantity: 1,
            available: true,
            lease_ms: 10,
            ..Default::default()
        }]);
        let started = Instant::now();
        let grant = owner.request(
            &pb::ResourceRequest {
                message_id: "request".into(),
                from: 10_002,
                resource_id: 7,
                quantity: 1,
                duration_ms: 10,
                ..Default::default()
            },
            started,
        );
        assert_eq!(grant.status, pb::ResourceStatus::Granted as i32);
        assert_eq!(
            owner.expire(started + Duration::from_millis(10))[0].version,
            2
        );

        let expired = owner
            .take_updates()
            .into_iter()
            .find(|update| update.state == pb::LeaseState::Expired as i32)
            .expect("owner expiry queues an EXPIRED assignment update");
        assert_eq!((expired.owner, expired.version), (10_001, 2));

        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut result = push_assignment_with(&addrs, expired.clone(), {
            let observed = observed.clone();
            move |address, update| {
                observed
                    .lock()
                    .unwrap()
                    .push((address.clone(), update.state));
                async move {
                    if address == "node3" {
                        Err("connection refused".into())
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await;
        assert!(result.quorum_reached);
        assert_eq!(result.failed_destinations[0].address, "node3");

        observed.lock().unwrap().clear();
        retry_assignment_with(&mut result, expired, {
            let observed = observed.clone();
            move |address, update| {
                observed
                    .lock()
                    .unwrap()
                    .push((address.clone(), update.state));
                async { Ok(()) }
            }
        })
        .await;
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(result.successful_acknowledgements, 2);
        assert_eq!(result.failed_destinations.len(), 1);
    }
}
