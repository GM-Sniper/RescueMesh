//! Sends lease records to the cloud and reads them back (P2, using P4's calls).
//!
//! `Directory.UpdateAssignment` is already served. There is no separate sender to borrow:
//! this client calls that RPC on each node. `Assignments.AuditAssignments` is used for recovery
//! so a newer release or expiry record can defeat a stale active copy.

use std::future::Future;
use std::time::Duration;

use common::pb::{self, assignments_client::AssignmentsClient, directory_client::DirectoryClient};
use tonic::transport::Endpoint;

const MIN_RECOVERY_RESPONSES: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushFailure {
    pub address: String,
    pub reason: String,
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

/// One try per node. Failures are returned so the caller can retry in the background.
pub async fn push_assignment(addrs: &[String], update: pb::AssignmentUpdate) -> Vec<PushFailure> {
    push_assignment_with(addrs, update, |addr, update| async move {
        send_one(&addr, update).await
    })
    .await
}

async fn push_assignment_with<F, Fut>(
    addrs: &[String],
    update: pb::AssignmentUpdate,
    mut send: F,
) -> Vec<PushFailure>
where
    F: FnMut(String, pb::AssignmentUpdate) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let mut failures = Vec::new();
    for addr in addrs {
        if let Err(reason) = send(addr.clone(), update.clone()).await {
            failures.push(PushFailure {
                address: addr.clone(),
                reason,
            });
        }
    }
    failures
}

pub async fn retry_assignment(
    failures: &[PushFailure],
    update: pb::AssignmentUpdate,
) -> Vec<PushFailure> {
    let addrs: Vec<_> = failures
        .iter()
        .map(|failure| failure.address.clone())
        .collect();
    push_assignment(&addrs, update).await
}

#[cfg(test)]
async fn retry_assignment_with<F, Fut>(
    failures: &[PushFailure],
    update: pb::AssignmentUpdate,
    send: F,
) -> Vec<PushFailure>
where
    F: FnMut(String, pb::AssignmentUpdate) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let addrs: Vec<_> = failures
        .iter()
        .map(|failure| failure.address.clone())
        .collect();
    push_assignment_with(&addrs, update, send).await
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
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn record(version: u64, state: pb::LeaseState) -> pb::AssignmentUpdate {
        pb::AssignmentUpdate {
            lease_id: "lease-a".into(),
            owner: 10_001,
            version,
            state: state as i32,
            ..Default::default()
        }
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
    async fn assignment_updates_reach_every_node_and_retry_only_failed_nodes() {
        let addrs = vec!["node1".into(), "node2".into(), "node3".into()];
        let observed = std::sync::Arc::new(Mutex::new(Vec::new()));
        let first_round = push_assignment_with(&addrs, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async move {
                    if address == "node2" {
                        Err("unavailable".into())
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await;
        assert_eq!(*observed.lock().unwrap(), vec!["node1", "node2", "node3"]);
        assert_eq!(first_round.len(), 1);
        assert_eq!(first_round[0].address, "node2");

        observed.lock().unwrap().clear();
        let retried = retry_assignment_with(&first_round, record(1, pb::LeaseState::Active), {
            let observed = observed.clone();
            move |address, _| {
                observed.lock().unwrap().push(address.clone());
                async { Ok(()) }
            }
        })
        .await;
        assert!(retried.is_empty());
        assert_eq!(*observed.lock().unwrap(), vec!["node2"]);
    }
}
