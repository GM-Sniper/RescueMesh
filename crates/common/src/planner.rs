use crate::config::PlannerConfig;
use crate::domain::*;
use crate::generators::generate_snapshot;

/// Pure planner v1: no clock, no RNG. Ties broken by lowest resource id.
///
/// Preserves the original API and uses the default workload configuration.
pub fn plan(incident: &Incident, snapshot: &Snapshot, w: &Weights, now: u64) -> Plan {
    plan_with_workload(incident, snapshot, w, now, &PlannerConfig::default())
}

/// Plans an assignment after performing configurable deterministic workload.
///
/// The extra work models an incident-resource matching workload. It does not
/// change the assignment algorithm or the returned plan.
pub fn plan_with_workload(
    incident: &Incident,
    snapshot: &Snapshot,
    w: &Weights,
    now: u64,
    config: &PlannerConfig,
) -> Plan {
    if incident.status == IncidentStatus::Resolved {
        return Plan {
            incident_id: incident.id,
            priority: 0.0,
            assignments: Vec::new(),
        };
    }

    perform_matching_workload(config, w, now);

    let age_min = now.saturating_sub(incident.timestamp) as f64 / 60_000.0;
    let priority = w.severity * incident.severity as f64 + w.age * age_min;

    let mut scored: Vec<Assignment> = snapshot
        .resources
        .iter()
        .filter(|r| is_free(r, snapshot, now))
        .map(|r| {
            let m = r.rtype.match_score(incident.category);
            let d = r.location.distance(&incident.location) as f64;
            Assignment {
                incident_id: incident.id,
                resource_id: r.id,
                score: w.capability * m - w.distance * d,
                owner: r.owner, // #98: the plan names who to contact (0 = cloud)
            }
        })
        .collect();

    scored.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(a.resource_id.cmp(&b.resource_id))
            .then(a.owner.cmp(&b.owner)) // #98: same id from two owners: still one fixed order
    });
    let wanted = match incident.severity {
        1..=3 => 1,
        4..=7 => 2,
        _ => 3,
    };

    scored.truncate(wanted);
    Plan {
        incident_id: incident.id,
        priority,
        assignments: scored,
    }
}

/// Performs deterministic CPU work proportional to:
/// workload_incidents * workload_resources * iterations.
/// Performs deterministic incident-resource scoring for a configurable
/// workload. The generated workload is separate from the live snapshot, so
/// it adds CPU cost without changing the requested incident's assignment.
fn perform_matching_workload(config: &PlannerConfig, w: &Weights, now: u64) {
    // A fixed seed ensures identical workload inputs on every node.
    let workload = generate_snapshot(42, config.workload_incidents, config.workload_resources);

    let mut accumulator = 0.0_f64;

    for _ in 0..config.iterations {
        for incident in &workload.incidents {
            let age_min = now.saturating_sub(incident.timestamp) as f64 / 60_000.0;

            let priority = w.severity * incident.severity as f64 + w.age * age_min;

            for resource in &workload.resources {
                let capability = resource.rtype.match_score(incident.category);
                let distance = resource.location.distance(&incident.location) as f64;

                let score = w.capability * capability - w.distance * distance;

                accumulator += priority + score;
            }
        }
    }

    std::hint::black_box(accumulator);
}
fn is_free(r: &Resource, s: &Snapshot, now: u64) -> bool {
    let usable = r.available && r.quantity > 0 && (r.lease_expiry == 0 || r.lease_expiry <= now);
    if r.owner != 0 {
        // #98: a client's offer. The cloud only recommends it, so earlier recommendations
        // don't take it. The owner's lease decides; #97 already removed offers that are leased.
        return usable;
    }
    // A cloud resource (Phase 1): taken if the cloud already assigned it.
    usable
        && !s
            .assignments
            .iter()
            .any(|a| a.owner == 0 && a.resource_id == r.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generators::*;

    fn inc() -> Incident {
        Incident {
            id: 1,
            owner: 1,
            category: Category::Medical,
            location: Zone::new(0, 0),
            severity: 8,
            timestamp: 0,
            status: IncidentStatus::Open,
            ttl_secs: 600,
        }
    }

    fn res(id: u64, t: ResourceType, x: u8, y: u8) -> Resource {
        Resource {
            id,
            rtype: t,
            quantity: 1,
            available: true,
            location: Zone::new(x, y),
            lease_expiry: 0,
            owner: 0, // NOTE(P4 -> P1/P3): #97 added Resource.owner (0 = cloud); #98 may replace it
            lease_duration_ms: 0,
        }
    }

    #[test]
    fn resolved_incident_gets_no_assignments() {
        let mut incident = inc();
        incident.status = IncidentStatus::Resolved;

        let snapshot = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 0, 0),
                res(2, ResourceType::FireTruck, 1, 1),
            ],
            ..Default::default()
        };

        let result = plan(&incident, &snapshot, &Weights::default(), 1_000);

        assert_eq!(result.incident_id, incident.id);
        assert!(result.assignments.is_empty());
    }

    #[test]
    fn worked_example() {
        // R1 match 1.0 dist 2 -> 0.10 ; R2 match 0.5 dist 1 -> 0.05
        let s = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 1, 1),
                res(2, ResourceType::RescueTeam, 1, 0),
            ],
            ..Default::default()
        };
        let p = plan(&inc(), &s, &Weights::default(), 5 * 60_000);
        assert!((p.priority - 6.8).abs() < 1e-9);
        assert_eq!(p.assignments[0].resource_id, 1);
        assert!((p.assignments[0].score - 0.10).abs() < 1e-9);
    }

    #[test]
    fn deterministic() {
        let s = generate_snapshot(42, 10, 20);
        let i = generate_incident(7);
        assert_eq!(
            plan(&i, &s, &Weights::default(), 1_000),
            plan(&i, &s, &Weights::default(), 1_000)
        );
    }

    #[test]
    fn ties_lowest_id_regardless_of_order() {
        let a = vec![
            res(5, ResourceType::Ambulance, 1, 0),
            res(3, ResourceType::Ambulance, 0, 1),
        ];
        let mut b = a.clone();
        b.reverse();
        let pa = plan(
            &inc(),
            &Snapshot {
                resources: a,
                ..Default::default()
            },
            &Weights::default(),
            0,
        );
        let pb = plan(
            &inc(),
            &Snapshot {
                resources: b,
                ..Default::default()
            },
            &Weights::default(),
            0,
        );
        assert_eq!(
            pa.assignments
                .iter()
                .map(|a| a.resource_id)
                .collect::<Vec<_>>(),
            vec![3, 5]
        );
        assert_eq!(pa, pb);
    }

    #[test]
    fn empty_does_not_panic() {
        let p = plan(&inc(), &Snapshot::default(), &Weights::default(), 0);
        assert!(p.assignments.is_empty());
    }

    #[test]
    fn high_severity_gets_three_resources_when_available() {
        let snapshot = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 0, 0),
                res(2, ResourceType::Ambulance, 0, 0),
                res(3, ResourceType::Ambulance, 0, 0),
                res(4, ResourceType::Ambulance, 0, 0),
            ],
            ..Default::default()
        };

        let p = plan(&inc(), &snapshot, &Weights::default(), 0);

        assert_eq!(p.assignments.len(), 3);
        assert_eq!(
            p.assignments
                .iter()
                .map(|a| a.resource_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn high_severity_gets_all_resources_when_fewer_are_available() {
        let mut unavailable = res(3, ResourceType::Ambulance, 0, 0);
        unavailable.available = false;

        let snapshot = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 0, 0),
                res(2, ResourceType::Ambulance, 0, 0),
                unavailable,
            ],
            ..Default::default()
        };

        let p = plan(&inc(), &snapshot, &Weights::default(), 0);

        assert_eq!(p.assignments.len(), 2);
        assert_eq!(
            p.assignments
                .iter()
                .map(|a| a.resource_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn high_severity_gets_no_assignments_when_no_resources_are_free() {
        let mut r1 = res(1, ResourceType::Ambulance, 0, 0);
        let mut r2 = res(2, ResourceType::Ambulance, 0, 0);

        r1.available = false;
        r2.available = false;

        let snapshot = Snapshot {
            resources: vec![r1, r2],
            ..Default::default()
        };

        let p = plan(&inc(), &snapshot, &Weights::default(), 0);

        assert!(p.assignments.is_empty());
    }

    #[test]
    fn skips_leased_and_taken() {
        let mut leased = res(1, ResourceType::Ambulance, 0, 0);
        leased.lease_expiry = 10_000;
        let taken = res(2, ResourceType::Ambulance, 0, 0);
        let s = Snapshot {
            resources: vec![leased, taken, res(3, ResourceType::FireTruck, 4, 4)],
            assignments: vec![Assignment {
                incident_id: 9,
                resource_id: 2,
                score: 0.0,
                owner: 0,
            }],
            ..Default::default()
        };
        let p = plan(&inc(), &s, &Weights::default(), 5_000);
        assert_eq!(p.assignments[0].resource_id, 3);
    }

    #[test]
    fn an_owned_resource_is_planned_with_its_owner() {
        // Design B: the plan names whom to ask; a cloud resource keeps owner 0.
        let mut owned = res(1, ResourceType::Ambulance, 0, 0);
        owned.owner = 10_001;
        let s = Snapshot {
            resources: vec![owned, res(2, ResourceType::Ambulance, 0, 0)],
            ..Default::default()
        };
        let p = plan(&inc(), &s, &Weights::default(), 0);
        let owners: Vec<(u64, u32)> = p.assignments.iter().map(|a| (a.resource_id, a.owner)).collect();
        assert_eq!(owners, vec![(1, 10_001), (2, 0)]);
    }

    #[test]
    fn workload_planner_preserves_assignment_result() {
        let snapshot = generate_snapshot(42, 10, 20);
        let incident = generate_incident(7);
        let weights = Weights::default();

        let config = PlannerConfig {
            workload_incidents: 20,
            workload_resources: 30,
            iterations: 2,
        };

        let original = plan(&incident, &snapshot, &weights, 1_000);
        let with_workload = plan_with_workload(&incident, &snapshot, &weights, 1_000, &config);

        assert_eq!(original, with_workload);
    }

    #[test]
    fn workload_planner_is_deterministic() {
        let snapshot = generate_snapshot(42, 10, 20);
        let incident = generate_incident(7);
        let weights = Weights::default();

        let config = PlannerConfig {
            workload_incidents: 20,
            workload_resources: 30,
            iterations: 2,
        };

        let first = plan_with_workload(&incident, &snapshot, &weights, 1_000, &config);
        let second = plan_with_workload(&incident, &snapshot, &weights, 1_000, &config);

        assert_eq!(first, second);
    }

    // #98: plans over cloud resources (owner 0, Phase 1) and client offers (owner = client id).

    /// Like `res`, but a client's offer.
    fn owned(id: u64, owner: u32, t: ResourceType, x: u8, y: u8) -> Resource {
        Resource {
            owner,
            ..res(id, t, x, y)
        }
    }

    /// (resource_id, owner) of each assignment, in plan order.
    fn picks(p: &Plan) -> Vec<(u64, u32)> {
        p.assignments
            .iter()
            .map(|a| (a.resource_id, a.owner))
            .collect()
    }

    fn recommended(incident_id: u64, resource_id: u64, owner: u32) -> Assignment {
        Assignment {
            incident_id,
            resource_id,
            score: 0.0,
            owner,
        }
    }

    #[test]
    fn mixed_plan_names_each_owner_best_first() {
        // inc() is Medical at (0,0) with severity 8, so it wants 3. Score = 0.7*match - 0.3*distance.
        let s = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 1, 1), // cloud, distance 2: 0.1
                res(2, ResourceType::FireTruck, 0, 0), // cloud, no match: 0.0
                owned(401, 4, ResourceType::Ambulance, 0, 0), // client 4, distance 0: 0.7
                owned(501, 5, ResourceType::Ambulance, 1, 0), // client 5, distance 1: 0.4
            ],
            ..Default::default()
        };
        let p = plan(&inc(), &s, &Weights::default(), 0);
        assert_eq!(picks(&p), [(401, 4), (501, 5), (1, 0)]);
    }

    #[test]
    fn recommending_an_owned_resource_takes_nothing() {
        let s = Snapshot {
            resources: vec![
                res(1, ResourceType::Ambulance, 0, 0),
                res(3, ResourceType::Ambulance, 1, 1),
                owned(401, 4, ResourceType::Ambulance, 0, 0),
            ],
            assignments: vec![
                recommended(9, 1, 0),   // the cloud gave its resource 1 to incident 9: taken
                recommended(9, 401, 4), // client 4's 401 was only recommended to incident 9
                recommended(9, 3, 4),   // an offer of client 4's with id 3: not the cloud's 3
            ],
            ..Default::default()
        };
        let p = plan(&inc(), &s, &Weights::default(), 0);
        assert_eq!(
            picks(&p),
            [(401, 4), (3, 0)],
            "cloud 1 is taken, 401 and cloud 3 are not"
        );
    }

    #[test]
    fn mixed_plan_is_the_same_in_any_input_order() {
        let a = vec![
            owned(7, 3, ResourceType::Ambulance, 0, 0), // same score and id as the cloud's 7
            res(7, ResourceType::Ambulance, 0, 0),
            owned(401, 4, ResourceType::Ambulance, 0, 1), // same score as the cloud's 2
            res(2, ResourceType::Ambulance, 1, 0),
        ];
        let mut b = a.clone();
        b.reverse();
        let pa = plan(
            &inc(),
            &Snapshot {
                resources: a,
                ..Default::default()
            },
            &Weights::default(),
            0,
        );
        let pb = plan(
            &inc(),
            &Snapshot {
                resources: b,
                ..Default::default()
            },
            &Weights::default(),
            0,
        );
        assert_eq!(pa, pb);
        assert_eq!(
            picks(&pa),
            [(7, 0), (7, 3), (2, 0)],
            "ties: lower id, then lower owner"
        );
    }

    #[test]
    fn only_client_offers_severity_still_decides_how_many() {
        // The final setup: the cloud starts with no resources, every one is a client's offer.
        let s = Snapshot {
            resources: (1..=4)
                .map(|k| owned(100 * k, k as u32, ResourceType::Ambulance, 0, 0))
                .collect(),
            ..Default::default()
        };
        for (severity, wanted) in [(2, 1), (5, 2), (9, 3)] {
            let incident = Incident { severity, ..inc() };
            let p = plan(&incident, &s, &Weights::default(), 0);
            assert_eq!(p.assignments.len(), wanted, "severity {severity}");
            for a in &p.assignments {
                assert_eq!(
                    u64::from(a.owner) * 100,
                    a.resource_id,
                    "each names its own owner"
                );
            }
        }
    }
}
