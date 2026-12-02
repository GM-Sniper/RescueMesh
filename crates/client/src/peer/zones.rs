//! Zone subscriptions (P5, Phase 2; Contract, "Zone subscriptions and incident updates").
//!
//! The spec: a peer can subscribe to incident updates for one or more logical zones.
//!
//! * **Receiver side** (`ZoneSubscriptions`): a client registered in a zone keeps who
//!   subscribed to which zones (`SubscribeZones` / `UnsubscribeZones`). When it creates or
//!   changes an incident, `PeerNode::push_incident` sends the summary to that zone's
//!   subscribers as an `INCIDENT_SUMMARY` forward; each receiver passes it on under P6's hop
//!   limit and fan-out, so it also reaches subscribers the owner does not know. A subscriber
//!   whose pushes fail `max_failed_pushes` (default 2) times in a row is dropped; a push that
//!   gets through resets its count.
//! * **Subscriber side** (`MyZoneSubscriptions`): which peers this client subscribed at, for
//!   which zones, so it can unsubscribe when it deregisters and move its subscriptions when
//!   it changes zone (the targets come from P1's zone Query).
//!
//! A zone is one cell of the 5x5 grid: x and y are 0..=4.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use common::pb;

/// A zone as a map key: (x, y).
pub type ZoneKey = (u32, u32);

/// Grid size: zones are (0..GRID, 0..GRID).
pub const GRID: u32 = 5;

pub fn zone_key(z: &pb::Zone) -> ZoneKey {
    (z.x, z.y)
}

pub fn zone_of(k: ZoneKey) -> pb::Zone {
    pb::Zone { x: k.0, y: k.1 }
}

/// Checks a zone list from the wire: not empty, every zone on the grid. Duplicates are fine.
pub fn check_zones(zones: &[pb::Zone]) -> Result<Vec<ZoneKey>, String> {
    if zones.is_empty() {
        return Err("no zones given".into());
    }
    let mut keys = Vec::with_capacity(zones.len());
    for z in zones {
        if z.x >= GRID || z.y >= GRID {
            return Err(format!("zone ({}, {}) is off the {GRID}x{GRID} grid", z.x, z.y));
        }
        keys.push(zone_key(z));
    }
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

/// Receiver side: zone -> subscriber -> failed pushes in a row.
pub struct ZoneSubscriptions {
    max_failures: u32,
    table: Mutex<HashMap<ZoneKey, BTreeMap<u32, u32>>>,
}

impl ZoneSubscriptions {
    pub fn new(max_failures: u32) -> Self {
        ZoneSubscriptions {
            max_failures,
            table: Mutex::new(HashMap::new()),
        }
    }

    /// Adds (or keeps) a subscriber for these zones; a repeat resets its failure count.
    pub fn add(&self, zones: &[ZoneKey], subscriber: u32) {
        let mut table = self.table.lock().unwrap();
        for z in zones {
            table.entry(*z).or_default().insert(subscriber, 0);
        }
    }

    /// Removes a subscriber from these zones (unknown zones or subscribers are fine).
    pub fn remove(&self, zones: &[ZoneKey], subscriber: u32) {
        let mut table = self.table.lock().unwrap();
        for z in zones {
            if let Some(subs) = table.get_mut(z) {
                subs.remove(&subscriber);
                if subs.is_empty() {
                    table.remove(z);
                }
            }
        }
    }

    /// Subscribers of one zone, by client ID.
    pub fn subscribers(&self, zone: ZoneKey) -> Vec<u32> {
        self.table
            .lock()
            .unwrap()
            .get(&zone)
            .map(|s| s.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Zones a subscriber is subscribed to here.
    pub fn zones_of(&self, subscriber: u32) -> Vec<ZoneKey> {
        let table = self.table.lock().unwrap();
        let mut zones: Vec<ZoneKey> = table
            .iter()
            .filter(|(_, subs)| subs.contains_key(&subscriber))
            .map(|(z, _)| *z)
            .collect();
        zones.sort_unstable();
        zones
    }

    pub fn clear(&self) {
        self.table.lock().unwrap().clear();
    }

    /// After a push to `zone`: reset the count of those who got it, count a failure for the
    /// others, and drop whoever reached the limit. Returns the dropped subscribers.
    pub fn record(&self, zone: ZoneKey, delivered: &[u32], failed: &[u32]) -> Vec<u32> {
        let mut dropped = Vec::new();
        let mut table = self.table.lock().unwrap();
        if let Some(subs) = table.get_mut(&zone) {
            for c in delivered {
                if let Some(n) = subs.get_mut(c) {
                    *n = 0;
                }
            }
            for c in failed {
                if let Some(n) = subs.get_mut(c) {
                    *n += 1;
                    if *n >= self.max_failures {
                        subs.remove(c);
                        dropped.push(*c);
                    }
                }
            }
            if subs.is_empty() {
                table.remove(&zone);
            }
        }
        dropped.sort_unstable();
        dropped
    }
}

/// Subscriber side: zone -> the peers this client subscribed at for it (client ID -> endpoint).
#[derive(Default)]
pub struct MyZoneSubscriptions {
    table: Mutex<BTreeMap<ZoneKey, BTreeMap<u32, String>>>,
}

impl MyZoneSubscriptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&self, zones: &[ZoneKey], peer: u32, endpoint: &str) {
        let mut table = self.table.lock().unwrap();
        for z in zones {
            table.entry(*z).or_default().insert(peer, endpoint.to_string());
        }
    }

    /// Forgets these zones and returns who to unsubscribe at: peer -> (endpoint, its zones).
    pub fn take(&self, zones: &[ZoneKey]) -> BTreeMap<u32, (String, Vec<ZoneKey>)> {
        let mut table = self.table.lock().unwrap();
        let mut by_peer: BTreeMap<u32, (String, Vec<ZoneKey>)> = BTreeMap::new();
        for z in zones {
            if let Some(peers) = table.remove(z) {
                for (peer, endpoint) in peers {
                    by_peer.entry(peer).or_insert_with(|| (endpoint, Vec::new())).1.push(*z);
                }
            }
        }
        by_peer
    }

    /// Every zone this client is subscribed to.
    pub fn zones(&self) -> Vec<ZoneKey> {
        self.table.lock().unwrap().keys().copied().collect()
    }

    /// The peers this client subscribed at for one zone.
    pub fn peers(&self, zone: ZoneKey) -> BTreeSet<u32> {
        self.table
            .lock()
            .unwrap()
            .get(&zone)
            .map(|p| p.keys().copied().collect())
            .unwrap_or_default()
    }

    pub fn clear(&self) {
        self.table.lock().unwrap().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn z(x: u32, y: u32) -> pb::Zone {
        pb::Zone { x, y }
    }

    #[test]
    fn zones_are_checked_against_the_grid() {
        assert_eq!(check_zones(&[z(1, 1), z(0, 4), z(1, 1)]), Ok(vec![(0, 4), (1, 1)]));
        assert!(check_zones(&[]).is_err());
        assert!(check_zones(&[z(5, 0)]).is_err());
        assert!(check_zones(&[z(0, 9)]).is_err());
    }

    #[test]
    fn add_remove_and_list_by_zone_and_by_subscriber() {
        let t = ZoneSubscriptions::new(2);
        t.add(&[(1, 1), (2, 2)], 10002);
        t.add(&[(1, 1)], 10003);
        assert_eq!(t.subscribers((1, 1)), vec![10002, 10003]);
        assert_eq!(t.zones_of(10002), vec![(1, 1), (2, 2)]);
        t.remove(&[(1, 1)], 10002);
        assert_eq!(t.subscribers((1, 1)), vec![10003]);
        assert_eq!(t.zones_of(10002), vec![(2, 2)]);
        t.remove(&[(4, 4)], 10009); // unknown: nothing happens
    }

    #[test]
    fn two_failures_in_a_row_drop_a_subscriber_and_a_success_resets() {
        let t = ZoneSubscriptions::new(2);
        t.add(&[(1, 1)], 10002);
        assert!(t.record((1, 1), &[], &[10002]).is_empty());
        assert!(t.record((1, 1), &[10002], &[]).is_empty()); // reset
        assert!(t.record((1, 1), &[], &[10002]).is_empty()); // 1 again, not 2
        assert_eq!(t.record((1, 1), &[], &[10002]), vec![10002]);
        assert!(t.subscribers((1, 1)).is_empty());
    }

    #[test]
    fn a_drop_in_one_zone_keeps_the_others() {
        let t = ZoneSubscriptions::new(1);
        t.add(&[(1, 1), (2, 2)], 10002);
        assert_eq!(t.record((1, 1), &[], &[10002]), vec![10002]);
        assert_eq!(t.zones_of(10002), vec![(2, 2)]);
    }

    #[test]
    fn my_subscriptions_are_grouped_by_peer_when_taken() {
        let mine = MyZoneSubscriptions::new();
        mine.record(&[(0, 0), (0, 1)], 10005, "10.0.0.5:7000");
        mine.record(&[(0, 1)], 10006, "10.0.0.6:7000");
        let taken = mine.take(&[(0, 1)]);
        assert_eq!(taken[&10005], ("10.0.0.5:7000".to_string(), vec![(0, 1)]));
        assert_eq!(taken[&10006], ("10.0.0.6:7000".to_string(), vec![(0, 1)]));
        assert_eq!(mine.zones(), vec![(0, 0)]);
        assert_eq!(mine.peers((0, 0)), BTreeSet::from([10005]));
    }
}
