//! Seeded client fault durations (P5, Phase 2; build plan: "Draw the durations from a seeded
//! random generator so a run can be repeated").
//!
//! Every duration comes from `(seed, client_id, n, kind)` alone, with SplitMix64 written out
//! (the same approach as the node's `fault_round.rs`), so:
//!
//! * the same seed gives the same durations, run after run, on any machine;
//! * a client's n-th fault does not depend on what other clients drew, or in which order the
//!   simulator asked, so adding a client to a run does not change the others' faults.
//!
//! The simulator (P6) or the demo panel picks *when* and *whom* to hit; this picks *how long*.
//! `PeerNode::disconnect_seeded`, `kill_seeded` and `delay_seeded` apply a draw and record it in
//! the peer-call log as a `fault` row (see `node.rs`).

use std::time::Duration;

/// Which kind of fault a duration is for (part of the draw, so the kinds are independent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    Disconnect,
    Kill,
    Delay,
}

impl FaultKind {
    fn purpose(self) -> u64 {
        match self {
            FaultKind::Disconnect => 1,
            FaultKind::Kill => 2,
            FaultKind::Delay => 3,
        }
    }

    /// The name written in the log's `call` column.
    pub fn name(self) -> &'static str {
        match self {
            FaultKind::Disconnect => "DISCONNECT",
            FaultKind::Kill => "KILL",
            FaultKind::Delay => "DELAY",
        }
    }
}

/// The seed and the range of each kind, in milliseconds (inclusive).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeededFaults {
    pub seed: u64,
    /// How long a client stays disconnected. Default 2-20 s, like the cloud nodes' mutes.
    pub disconnect_ms: (u64, u64),
    /// How long a killed client stays dead before it rejoins. Default 2-20 s.
    pub kill_ms: (u64, u64),
    /// Extra time on every message of a delayed client. Default 2-12 s: long enough that a
    /// renewal sent near the end of a 10 s lease arrives after it ended (a conflict to show).
    pub delay_ms: (u64, u64),
}

impl SeededFaults {
    /// Default ranges with this seed.
    pub fn new(seed: u64) -> Self {
        SeededFaults {
            seed,
            disconnect_ms: (2_000, 20_000),
            kill_ms: (2_000, 20_000),
            delay_ms: (2_000, 12_000),
        }
    }

    /// The duration of `client`'s `n`-th fault of this kind (n counts from 1 per client and kind).
    pub fn duration(&self, kind: FaultKind, client: u32, n: u64) -> Duration {
        let (lo, hi) = match kind {
            FaultKind::Disconnect => self.disconnect_ms,
            FaultKind::Kill => self.kill_ms,
            FaultKind::Delay => self.delay_ms,
        };
        let x = rng(self.seed, (u64::from(client) << 32) | (n & 0xFFFF_FFFF), kind.purpose());
        Duration::from_millis(uniform(x, lo, hi))
    }

    /// Picks one of `candidates` for the simulator's `round`-th fault (same seed, same pick).
    /// `None` if there is no candidate.
    pub fn pick(&self, round: u64, candidates: &[u32]) -> Option<u32> {
        if candidates.is_empty() {
            return None;
        }
        let i = rng(self.seed, round, PURPOSE_PICK) % candidates.len() as u64;
        Some(candidates[i as usize])
    }

    /// Refuses empty or reversed ranges.
    pub fn check(&self) -> Result<(), String> {
        for (name, (lo, hi)) in [("disconnect", self.disconnect_ms), ("kill", self.kill_ms), ("delay", self.delay_ms)] {
            if lo == 0 || lo > hi {
                return Err(format!("{name} range must be 1 <= min <= max ms, got {lo}..{hi}"));
            }
        }
        Ok(())
    }
}

const PURPOSE_PICK: u64 = 4;

// SplitMix64, written out so the numbers never change with a library update.
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn rng(seed: u64, key: u64, purpose: u64) -> u64 {
    splitmix64(splitmix64(splitmix64(seed) ^ key) ^ purpose)
}

/// A number in [lo, hi] from a random u64 (the tiny modulo bias does not matter here).
fn uniform(x: u64, lo: u64, hi: u64) -> u64 {
    lo + x % (hi - lo + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KINDS: [FaultKind; 3] = [FaultKind::Disconnect, FaultKind::Kill, FaultKind::Delay];

    #[test]
    fn same_seed_same_durations_different_seed_different() {
        let (a, b, c) = (SeededFaults::new(42), SeededFaults::new(42), SeededFaults::new(7));
        for kind in KINDS {
            for client in [10001, 10002, 10300] {
                for n in 1..20 {
                    assert_eq!(a.duration(kind, client, n), b.duration(kind, client, n));
                }
            }
            assert!((1..50).any(|n| a.duration(kind, 10001, n) != c.duration(kind, 10001, n)));
        }
    }

    #[test]
    fn durations_stay_in_their_ranges() {
        let f = SeededFaults::new(42);
        for n in 1..2_000 {
            let d = f.duration(FaultKind::Disconnect, 10001, n).as_millis() as u64;
            assert!((2_000..=20_000).contains(&d));
            let d = f.duration(FaultKind::Delay, 10001, n).as_millis() as u64;
            assert!((2_000..=12_000).contains(&d));
        }
    }

    #[test]
    fn clients_and_kinds_draw_independently() {
        let f = SeededFaults::new(42);
        // Different clients, and different kinds for one client, do not share a sequence.
        assert!((1..50).any(|n| f.duration(FaultKind::Disconnect, 10001, n) != f.duration(FaultKind::Disconnect, 10002, n)));
        assert!((1..50).any(|n| f.duration(FaultKind::Disconnect, 10001, n) != f.duration(FaultKind::Kill, 10001, n)));
        // A client's draws do not depend on the order they are asked in.
        let forward: Vec<Duration> = (1..10).map(|n| f.duration(FaultKind::Delay, 10005, n)).collect();
        let mut backward: Vec<Duration> = (1..10).rev().map(|n| f.duration(FaultKind::Delay, 10005, n)).collect();
        backward.reverse();
        assert_eq!(forward, backward);
    }

    #[test]
    fn picks_are_repeatable_and_cover_the_candidates() {
        let f = SeededFaults::new(42);
        let clients = [10001, 10002, 10003];
        assert_eq!(f.pick(1, &[]), None);
        let picks: Vec<u32> = (1..300).map(|r| f.pick(r, &clients).unwrap()).collect();
        let again: Vec<u32> = (1..300).map(|r| f.pick(r, &clients).unwrap()).collect();
        assert_eq!(picks, again);
        for c in clients {
            assert!(picks.iter().filter(|p| **p == c).count() > 50, "client {c} is picked often enough");
        }
    }

    #[test]
    fn bad_ranges_are_refused() {
        let mut f = SeededFaults::new(1);
        assert!(f.check().is_ok());
        f.delay_ms = (5_000, 1_000);
        assert!(f.check().is_err());
        f.delay_ms = (0, 10);
        assert!(f.check().is_err());
    }
}
