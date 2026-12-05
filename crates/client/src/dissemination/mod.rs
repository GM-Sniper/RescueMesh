//! Dissemination (owner: P6, Phase 2): passing a message from client to client with a hop limit,
//! and never handling or passing on the same message twice.
//!
//! The rules, from the Phase 2 Contract ("Forward" message, numbers table):
//! - every message has an ID (`message_id`, a UUID made by its origin) that stays the same on
//!   every hop, so a copy that arrives again (by another path, or as a retry) is recognised;
//! - each client remembers the IDs it has seen for 120 s and ignores a message it has seen;
//! - each client passes a new message on to a fan-out of 3 peers;
//! - hop limit 3: the message travels at most 3 hops from its origin. `hops_left` on the wire is
//!   how many more times the receiver may pass it on: the origin sends 2, the next client
//!   forwards with 1, the next with 0, and a client that receives 0 stops ("forward only while
//!   > 0, minus 1 per hop", proto v4).
//!
//! This file holds the rules only, with no network, so they can be tested on their own.
//! `service.rs` plugs them into P5's peer transport: sending, the candidates from a
//! [`PeerSource`], and the `dissemination-<pc>.csv` log (docs/p6-phase2-log-format.md).
//!
//! Time is passed in as `now_ms` (this client's own clock), so the tests need no waiting and
//! no clock is compared between machines.

mod service;
#[cfg(test)]
mod network_tests;

pub use service::{Dissemination, DisseminationLog, Peer, PeerSource, StaticPeers, WithDissemination};

use std::collections::{BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};

use common::pb::{ForwardKind, ForwardMessage, Zone};
use uuid::Uuid;

/// Client IDs are u32 (Phase 2 Contract).
pub type ClientId = u32;

/// The Contract's defaults (numbers table).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Most hops a message travels from its origin. At least 1.
    pub hop_limit: u32,
    /// Peers each client passes a new message on to.
    pub fanout: usize,
    /// How long a seen message ID is remembered, in ms.
    pub seen_ttl_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Config { hop_limit: 3, fanout: 3, seen_ttl_ms: 120_000 }
    }
}

/// What to do with a message that arrived.
#[derive(Debug, Clone, PartialEq)]
pub enum Received {
    /// First time this client sees it: use it, and send `forward` (if any) to `targets`.
    New { forward: Option<ForwardMessage>, targets: Vec<ClientId> },
    /// Seen before (another path, a retry, or this client's own message coming back): ignore it.
    Duplicate,
    /// Not a valid message (no ID, or kind UNSPECIFIED): ignore it.
    Invalid,
}

/// Counters for the metrics: duplicate rate = duplicates / received; forwarding overhead =
/// copies sent per message.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub originated: u64,
    pub received: u64,
    pub duplicates: u64,
    pub invalid: u64,
    /// Copies handed to the transport (originated and forwarded), one per target.
    pub copies_sent: u64,
}

/// One client's dissemination state.
pub struct Disseminator {
    me: ClientId,
    cfg: Config,
    /// message_id -> when it was first seen (this client's clock, ms).
    seen: HashMap<String, u64>,
    stats: Stats,
}

impl Disseminator {
    pub fn new(me: ClientId, cfg: Config) -> Self {
        let cfg = Config { hop_limit: cfg.hop_limit.max(1), ..cfg }; // 0 would mean "never send"
        Disseminator { me, cfg, seen: HashMap::new(), stats: Stats::default() }
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Message IDs currently remembered (for tests and the live view).
    pub fn seen_len(&self) -> usize {
        self.seen.len()
    }

    /// Counts copies sent outside `originate` / `on_receive`'s own target choice (the push of a
    /// new message to every subscriber of its zone, see `service.rs`).
    pub fn record_sent(&mut self, copies: usize) {
        self.stats.copies_sent += copies as u64;
    }

    /// Starts a new message from this client. Returns it, ready to send, and the peers to send it
    /// to. The origin remembers its own message, so a copy that comes back is a duplicate.
    pub fn originate(
        &mut self,
        kind: ForwardKind,
        zone_scope: Zone,
        payload: Vec<u8>,
        candidates: &[ClientId],
        now_ms: u64,
    ) -> (ForwardMessage, Vec<ClientId>) {
        self.prune(now_ms);
        let message = ForwardMessage {
            message_id: Uuid::new_v4().to_string(),
            origin: self.me,
            kind: kind as i32,
            zone_scope: Some(zone_scope),
            payload,
            hops_left: self.cfg.hop_limit - 1, // the first hop is the origin's own send
            created_at_ms: now_ms,
        };
        self.seen.insert(message.message_id.clone(), now_ms);
        let targets = self.pick_targets(&message, candidates, None);
        self.stats.originated += 1;
        self.stats.copies_sent += targets.len() as u64;
        (message, targets)
    }

    /// Handles a message that arrived from `from` (None if the sender is unknown).
    /// `candidates` are the peers it may be passed on to.
    pub fn on_receive(
        &mut self,
        message: &ForwardMessage,
        from: Option<ClientId>,
        candidates: &[ClientId],
        now_ms: u64,
    ) -> Received {
        self.prune(now_ms);
        self.stats.received += 1;

        let kind_ok = matches!(
            ForwardKind::try_from(message.kind),
            Ok(ForwardKind::IncidentSummary | ForwardKind::Acknowledgement)
        );
        if message.message_id.is_empty() || !kind_ok {
            self.stats.invalid += 1;
            return Received::Invalid;
        }

        if self.seen.contains_key(&message.message_id) {
            self.stats.duplicates += 1;
            return Received::Duplicate;
        }
        self.seen.insert(message.message_id.clone(), now_ms);

        if message.hops_left == 0 {
            return Received::New { forward: None, targets: Vec::new() }; // last hop: use it, stop
        }
        let targets = self.pick_targets(message, candidates, from);
        if targets.is_empty() {
            return Received::New { forward: None, targets };
        }
        let forward = ForwardMessage { hops_left: message.hops_left - 1, ..message.clone() };
        self.stats.copies_sent += targets.len() as u64;
        Received::New { forward: Some(forward), targets }
    }

    /// Forgets IDs older than the seen-message memory (120 s by default).
    pub fn prune(&mut self, now_ms: u64) {
        let ttl = self.cfg.seen_ttl_ms;
        self.seen.retain(|_, first_seen| now_ms.saturating_sub(*first_seen) < ttl);
    }

    /// Up to `fanout` peers from `candidates`, never this client, the message's origin or the
    /// peer it came from. The choice is spread by a hash of (message_id, this client, peer):
    /// different messages go to different peers, and so do different clients passing on the
    /// same message, while one client always picks the same peers for one message, so a run can
    /// be repeated and tested without a random generator.
    ///
    /// This client's ID is in the hash because every client of a zone sees about the same
    /// candidates. Without it, every client passing on a message picked the same few peers, so
    /// passing it on reached almost nobody new and coverage stayed at about 78% whatever the hop
    /// limit or fan-out (lab rerun of Dec 5, docs/phase2-fixes-after-run.md).
    fn pick_targets(&self, message: &ForwardMessage, candidates: &[ClientId], from: Option<ClientId>) -> Vec<ClientId> {
        let unique: BTreeSet<ClientId> = candidates
            .iter()
            .copied()
            .filter(|&c| c != self.me && c != message.origin && Some(c) != from)
            .collect();
        let mut ranked: Vec<(u64, ClientId)> = unique
            .into_iter()
            .map(|peer| {
                let mut h = DefaultHasher::new();
                (&message.message_id, self.me, peer).hash(&mut h);
                (h.finish(), peer)
            })
            .collect();
        ranked.sort_unstable();
        ranked.into_iter().take(self.cfg.fanout).map(|(_, peer)| peer).collect()
    }
}

/// One row of the dissemination log (docs/p6-phase2-log-format.md, `dissemination-<pc>.csv`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisseminationRow {
    pub client_id: ClientId,
    /// `originate` or `receive`.
    pub event: &'static str,
    pub message_id: String,
    pub origin: ClientId,
    /// `incident_summary` or `acknowledgement` (`unspecified` for an invalid one).
    pub kind: &'static str,
    /// As received (or as sent, for `originate`).
    pub hops_left: u32,
    /// Who sent it to us; 0 for `originate` or when not known.
    pub from_client: ClientId,
    /// `new`, `duplicate` or `invalid`.
    pub result: &'static str,
    /// How many peers this client passed it on to.
    pub forwarded_to: usize,
    /// This client's wall clock, µs since 1970: joins with the other logs by time.
    pub wall_ts_us: u128,
}

impl DisseminationRow {
    pub const HEADER: &'static str =
        "run_id,client_id,event,message_id,origin,kind,hops_left,from_client,result,forwarded_to,wall_ts_us";

    /// The row for a message this client started.
    pub fn originated(me: ClientId, message: &ForwardMessage, targets: &[ClientId], wall_ts_us: u128) -> Self {
        DisseminationRow {
            client_id: me,
            event: "originate",
            message_id: message.message_id.clone(),
            origin: message.origin,
            kind: kind_label(message.kind),
            hops_left: message.hops_left,
            from_client: 0,
            result: "new",
            forwarded_to: targets.len(),
            wall_ts_us,
        }
    }

    /// The row for a message that arrived, with what `on_receive` decided.
    pub fn received(me: ClientId, message: &ForwardMessage, from: Option<ClientId>, outcome: &Received, wall_ts_us: u128) -> Self {
        let (result, forwarded_to) = match outcome {
            Received::New { targets, forward } => ("new", if forward.is_some() { targets.len() } else { 0 }),
            Received::Duplicate => ("duplicate", 0),
            Received::Invalid => ("invalid", 0),
        };
        DisseminationRow {
            client_id: me,
            event: "receive",
            message_id: message.message_id.clone(),
            origin: message.origin,
            kind: kind_label(message.kind),
            hops_left: message.hops_left,
            from_client: from.unwrap_or(0),
            result,
            forwarded_to,
            wall_ts_us,
        }
    }

    /// The CSV line (without the newline). No field can contain a comma: IDs are numbers or UUIDs.
    pub fn csv_line(&self, run_id: &str) -> String {
        format!(
            "{run_id},{},{},{},{},{},{},{},{},{},{}",
            self.client_id,
            self.event,
            self.message_id,
            self.origin,
            self.kind,
            self.hops_left,
            self.from_client,
            self.result,
            self.forwarded_to,
            self.wall_ts_us
        )
    }
}

fn kind_label(kind: i32) -> &'static str {
    match ForwardKind::try_from(kind) {
        Ok(ForwardKind::IncidentSummary) => "incident_summary",
        Ok(ForwardKind::Acknowledgement) => "acknowledgement",
        _ => "unspecified",
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};

    use super::*;

    fn zone() -> Zone {
        Zone { x: 2, y: 3 }
    }

    fn summary(d: &mut Disseminator, candidates: &[ClientId], now: u64) -> (ForwardMessage, Vec<ClientId>) {
        d.originate(ForwardKind::IncidentSummary, zone(), b"fire".to_vec(), candidates, now)
    }

    #[test]
    fn a_message_seen_twice_is_ignored_the_second_time() {
        let mut origin = Disseminator::new(1000, Config::default());
        let (m, _) = summary(&mut origin, &[1001], 0);
        let mut b = Disseminator::new(1001, Config::default());
        assert!(matches!(b.on_receive(&m, Some(1000), &[1002], 10), Received::New { .. }));
        assert_eq!(b.on_receive(&m, Some(1003), &[1002], 20), Received::Duplicate); // another path
        assert_eq!(b.stats().duplicates, 1);
    }

    #[test]
    fn the_origin_ignores_its_own_message_coming_back() {
        let mut origin = Disseminator::new(1000, Config::default());
        let (m, _) = summary(&mut origin, &[1001], 0);
        assert_eq!(origin.on_receive(&m, Some(1001), &[1001], 5), Received::Duplicate);
    }

    #[test]
    fn hops_go_down_by_one_and_stop_at_zero() {
        let mut origin = Disseminator::new(1000, Config::default());
        let (m, _) = summary(&mut origin, &[1001], 0);
        assert_eq!(m.hops_left, 2); // hop limit 3: the origin's own send is the first hop

        let mut a = Disseminator::new(1001, Config::default());
        let Received::New { forward: Some(m1), .. } = a.on_receive(&m, Some(1000), &[1002], 1) else { panic!() };
        assert_eq!(m1.hops_left, 1);
        assert_eq!(m1.message_id, m.message_id); // same ID on every hop

        let mut b = Disseminator::new(1002, Config::default());
        let Received::New { forward: Some(m2), .. } = b.on_receive(&m1, Some(1001), &[1003], 2) else { panic!() };
        assert_eq!(m2.hops_left, 0);

        let mut c = Disseminator::new(1003, Config::default());
        assert_eq!(c.on_receive(&m2, Some(1002), &[1004], 3), Received::New { forward: None, targets: vec![] });
    }

    #[test]
    fn fanout_is_three_and_skips_me_the_origin_and_the_sender() {
        let mut d = Disseminator::new(1001, Config::default());
        let m = ForwardMessage {
            message_id: "m1".into(),
            origin: 1000,
            kind: ForwardKind::IncidentSummary as i32,
            zone_scope: Some(zone()),
            payload: vec![],
            hops_left: 2,
            created_at_ms: 0,
        };
        let candidates = [1000, 1001, 1002, 1003, 1004, 1005, 1006, 1004];
        let Received::New { targets, .. } = d.on_receive(&m, Some(1002), &candidates, 0) else { panic!() };
        assert_eq!(targets.len(), 3);
        for t in &targets {
            assert!(![1000, 1001, 1002].contains(t), "never the origin, me or the sender: {targets:?}");
        }
        assert_eq!(d.stats().copies_sent, 3);
    }

    #[test]
    fn the_same_message_picks_the_same_peers() {
        let candidates: Vec<ClientId> = (1001..1020).collect();
        let m = ForwardMessage { message_id: "same".into(), origin: 1000, kind: 1, hops_left: 2, ..Default::default() };
        let mut x = Disseminator::new(1050, Config::default());
        let mut y = Disseminator::new(1050, Config::default());
        assert_eq!(x.on_receive(&m, None, &candidates, 0), y.on_receive(&m, None, &candidates, 0));
    }

    /// Two clients passing on the same message choose different peers (Dec 5 fix): with the
    /// same candidates, the old hash made every client pick the same ones.
    #[test]
    fn different_clients_pass_the_same_message_to_different_peers() {
        let candidates: Vec<ClientId> = (1001..1041).collect();
        let m = ForwardMessage { message_id: "same".into(), origin: 1000, kind: 1, hops_left: 2, ..Default::default() };
        let picks: Vec<Vec<ClientId>> = (2001..2011)
            .map(|me| {
                let Received::New { targets, .. } = Disseminator::new(me, Config::default()).on_receive(&m, None, &candidates, 0) else {
                    panic!()
                };
                targets
            })
            .collect();
        let distinct: BTreeSet<ClientId> = picks.iter().flatten().copied().collect();
        assert!(distinct.len() > 3 * 2, "10 clients x fan-out 3 reached only {} peers: {picks:?}", distinct.len());
        assert!(picks.windows(2).any(|w| w[0] != w[1]));
    }

    #[test]
    fn seen_ids_are_forgotten_after_120_s() {
        let mut d = Disseminator::new(1001, Config::default());
        let m = ForwardMessage { message_id: "old".into(), origin: 1000, kind: 1, hops_left: 0, ..Default::default() };
        assert!(matches!(d.on_receive(&m, None, &[], 0), Received::New { .. }));
        assert_eq!(d.on_receive(&m, None, &[], 119_999), Received::Duplicate);
        assert!(matches!(d.on_receive(&m, None, &[], 120_000), Received::New { .. })); // memory ran out
        d.prune(240_001);
        assert_eq!(d.seen_len(), 0);
    }

    #[test]
    fn invalid_messages_are_ignored() {
        let mut d = Disseminator::new(1001, Config::default());
        let no_id = ForwardMessage { kind: 1, hops_left: 2, ..Default::default() };
        let no_kind = ForwardMessage { message_id: "x".into(), kind: 0, hops_left: 2, ..Default::default() };
        assert_eq!(d.on_receive(&no_id, None, &[1002], 0), Received::Invalid);
        assert_eq!(d.on_receive(&no_kind, None, &[1002], 0), Received::Invalid);
        assert_eq!(d.stats().invalid, 2);
    }

    /// End to end on 30 clients in a ring with extra links: every client within 3 hops gets the
    /// message exactly once, nobody passes it on twice, and the chain stops at the hop limit.
    #[test]
    fn a_small_network_delivers_once_and_stops_at_the_hop_limit() {
        let n: u32 = 30;
        let ids: Vec<ClientId> = (1000..1000 + n).collect();
        // Each client knows its 2 ring neighbours and the client 5 places ahead.
        let peers = |c: ClientId| -> Vec<ClientId> {
            let i = c - 1000;
            vec![1000 + (i + 1) % n, 1000 + (i + n - 1) % n, 1000 + (i + 5) % n]
        };
        let mut nodes: HashMap<ClientId, Disseminator> =
            ids.iter().map(|&c| (c, Disseminator::new(c, Config::default()))).collect();

        let (m, targets) = nodes.get_mut(&1000).unwrap().originate(ForwardKind::IncidentSummary, zone(), vec![], &peers(1000), 0);
        let mut queue: VecDeque<(ClientId, ClientId, ForwardMessage, u32)> =
            targets.into_iter().map(|t| (1000, t, m.clone(), 1)).collect(); // (from, to, message, hop number)
        let mut got: HashMap<ClientId, u32> = HashMap::new(); // client -> times it used the message
        let mut max_hop = 0;
        while let Some((from, to, msg, hop)) = queue.pop_front() {
            max_hop = max_hop.max(hop);
            if let Received::New { forward, targets } = nodes.get_mut(&to).unwrap().on_receive(&msg, Some(from), &peers(to), hop as u64) {
                *got.entry(to).or_default() += 1;
                if let Some(f) = forward {
                    queue.extend(targets.into_iter().map(|t| (to, t, f.clone(), hop + 1)));
                }
            }
        }
        assert!(got.values().all(|&times| times == 1), "a client used the message twice: {got:?}");
        assert!(max_hop <= 3, "travelled {max_hop} hops");
        assert!(got.len() >= 6, "only {} clients reached", got.len());
        let sent: u64 = nodes.values().map(|d| d.stats().copies_sent).sum();
        let dups: u64 = nodes.values().map(|d| d.stats().duplicates).sum();
        assert_eq!(sent, got.len() as u64 + dups); // every copy sent was either new or a duplicate
    }

    #[test]
    fn log_rows_match_the_header() {
        let mut d = Disseminator::new(1000, Config::default());
        let (m, targets) = summary(&mut d, &[1001, 1002], 0);
        let row = DisseminationRow::originated(1000, &m, &targets, 1_700_000_000_000_000);
        let line = row.csv_line("run1");
        assert_eq!(line.split(',').count(), DisseminationRow::HEADER.split(',').count());
        assert!(line.starts_with("run1,1000,originate,"));
        assert!(line.contains(",incident_summary,2,0,new,2,"));

        let mut b = Disseminator::new(1001, Config::default());
        let first = b.on_receive(&m, Some(1000), &[1002], 1);
        let again = b.on_receive(&m, Some(1002), &[1002], 2);
        assert_eq!(DisseminationRow::received(1001, &m, Some(1002), &again, 0).result, "duplicate");
        assert_eq!(DisseminationRow::received(1001, &m, Some(1000), &first, 0).forwarded_to, 1);
    }
}
