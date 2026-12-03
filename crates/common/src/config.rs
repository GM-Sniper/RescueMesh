//! Cluster configuration, read from `config/nodes.toml` (localhost) or
//! `config/nodes.lab.toml` (the 3 real machines). Every program reads the same file:
//! a node finds itself by `--id` and treats the others as peers; a client reads
//! the node addresses.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;

use crate::domain::{Weights, Zone};
use crate::{ClientId, NodeId};
use crate::load::LoadConfig;

/// The whole config file.
#[derive(Debug, Clone, Deserialize)]
pub struct ClusterConfig {
    /// The cloud nodes. Clients are not listed: they are not peers.
    pub nodes: Vec<NodeEntry>,
    /// Intervals and timeouts. Optional in the file; missing values use the defaults.
    #[serde(default)]
    pub timing: Timing,
    /// Planner scoring weights (P2). Optional; missing values use the defaults.
    #[serde(default)]
    pub weights: Weights,
    /// Load score inputs and weights (P3). Optional; missing values use the defaults.
    #[serde(default)]
    pub load: LoadConfig,
    /// Planner workload settings (P2). Optional; missing values use defaults.
    #[serde(default)]
    pub planner: PlannerConfig,
    /// Automatic fault injection (P5). Optional; off unless `enabled = true`.
    #[serde(default)]
    pub faults: Faults,
    /// Where the shared state lives (P5, Step C). Optional; in-memory unless `backend = "s3"`.
    #[serde(default)]
    pub shared_state: SharedStateConfig,
    /// Discovery/Presence service (P1, Phase 2). Optional; missing values use the Contract's defaults.
    #[serde(default)]
    pub directory: DirectoryConfig,
    /// Client-to-client calls (P5, Phase 2). Optional; missing values use the Contract defaults.
    #[serde(default)]
    pub peer: PeerSettings,
}

/// One `[[nodes]]` entry.
#[derive(Debug, Clone, Deserialize)]
pub struct NodeEntry {
    /// Starts at 1; 0 is reserved for clients.
    pub id: NodeId,
    /// Address that peers and clients dial, e.g. "127.0.0.1:50051" or "10.0.0.11:50051".
    pub addr: String,
}

/// The `[timing]` table. In the file so stress tests can try other values without rebuilding.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default)]
pub struct Timing {
    /// How often each node sends a heartbeat to each peer.
    pub heartbeat_interval_ms: u64,
    /// Silence after which a peer is suspected down (P5's detector).
    pub suspect_after_ms: u64,
    /// Longest we wait for any reply from a peer.
    pub rpc_deadline_ms: u64,
    /// Longest we wait to open a connection to a peer.
    pub connect_timeout_ms: u64,
    /// How long an election waits for the peers' bids (P3, election design doc Section 3).
    pub bid_timeout_ms: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            heartbeat_interval_ms: 500,
            suspect_after_ms: 1500,
            rpc_deadline_ms: 1000,
            connect_timeout_ms: 500,
            bid_timeout_ms: 300,
        }
    }
}

impl Timing {
    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }
    pub fn suspect_after(&self) -> Duration {
        Duration::from_millis(self.suspect_after_ms)
    }
    pub fn rpc_deadline(&self) -> Duration {
        Duration::from_millis(self.rpc_deadline_ms)
    }
    pub fn connect_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout_ms)
    }
    pub fn bid_timeout(&self) -> Duration {
        Duration::from_millis(self.bid_timeout_ms)
    }
}

/// The `[faults]` table (P5): automatic fault injection. Off by default, so runs
/// without the table behave exactly as before. Design: `docs/p5-auto-injector-design.md`.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default)]
pub struct Faults {
    /// true = the nodes silence one of themselves on a random schedule.
    pub enabled: bool,
    /// Same seed = same victims, durations and gaps, so a run can be repeated.
    pub seed: u64,
    /// Shortest and longest silence. The spec caps it at 20 s.
    pub min_duration_ms: u64,
    pub max_duration_ms: u64,
    /// Wait between faults, counted from when every node is alive again.
    pub min_gap_ms: u64,
    pub max_gap_ms: u64,
}

impl Default for Faults {
    fn default() -> Self {
        Faults {
            enabled: false,
            seed: 42,
            min_duration_ms: 2_000,
            max_duration_ms: 20_000,
            min_gap_ms: 10_000,
            max_gap_ms: 30_000,
        }
    }
}

impl Faults {
    fn check(&self) -> anyhow::Result<()> {
        if self.min_duration_ms == 0 || self.min_duration_ms > self.max_duration_ms {
            bail!("faults: need 0 < min_duration_ms <= max_duration_ms");
        }
        if self.max_duration_ms > 20_000 {
            bail!("faults.max_duration_ms is over 20000 (the spec allows up to 20 s)");
        }
        if self.min_gap_ms == 0 || self.min_gap_ms > self.max_gap_ms {
            bail!("faults: need 0 < min_gap_ms <= max_gap_ms");
        }
        Ok(())
    }
}

/// The `[directory]` table (P1, Phase 2): the Discovery/Presence service on the nodes.
/// Defaults are the Phase 2 Contract's. Same values on all 3 nodes.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DirectoryConfig {
    /// How long a registration stays live after the last Register or presence heartbeat, counted
    /// by each node from its own receipt time. Contract default: 30 s (3 missed heartbeats).
    pub registration_lease_ms: u64,
    /// Client side: how often a client sends its presence heartbeat to all three nodes. Must be
    /// shorter than the lease. Contract default: 10 s.
    pub heartbeat_interval_ms: u64,
    /// How long a note waits for its recipient (node's clock). Contract default: 120 s.
    pub note_lifetime_ms: u64,
    /// Most notes kept per recipient; past this the oldest is dropped. Contract default: 20.
    pub notes_per_client: usize,
    /// Client side: how long one directory call to one node may take before that node counts as
    /// silent for this try. Contract contact timeout: 1 s.
    pub call_timeout_ms: u64,
    /// Client side: after a call that changes the directory succeeded on at least one node, each
    /// node that did not answer gets it again in the background until it answers (or a newer
    /// call replaces it, or the client is disconnected): no fixed count, so a mute of any length
    /// is covered. This is the first wait; it doubles after each silent try.
    pub retry_gap_ms: u64,
    /// Client side: the longest wait between those resends, so a node that stays dead costs one
    /// small call per this period. Default 30 s.
    pub retry_gap_max_ms: u64,
}

impl Default for DirectoryConfig {
    fn default() -> Self {
        DirectoryConfig {
            registration_lease_ms: 30_000,
            heartbeat_interval_ms: 10_000,
            note_lifetime_ms: 120_000,
            notes_per_client: 20,
            call_timeout_ms: 1_000,
            retry_gap_ms: 2_000,
            retry_gap_max_ms: 30_000,
        }
    }
}

impl DirectoryConfig {
    fn check(&self) -> anyhow::Result<()> {
        if self.registration_lease_ms == 0 || self.note_lifetime_ms == 0 {
            bail!("directory: registration_lease_ms and note_lifetime_ms must be greater than 0");
        }
        if self.notes_per_client == 0 {
            bail!("directory.notes_per_client must be at least 1");
        }
        if self.call_timeout_ms == 0 || self.retry_gap_ms == 0 {
            bail!("directory: call_timeout_ms and retry_gap_ms must be greater than 0");
        }
        if self.retry_gap_max_ms < self.retry_gap_ms {
            bail!("directory.retry_gap_max_ms must be at least retry_gap_ms");
        }
        if self.heartbeat_interval_ms == 0 || self.heartbeat_interval_ms >= self.registration_lease_ms {
            bail!("directory.heartbeat_interval_ms must be greater than 0 and shorter than registration_lease_ms");
        }
        Ok(())
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }

    /// The wait after `gap`: twice as long, but never more than `retry_gap_max_ms`.
    pub fn next_retry_gap(&self, gap: Duration) -> Duration {
        (gap * 2).min(Duration::from_millis(self.retry_gap_max_ms))
    }

    pub fn call_timeout(&self) -> Duration {
        Duration::from_millis(self.call_timeout_ms)
    }

    pub fn retry_gap(&self) -> Duration {
        Duration::from_millis(self.retry_gap_ms)
    }
}

/// The `[peer]` table (P5, Phase 2): direct client-to-client calls. The defaults are the
/// Contract's; the table lets a run try other values without rebuilding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PeerSettings {
    /// Wait this long for a peer before treating it as silent.
    pub contact_timeout_ms: u64,
    /// Keep the reply to a message_id this long, so a retry gets the same answer.
    pub reply_memory_ms: u64,
    /// Drop a subscriber after this many failed pushes in a row.
    pub max_failed_pushes: u32,
}

impl Default for PeerSettings {
    fn default() -> Self {
        PeerSettings {
            contact_timeout_ms: 1_000,
            reply_memory_ms: 120_000,
            max_failed_pushes: 2,
        }
    }
}

impl PeerSettings {
    pub fn contact_timeout(&self) -> Duration {
        Duration::from_millis(self.contact_timeout_ms)
    }
    pub fn reply_memory(&self) -> Duration {
        Duration::from_millis(self.reply_memory_ms)
    }

    pub fn check(&self) -> anyhow::Result<()> {
        if self.contact_timeout_ms == 0 {
            bail!("peer.contact_timeout_ms must be greater than zero");
        }
        // A retry comes after one or more contact timeouts; it must still find the reply,
        // or the owner would decide twice for one message_id.
        if self.reply_memory_ms < 10 * self.contact_timeout_ms {
            bail!("peer.reply_memory_ms must be at least 10 x contact_timeout_ms");
        }
        if self.max_failed_pushes == 0 {
            bail!("peer.max_failed_pushes must be at least 1");
        }
        Ok(())
    }
}

/// Which shared-state backend the nodes use. Lower-case in the file: "memory" or "s3".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateBackend {
    /// One private in-memory store per node (P4's `InMemoryStore`). Nothing is shared.
    Memory,
    /// SeaweedFS through its S3 gateway.
    S3,
}

/// The `[shared_state]` table (P5, Step C). In-memory by default, so runs without the
/// table behave exactly as before.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SharedStateConfig {
    pub backend: StateBackend,
    /// 127.0.0.1 = the gateway on this node's own machine (one per machine in the lab).
    pub endpoint: String,
    /// Reset between runs = DELETE this bucket. Never a new bucket name per run.
    pub bucket: String,
    /// A resource claim frees itself after this if its request never commits.
    pub lease_ms: u64,
    /// Per HTTP call, not per request.
    pub request_timeout_ms: u64,
    /// P4 (D-18): how long a Deregister's tombstone is kept (Contract decision: 60 s).
    pub directory_tombstone_ms: u64,
    /// P4 (D-19): how often each node runs an anti-entropy round with one live peer.
    pub directory_sync_ms: u64,
    /// P4 (D-17): how often each node removes expired entries and old tombstones.
    pub directory_sweep_ms: u64,
}

impl Default for SharedStateConfig {
    fn default() -> Self {
        SharedStateConfig {
            backend: StateBackend::Memory,
            endpoint: "http://127.0.0.1:8333".into(),
            bucket: "rescuemesh".into(),
            lease_ms: 10_000,
            // Racing writers can wait ~1 s on the gateway's lock (measured Oct 31).
            request_timeout_ms: 2_500,
            directory_tombstone_ms: 60_000,
            directory_sync_ms: 30_000,
            directory_sweep_ms: 1_000,
        }
    }
}

impl SharedStateConfig {
    fn check(&self) -> anyhow::Result<()> {
        if self.backend == StateBackend::S3 {
            if !self.endpoint.starts_with("http://") {
                bail!("shared_state.endpoint must start with http:// (got {:?})", self.endpoint);
            }
            if self.bucket.is_empty() || self.bucket.contains('/') {
                bail!("shared_state.bucket must be a plain name");
            }
        }
        if self.request_timeout_ms == 0 {
            bail!("shared_state.request_timeout_ms must be greater than zero");
        }
        if self.directory_tombstone_ms == 0 || self.directory_sync_ms == 0 || self.directory_sweep_ms == 0 {
            bail!("shared_state.directory_tombstone_ms, directory_sync_ms and directory_sweep_ms must be greater than zero");
        }
        // The commit gives up if half the lease passes before the record is written,
        // so the lease must comfortably exceed a few HTTP calls.
        if self.lease_ms < 4 * self.request_timeout_ms {
            bail!("shared_state.lease_ms must be at least 4 x request_timeout_ms");
        }
        Ok(())
    }
}

impl ClusterConfig {
    /// Reads and checks the file. A mistake fails here, at startup, with a clear message.
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read config file {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("bad config file {}", path.display()))
    }

    /// Parses and checks config text (separate from `load` so tests need no file).
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let cfg: ClusterConfig = toml::from_str(text)?;
        cfg.check()?;
        Ok(cfg)
    }

    fn check(&self) -> anyhow::Result<()> {
        if self.nodes.is_empty() {
            bail!("no [[nodes]] listed");
        }
        let mut seen = HashSet::new();
        for n in &self.nodes {
            if n.id == 0 {
                bail!("node id 0 is reserved for clients; ids start at 1");
            }
            if !seen.insert(n.id) {
                bail!("node id {} is listed twice", n.id);
            }
            n.addr
                .parse::<SocketAddr>()
                .with_context(|| format!("node {}: addr {:?} is not ip:port", n.id, n.addr))?;
        }

        if self.timing.suspect_after_ms <= self.timing.heartbeat_interval_ms {
            bail!("timing.suspect_after_ms must be longer than heartbeat_interval_ms");
        }
        if self.timing.bid_timeout_ms == 0 {
            bail!("timing.bid_timeout_ms must be greater than 0 (0 would end every election before a peer's bid arrives)");
        }
        self.load.check()?;

        if self.planner.workload_incidents == 0
            || self.planner.workload_resources == 0
            || self.planner.iterations == 0
        {
            bail!("planner workload settings must all be greater than zero");
        }

        self.faults.check()?;
        self.shared_state.check()?;
        self.directory.check()?;
        self.peer.check()?;
        Ok(())
    }

    /// The entry for node `id`, if it is listed.
    pub fn node(&self, id: NodeId) -> Option<&NodeEntry> {
        self.nodes.iter().find(|n| n.id == id)
    }

    /// Every node except `me`.
    pub fn peers(&self, me: NodeId) -> impl Iterator<Item = &NodeEntry> {
        self.nodes.iter().filter(move |n| n.id != me)
    }
}

/// Lowest client ID (Phase 2). Node IDs are small (1 to 3), so client IDs from here up never clash with them.
pub const FIRST_CLIENT_ID: ClientId = 10_000;

/// Who a client is (Phase 2, P1). Sent to the cloud in every Register.
/// Each client has its own: read from a `[client]` table in its own file (`config/client.example.toml`),
/// or built in code with `ClientIdentity::new` (the simulator runs many clients in one process).
/// The cluster file (`nodes.toml`) stays the same on every machine and holds no client.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)] // a misspelt key fails at startup instead of being ignored
pub struct ClientIdentity {
    /// From `FIRST_CLIENT_ID` up, unique per client.
    pub client_id: ClientId,
    /// Free text, e.g. "hospital" or "fire station".
    pub role: String,
    /// Where the client is now, on the 5x5 grid. In the file: `zone = { x = 2, y = 3 }`.
    pub zone: Zone,
    /// "ip:port" of this client's Peer listener. Also published in the directory as the
    /// endpoint other clients dial, so it must be a real address: not 0.0.0.0, not port 0.
    pub listen_addr: String,
}

/// The client file: one `[client]` table, and optionally the resources it lends.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientFile {
    client: ClientIdentity,
    #[serde(default)]
    offers: Vec<OfferConfig>,
}

/// One resource a client lends to other clients (Phase 2): an `[[offers]]` block in its client
/// file. Published in the directory with every Register.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfferConfig {
    /// Unique among this client's offers, and not 0.
    pub resource_id: u64,
    /// "ambulance", "fire_truck", "rescue_team" or "supply_truck".
    pub resource_type: String,
    /// How many units, at least 1.
    pub quantity: u32,
    /// The longest lease this client grants, in ms. Default 10 000 (the Contract's default).
    #[serde(default = "default_offer_lease_ms")]
    pub lease_ms: u64,
}

fn default_offer_lease_ms() -> u64 {
    10_000
}

/// The resource types an offer may name, as written in the client file.
pub const OFFER_TYPES: [&str; 4] = ["ambulance", "fire_truck", "rescue_team", "supply_truck"];

/// Reads a client file with its offers (the `peer` program). Same checks as `ClientIdentity::load`,
/// plus the offers'.
pub fn load_client_file(path: impl AsRef<Path>) -> anyhow::Result<(ClientIdentity, Vec<OfferConfig>)> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read client file {}", path.display()))?;
    parse_client_file(&text).with_context(|| format!("bad client file {}", path.display()))
}

/// Parses and checks client file text with its offers.
pub fn parse_client_file(text: &str) -> anyhow::Result<(ClientIdentity, Vec<OfferConfig>)> {
    let file: ClientFile = toml::from_str(text)?;
    file.client.check()?;
    let mut seen = HashSet::new();
    for o in &file.offers {
        if o.resource_id == 0 {
            bail!("client {}: an offer has resource_id 0", file.client.client_id);
        }
        if !seen.insert(o.resource_id) {
            bail!("client {}: resource_id {} is offered twice", file.client.client_id, o.resource_id);
        }
        if !OFFER_TYPES.contains(&o.resource_type.as_str()) {
            bail!(
                "client {}: resource {} has type {:?}; use one of {}",
                file.client.client_id,
                o.resource_id,
                o.resource_type,
                OFFER_TYPES.join(", ")
            );
        }
        if o.quantity == 0 {
            bail!("client {}: resource {} has quantity 0", file.client.client_id, o.resource_id);
        }
        if o.lease_ms == 0 {
            bail!("client {}: resource {} has lease_ms 0", file.client.client_id, o.resource_id);
        }
    }
    Ok((file.client, file.offers))
}

impl ClientIdentity {
    /// Builds and checks an identity in code (the simulator's way).
    pub fn new(
        client_id: ClientId,
        role: impl Into<String>,
        zone: Zone,
        listen_addr: impl Into<String>,
    ) -> anyhow::Result<Self> {
        let me = Self {
            client_id,
            role: role.into(),
            zone,
            listen_addr: listen_addr.into(),
        };
        me.check()?;
        Ok(me)
    }

    /// Reads and checks a client file. A mistake fails here, at startup, with a clear message.
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read client file {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("bad client file {}", path.display()))
    }

    /// Parses and checks client file text (separate from `load` so tests need no file).
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let file: ClientFile = toml::from_str(text)?;
        file.client.check()?;
        Ok(file.client)
    }

    /// The same checks for a file and for `new`.
    pub fn check(&self) -> anyhow::Result<()> {
        if self.client_id < FIRST_CLIENT_ID {
            bail!(
                "client_id {} is below {FIRST_CLIENT_ID}; client ids start at {FIRST_CLIENT_ID} so they never clash with node ids",
                self.client_id
            );
        }
        if self.role.trim().is_empty() {
            bail!("client {}: role is empty", self.client_id);
        }
        if self.zone.x >= Zone::GRID || self.zone.y >= Zone::GRID {
            bail!(
                "client {}: zone ({}, {}) is off the grid; x and y must be 0 to {}",
                self.client_id,
                self.zone.x,
                self.zone.y,
                Zone::GRID - 1
            );
        }
        let addr: SocketAddr = self.listen_addr.parse().with_context(|| {
            format!(
                "client {}: listen_addr {:?} is not ip:port",
                self.client_id, self.listen_addr
            )
        })?;
        if addr.ip().is_unspecified() {
            bail!(
                "client {}: listen_addr {} is published to other clients as the endpoint; use this machine's IP, not 0.0.0.0",
                self.client_id,
                self.listen_addr
            );
        }
        if addr.port() == 0 {
            bail!(
                "client {}: listen_addr {} needs a real port, not 0, because other clients dial it",
                self.client_id,
                self.listen_addr
            );
        }
        Ok(())
    }
}

/// Controls the extra deterministic work performed by the planner.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default)]
pub struct PlannerConfig {
    /// Number of incidents represented in the workload model.
    pub workload_incidents: usize,

    /// Number of resources represented in the workload model.
    pub workload_resources: usize,

    /// Number of times to process the incident-resource pairs.
    pub iterations: usize,
}

impl Default for PlannerConfig {
    fn default() -> Self {
        Self {
            workload_incidents: 10,
            workload_resources: 20,
            iterations: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const THREE_NODES: &str = r#"
        [[nodes]]
        id = 1
        addr = "127.0.0.1:50051"
        [[nodes]]
        id = 2
        addr = "127.0.0.1:50052"
        [[nodes]]
        id = 3
        addr = "127.0.0.1:50053"
    "#;

    #[test]
    fn faults_are_off_by_default_and_checked() {
        let cfg = ClusterConfig::parse(THREE_NODES).unwrap();
        assert!(!cfg.faults.enabled);
        let on = format!("{THREE_NODES}\n[faults]\nenabled = true\nseed = 7\n");
        let cfg = ClusterConfig::parse(&on).unwrap();
        assert!(cfg.faults.enabled);
        assert_eq!(cfg.faults.seed, 7);
        assert_eq!(cfg.faults.max_duration_ms, 20_000); // other values keep their defaults
        for bad in [
            "max_duration_ms = 25000",
            "min_duration_ms = 0",
            "min_duration_ms = 5000\nmax_duration_ms = 3000",
            "min_gap_ms = 0",
        ] {
            let text = format!("{THREE_NODES}\n[faults]\n{bad}\n");
            assert!(ClusterConfig::parse(&text).is_err(), "should refuse: {bad}");
        }
    }

        #[test]
    fn shared_state_is_in_memory_by_default_and_checked() {
        let cfg = ClusterConfig::parse(THREE_NODES).unwrap();
        assert_eq!(cfg.shared_state.backend, StateBackend::Memory);
        let on = format!("{THREE_NODES}\n[shared_state]\nbackend = \"s3\"\nbucket = \"run7\"\n");
        let cfg = ClusterConfig::parse(&on).unwrap();
        assert_eq!(cfg.shared_state.backend, StateBackend::S3);
        assert_eq!(cfg.shared_state.bucket, "run7");
        assert_eq!(cfg.shared_state.lease_ms, 10_000);
        for bad in [
            "backend = \"s3\"\nendpoint = \"127.0.0.1:8333\"",
            "backend = \"s3\"\nbucket = \"a/b\"",
            "lease_ms = 1000",
            "backend = \"dfs\"",
        ] {
            let text = format!("{THREE_NODES}\n[shared_state]\n{bad}\n");
            assert!(ClusterConfig::parse(&text).is_err(), "should be refused: {bad}");
        }
    }

    #[test]
    fn peer_settings_default_to_the_contract_and_are_checked() {
        let cfg = ClusterConfig::parse(THREE_NODES).unwrap();
        assert_eq!(cfg.peer, PeerSettings::default());
        assert_eq!(cfg.peer.contact_timeout(), Duration::from_millis(1_000));
        assert_eq!(cfg.peer.reply_memory(), Duration::from_millis(120_000));
        assert_eq!(cfg.peer.max_failed_pushes, 2);

        let some = format!("{THREE_NODES}\n[peer]\ncontact_timeout_ms = 500\n");
        let cfg = ClusterConfig::parse(&some).unwrap();
        assert_eq!(cfg.peer.contact_timeout_ms, 500);
        assert_eq!(cfg.peer.reply_memory_ms, 120_000); // other values keep their defaults

        for bad in [
            "contact_timeout_ms = 0",
            "reply_memory_ms = 5000",                         // under 10 x the 1 s default timeout
            "contact_timeout_ms = 20000",                     // 120 s memory is under 10 x 20 s
            "max_failed_pushes = 0",
        ] {
            let text = format!("{THREE_NODES}\n[peer]\n{bad}\n");
            assert!(ClusterConfig::parse(&text).is_err(), "should be refused: {bad}");
        }
    }

    #[test]
    fn client_file_offers_are_read_and_checked() {
        let base = "[client]
client_id = 10001
role = \"hospital\"
zone = { x = 2, y = 3 }
listen_addr = \"127.0.0.1:60001\"
";
        let (me, offers) = parse_client_file(base).unwrap();
        assert_eq!((me.client_id, offers.len()), (10_001, 0), "offers are optional");
        let one = format!("{base}[[offers]]
resource_id = 101
resource_type = \"ambulance\"
quantity = 2
");
        let (_, offers) = parse_client_file(&one).unwrap();
        assert_eq!(offers, vec![OfferConfig { resource_id: 101, resource_type: "ambulance".into(), quantity: 2, lease_ms: 10_000 }]);
        for bad in [
            "resource_id = 0
resource_type = \"ambulance\"
quantity = 1",
            "resource_id = 1
resource_type = \"boat\"
quantity = 1",
            "resource_id = 1
resource_type = \"ambulance\"
quantity = 0",
            "resource_id = 1
resource_type = \"ambulance\"
quantity = 1
lease_ms = 0",
        ] {
            assert!(parse_client_file(&format!("{base}[[offers]]
{bad}
")).is_err(), "should be refused: {bad}");
        }
        let twice = format!("{one}[[offers]]
resource_id = 101
resource_type = \"fire_truck\"
quantity = 1
");
        assert!(parse_client_file(&twice).is_err(), "the same resource_id twice");
    }

    #[test]
    fn minimal_file_uses_defaults() {
        let cfg = ClusterConfig::parse(THREE_NODES).unwrap();
        assert_eq!(cfg.timing.heartbeat_interval_ms, 500);
        assert_eq!(cfg.weights, Weights::default());
        let peers: Vec<NodeId> = cfg.peers(2).map(|n| n.id).collect();
        assert_eq!(peers, vec![1, 3]);
        assert!(cfg.node(4).is_none());
    }

    #[test]
    fn partial_tables_keep_other_defaults() {
        let text =
            format!("{THREE_NODES}\n[timing]\nrpc_deadline_ms = 300\n[weights]\nage = 0.9\n");
        let cfg = ClusterConfig::parse(&text).unwrap();
        assert_eq!(cfg.timing.rpc_deadline_ms, 300);
        assert_eq!(cfg.timing.heartbeat_interval_ms, 500);
        assert_eq!(cfg.timing.bid_timeout(), Duration::from_millis(300), "missing = the default");
        assert_eq!(cfg.weights.age, 0.9);
        assert_eq!(cfg.weights.severity, 0.6);
    }

    #[test]
    fn shipped_localhost_file_is_valid() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/nodes.toml");
        let cfg = ClusterConfig::load(path).unwrap();
        assert_eq!(cfg.nodes.len(), 3);
    }

    #[test]
    fn shipped_lab_file_uses_the_shared_storage() {
        // The lab file must say s3 itself: a node started without a manual edit must not run
        // on a private memory store (memory is only the documented fallback).
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/nodes.lab.toml");
        let mut text = std::fs::read_to_string(path).unwrap();
        for ip in ["10.0.0.1", "10.0.0.2", "10.0.0.3"] {
            text = text.replacen("\"REPLACE-ME:", &format!("\"{ip}:"), 1);
        }
        let cfg = ClusterConfig::parse(&text).unwrap();
        assert_eq!(cfg.nodes.len(), 3);
        assert_eq!(cfg.shared_state.backend, StateBackend::S3);
        // The gateway is set in the file itself, on its own line (not swallowed by a comment,
        // which would silently fall back to the built-in default).
        assert!(
            text.lines().any(|l| l.trim_start().starts_with("endpoint = \"http://")),
            "the lab file must set shared_state.endpoint on its own line"
        );
        assert_eq!(cfg.shared_state.endpoint, "http://127.0.0.1:8333");
    }

    #[test]
    fn rejects_mistakes() {
        let dup = THREE_NODES.replace("id = 3", "id = 2");
        assert!(ClusterConfig::parse(&dup).is_err());
        let zero = THREE_NODES.replace("id = 1", "id = 0");
        assert!(ClusterConfig::parse(&zero).is_err());
        let bad_addr = THREE_NODES.replace("127.0.0.1:50053", "localhost");
        assert!(ClusterConfig::parse(&bad_addr).is_err());
        let bad_timing = format!("{THREE_NODES}\n[timing]\nsuspect_after_ms = 400\n");
        assert!(ClusterConfig::parse(&bad_timing).is_err());
        let no_bid_wait = format!("{THREE_NODES}\n[timing]\nbid_timeout_ms = 0\n");
        assert!(ClusterConfig::parse(&no_bid_wait).is_err());
        let bad_load = format!("{THREE_NODES}\n[load]\nqueue_max = 0\n");
        assert!(ClusterConfig::parse(&bad_load).is_err());
    }

    #[test]
    fn directory_uses_contract_defaults_and_is_checked() {
        let cfg = ClusterConfig::parse(THREE_NODES).unwrap();
        assert_eq!(cfg.directory.registration_lease_ms, 30_000);
        assert_eq!(cfg.directory.heartbeat_interval(), Duration::from_secs(10));
        assert_eq!(cfg.directory.note_lifetime_ms, 120_000);
        assert_eq!(cfg.directory.notes_per_client, 20);
        assert_eq!(cfg.directory.call_timeout(), Duration::from_secs(1));
        assert_eq!(cfg.directory.retry_gap(), Duration::from_secs(2));
        // 2 s, 4, 8, 16, then capped at 30 s.
        let mut gap = cfg.directory.retry_gap();
        let mut gaps = vec![gap];
        for _ in 0..5 {
            gap = cfg.directory.next_retry_gap(gap);
            gaps.push(gap);
        }
        assert_eq!(gaps, [2, 4, 8, 16, 30, 30].map(Duration::from_secs));
        let some = format!("{THREE_NODES}\n[directory]\nregistration_lease_ms = 60000\n");
        let cfg = ClusterConfig::parse(&some).unwrap();
        assert_eq!(cfg.directory.registration_lease_ms, 60_000);
        assert_eq!(cfg.directory.notes_per_client, 20); // the others keep their defaults
        for bad in [
            "registration_lease_ms = 0",
            "heartbeat_interval_ms = 0",
            "heartbeat_interval_ms = 30000", // not shorter than the 30 s lease
            "note_lifetime_ms = 0",
            "notes_per_client = 0",
            "call_timeout_ms = 0",
            "retry_gap_ms = 0",
            "retry_gap_ms = 5000\nretry_gap_max_ms = 1000",
            "note_lifetime = 5",
        ] {
            let text = format!("{THREE_NODES}\n[directory]\n{bad}\n");
            assert!(ClusterConfig::parse(&text).is_err(), "should refuse: {bad}");
        }
    }

    const ONE_CLIENT: &str = r#"
        [client]
        client_id = 10001
        role = "hospital"
        zone = { x = 2, y = 3 }
        listen_addr = "127.0.0.1:60001"
    "#;

    #[test]
    fn client_file_is_read() {
        let me = ClientIdentity::parse(ONE_CLIENT).unwrap();
        assert_eq!(me.client_id, 10_001);
        assert_eq!(me.role, "hospital");
        assert_eq!(me.zone, Zone::new(2, 3));
        assert_eq!(me.listen_addr, "127.0.0.1:60001");
    }

    #[test]
    fn client_built_in_code_matches_the_file() {
        let me = ClientIdentity::new(10_001, "hospital", Zone::new(2, 3), "127.0.0.1:60001").unwrap();
        assert_eq!(me, ClientIdentity::parse(ONE_CLIENT).unwrap());
        assert!(ClientIdentity::new(FIRST_CLIENT_ID, "x", Zone::new(0, 0), "10.0.0.5:60000").is_ok()); // the lowest id is allowed
    }

    #[test]
    fn shipped_client_example_is_valid() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/client.example.toml");
        ClientIdentity::load(path).unwrap();
    }

    #[test]
    fn client_mistakes_are_refused() {
        for (from, to) in [
            ("client_id = 10001", "client_id = 9999"),      // below FIRST_CLIENT_ID
            ("client_id = 10001", "client_id = 2"),         // a node's id
            ("role = \"hospital\"", "role = \"  \""),       // empty role
            ("x = 2", "x = 5"),                             // off the grid
            ("y = 3", "y = 9"),                             // off the grid
            ("127.0.0.1:60001", "localhost:60001"),         // not ip:port
            ("127.0.0.1:60001", "0.0.0.0:60001"),           // nobody can dial 0.0.0.0
            ("127.0.0.1:60001", "127.0.0.1:0"),             // nobody can dial port 0
            ("client_id = 10001", "client-id = 10001"),     // misspelt key
        ] {
            let text = ONE_CLIENT.replace(from, to);
            assert!(ClientIdentity::parse(&text).is_err(), "should refuse: {to}");
        }
        assert!(ClientIdentity::parse("").is_err(), "no [client] table");
        // Zone::new wraps onto the grid (5 becomes 0), so build an off-grid zone directly
        let off_grid = Zone { x: 2, y: 5 };
        assert!(ClientIdentity::new(10_001, "hospital", off_grid, "127.0.0.1:60001").is_err());
    }
}
