//! Cluster coordination layer for the ember server.
//!
//! Wraps the ember-cluster crate's types into a server-integrated
//! coordinator that handles gossip networking, cluster commands,
//! and slot ownership validation.
//!
//! Cluster configuration follows the Redis Cluster model. Each node owns
//! its slots at a config epoch and announces them over gossip; when two
//! nodes claim a slot, the higher epoch wins. Failover elections run over
//! gossip as well, and a promoted replica claims its slots at a new epoch.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use ember_cluster::{
    gossip_port, ClusterNode, ClusterSecret, ClusterState, ConfigParseError, Election,
    GossipConfig, GossipEngine, MigrationManager, NodeId, NodeRole, PeerRole, SLOT_COUNT,
};
use ember_core::Engine;
use ember_protocol::Frame;
use tokio::net::UdpSocket;
use tokio::sync::Notify;
use tracing::error;

mod commands;
mod failover;
mod gossip;
mod replication;

pub(crate) use self::failover::FailoverMode;

/// Minimum gossip protocol period passed to `tokio::time::interval`.
const MIN_PROTOCOL_PERIOD: Duration = Duration::from_millis(1);

/// How long a node removed with `CLUSTER FORGET` is ignored if re-announced
/// over gossip (matching Redis Cluster's 60-second blacklist).
pub(super) const FORGET_BAN_DURATION: Duration = Duration::from_secs(60);

/// Where a command's keys are served, from [`ClusterCoordinator::check_command`].
#[derive(Debug, PartialEq)]
pub enum SlotCheck {
    /// Run the command here.
    Local,
    /// Reply with this error instead: MOVED, CLUSTERDOWN or TRYAGAIN.
    Reply(Frame),
    /// The slot is moving to `addr`. Serve the command here if its keys
    /// are still here, and send the client there with ASK if they are gone.
    AskIfMissing { slot: u16, addr: String },
}

/// Snapshot of cluster health for the /health HTTP endpoint.
pub struct ClusterHealthSummary {
    pub state: String,
    pub known_nodes: usize,
    pub slots_assigned: usize,
}

/// Integration struct wrapping cluster crate types for the running server.
///
/// Thread-safe via interior mutability: standard synchronous locks protect
/// fast in-memory topology/gossip/migration state (never held across `.await`),
/// while `save_lock` serializes async disk writes to `nodes.conf`.
pub struct ClusterCoordinator {
    state: RwLock<ClusterState>,
    gossip: Mutex<GossipEngine>,
    migration: RwLock<MigrationManager>,
    local_id: NodeId,
    gossip_port_offset: u16,
    gossip_protocol_period: Duration,
    /// local data-plane bind address (used to compute replication port)
    bind_addr: SocketAddr,
    /// bound UDP socket for gossip, initialized once by `spawn_gossip`
    udp_socket: OnceLock<Arc<UdpSocket>>,
    /// directory for nodes.conf persistence (None disables saving)
    data_dir: Option<PathBuf>,
    /// held for the whole of each nodes.conf save, so saves don't share
    /// the tmp file and the last one written holds the newest state
    save_lock: tokio::sync::Mutex<()>,
    /// engine handle for replication; set once during startup
    engine: OnceLock<Arc<Engine>>,
    /// in-progress automatic failover election (we are the candidate).
    election: Mutex<Option<ElectionAttempt>>,
    /// set while this node runs election rounds, so failure reports that
    /// overlap don't start a second, concurrent election
    electing: AtomicBool,
    /// wakes an in-progress election round as soon as this node promotes
    election_notify: Notify,
    /// the replication offset this replica has applied, summed over the
    /// shards. gossip advertises it so replicas of a failed primary can
    /// rank themselves in an election.
    repl_offset: Arc<AtomicU64>,
    /// `true` while this replica is executing a full resync (or if one
    /// failed mid-way without completing). automatic failover refuses to
    /// promote a replica while syncing.
    repl_syncing: Arc<AtomicBool>,
    /// the replica this node last voted for to replace each failed
    /// primary, and when. it votes for one replica per failed primary at a
    /// time, so two replicas of the same primary can't both win.
    failover_votes: Mutex<HashMap<NodeId, (NodeId, Instant)>>,
    /// nodes recently removed via `CLUSTER FORGET`, mapped to when they were
    /// forgotten. re-announcements over gossip are ignored for
    /// [`FORGET_BAN_DURATION`].
    forgotten: Mutex<HashMap<NodeId, Instant>>,
    /// optional shared secret for authenticating cluster transport messages.
    secret: Option<Arc<ClusterSecret>>,
    /// the task pulling data from our primary, while this node is a replica
    replication_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Tracks an in-progress automatic failover election that this node initiated.
pub(super) struct ElectionAttempt {
    inner: Election,
    /// The primaries allowed to vote, fixed when the election starts. Votes
    /// from anyone else are ignored.
    voters: HashSet<NodeId>,
}

impl std::fmt::Debug for ClusterCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterCoordinator")
            .field("local_id", &self.local_id)
            .finish_non_exhaustive()
    }
}

/// Converts a topology node's role and primary link to gossip's [`PeerRole`].
fn node_peer_role(node: &ClusterNode) -> PeerRole {
    match node.role {
        NodeRole::Primary => PeerRole::Primary,
        NodeRole::Replica => PeerRole::Replica(node.replicates),
    }
}

impl ClusterCoordinator {
    /// Creates a new cluster coordinator.
    ///
    /// # Errors
    ///
    /// Returns an error if `bind_addr.port() + gossip_config.gossip_port_offset` overflows `u16`.
    pub fn new(
        local_id: NodeId,
        bind_addr: SocketAddr,
        gossip_config: GossipConfig,
        bootstrap: bool,
        data_dir: Option<PathBuf>,
        secret: Option<Arc<ClusterSecret>>,
    ) -> Result<Self, String> {
        let port_offset = gossip_config.gossip_port_offset;
        let protocol_period = gossip_config.protocol_period.max(MIN_PROTOCOL_PERIOD);
        let port = gossip_port(bind_addr.port(), port_offset).ok_or_else(|| {
            format!(
                "gossip port overflow: {} + {} exceeds u16 range",
                bind_addr.port(),
                port_offset
            )
        })?;
        let gossip_addr = SocketAddr::new(bind_addr.ip(), port);

        let mut gossip = GossipEngine::new(local_id, gossip_addr, gossip_config);

        let state = if bootstrap {
            let mut node = ClusterNode::new(local_id, bind_addr, PeerRole::Primary, port_offset);
            node.set_myself();
            let cs = ClusterState::single_node(node);
            // Populate local_slots so Welcome replies correctly advertise all owned slots
            // instead of sending an empty list and triggering a stale SlotsChanged event.
            gossip.set_local_slots(cs.slot_map.slots_for_node(local_id), cs.local_epoch());
            cs
        } else {
            let mut cs = ClusterState::new(local_id);
            let mut node = ClusterNode::new(local_id, bind_addr, PeerRole::Primary, port_offset);
            node.set_myself();
            cs.add_node(node);
            cs
        };

        Ok(Self::from_parts(
            state,
            gossip,
            port_offset,
            protocol_period,
            bind_addr,
            data_dir,
            secret,
        ))
    }

    /// Restores a cluster coordinator from a previously saved `nodes.conf`.
    ///
    /// The gossip engine is seeded with peer addresses from the loaded state
    /// so it can reconnect to existing cluster members.
    pub fn from_config(
        data: &str,
        bind_addr: SocketAddr,
        gossip_config: GossipConfig,
        data_dir: PathBuf,
        secret: Option<Arc<ClusterSecret>>,
    ) -> Result<Self, ConfigParseError> {
        let (state, incarnation) = ClusterState::from_nodes_conf(data)?;
        let local_id = state.local_id;
        let port_offset = gossip_config.gossip_port_offset;
        let protocol_period = gossip_config.protocol_period.max(MIN_PROTOCOL_PERIOD);

        let port = gossip_port(bind_addr.port(), port_offset).ok_or_else(|| {
            ConfigParseError::InvalidAddress(format!(
                "gossip port overflow: {} + {} exceeds u16 range",
                bind_addr.port(),
                port_offset
            ))
        })?;
        let gossip_addr = SocketAddr::new(bind_addr.ip(), port);

        let mut gossip = GossipEngine::new(local_id, gossip_addr, gossip_config);

        // restore incarnation so we don't regress
        gossip.set_incarnation(incarnation);

        let mut slots_by_node = state.slot_map.slots_by_node();

        // seed gossip with known peers with their saved roles and slots, so
        // this node doesn't describe them as empty primaries until gossip
        // catches up
        for node in state.nodes.values() {
            if node.id != local_id {
                gossip.add_known_node(
                    node.id,
                    node.cluster_bus_addr,
                    node_peer_role(node),
                    slots_by_node.remove(&node.id).unwrap_or_default(),
                    node.config_epoch,
                );
            }
        }

        // set local slots and role in gossip engine
        let local_slots = slots_by_node.remove(&local_id).unwrap_or_default();
        gossip.set_local_slots(local_slots, state.local_epoch());
        let local_role = state.local_node().map_or(PeerRole::Primary, node_peer_role);
        gossip.set_local_role(local_role);

        Ok(Self::from_parts(
            state,
            gossip,
            port_offset,
            protocol_period,
            bind_addr,
            Some(data_dir),
            secret,
        ))
    }

    fn from_parts(
        state: ClusterState,
        gossip: GossipEngine,
        gossip_port_offset: u16,
        gossip_protocol_period: Duration,
        bind_addr: SocketAddr,
        data_dir: Option<PathBuf>,
        secret: Option<Arc<ClusterSecret>>,
    ) -> Self {
        let local_id = state.local_id;
        Self {
            state: RwLock::new(state),
            gossip: Mutex::new(gossip),
            migration: RwLock::new(MigrationManager::new()),
            local_id,
            gossip_port_offset,
            gossip_protocol_period,
            bind_addr,
            udp_socket: OnceLock::new(),
            data_dir,
            save_lock: tokio::sync::Mutex::new(()),
            engine: OnceLock::new(),
            election: Mutex::new(None),
            electing: AtomicBool::new(false),
            election_notify: Notify::new(),
            repl_offset: Arc::default(),
            repl_syncing: Arc::new(AtomicBool::new(false)),
            failover_votes: Mutex::new(HashMap::new()),
            forgotten: Mutex::new(HashMap::new()),
            secret,
            replication_task: Mutex::new(None),
        }
    }

    pub(super) fn read_state(&self) -> RwLockReadGuard<'_, ClusterState> {
        self.state.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn write_state(&self) -> RwLockWriteGuard<'_, ClusterState> {
        self.state.write().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn lock_gossip(&self) -> MutexGuard<'_, GossipEngine> {
        self.gossip.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn read_migration(&self) -> RwLockReadGuard<'_, MigrationManager> {
        self.migration.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn write_migration(&self) -> RwLockWriteGuard<'_, MigrationManager> {
        self.migration.write().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn lock_election(&self) -> MutexGuard<'_, Option<ElectionAttempt>> {
        self.election.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn lock_failover_votes(&self) -> MutexGuard<'_, HashMap<NodeId, (NodeId, Instant)>> {
        self.failover_votes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn lock_forgotten(&self) -> MutexGuard<'_, HashMap<NodeId, Instant>> {
        self.forgotten.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns `true` if `id` was recently removed via `CLUSTER FORGET` and
    /// its ban window has not yet elapsed, pruning expired entries along the way.
    pub(super) fn is_forgotten(&self, id: NodeId) -> bool {
        let mut forgotten = self.lock_forgotten();
        forgotten.retain(|_, at| at.elapsed() < FORGET_BAN_DURATION);
        forgotten.contains_key(&id)
    }

    /// Returns `true` if a full replication sync is currently in progress (or
    /// ended mid-way without completing).
    pub fn is_syncing(&self) -> bool {
        self.repl_syncing.load(Ordering::Acquire)
    }

    pub(super) fn lock_replication_task(
        &self,
    ) -> MutexGuard<'_, Option<tokio::task::JoinHandle<()>>> {
        self.replication_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Returns a snapshot of cluster health for the `/health` HTTP endpoint.
    pub fn health_summary(&self) -> ClusterHealthSummary {
        let state = self.read_state();
        let assigned = SLOT_COUNT as usize - state.slot_map.unassigned_count();
        ClusterHealthSummary {
            state: state.state.to_string(),
            known_nodes: state.nodes.len(),
            slots_assigned: assigned,
        }
    }

    /// Whether `addr` is the client address of a node in the cluster.
    /// MIGRATE only sends keys, and the credentials given to it, to these.
    pub fn is_node_addr(&self, addr: SocketAddr) -> bool {
        self.read_state()
            .nodes
            .values()
            .any(|node| node.addr == addr)
    }

    /// Returns this node's current cluster role.
    pub fn get_role(&self) -> NodeRole {
        self.read_state()
            .local_node()
            .map_or(NodeRole::Primary, |n| n.role)
    }

    /// Returns `true` if this node is currently configured as a replica.
    pub fn is_replica(&self) -> bool {
        self.get_role() == NodeRole::Replica
    }

    /// Returns the primary node ID this node replicates, if it is a replica.
    pub fn replicates(&self) -> Option<NodeId> {
        self.read_state()
            .local_node()
            .filter(|n| n.role == NodeRole::Replica)
            .and_then(|n| n.replicates)
    }

    /// Persists the current cluster state to `nodes.conf` in the data directory.
    ///
    /// Writes a tmp file and renames it over the old one, so a crash
    /// mid-write leaves the previous config. The file write and fsyncs run
    /// on a blocking thread. Returns an error if persistence failed.
    pub async fn save_config(&self) -> io::Result<()> {
        let Some(ref dir) = self.data_dir else {
            return Ok(());
        };
        // render the state while holding save_lock, so a later save always
        // writes a state at least as new as an earlier one
        let _saving = self.save_lock.lock().await;

        let incarnation = self.lock_gossip().local_incarnation();
        let content = self.read_state().to_nodes_conf(incarnation);

        let dir = dir.clone();
        let written = tokio::task::spawn_blocking(move || {
            write_atomic(&dir, "nodes.conf", content.as_bytes())
        })
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)));
        if let Err(ref e) = written {
            error!("failed to save nodes.conf: {e}");
        }
        written
    }
}

/// Writes data to a temporary file and atomically renames it to the target path.
///
/// Ensures the file is fully flushed before rename so a crash mid-write
/// never leaves a partial `nodes.conf`.
fn write_atomic(dir: &Path, name: &str, data: &[u8]) -> io::Result<()> {
    use std::io::Write;

    let target = dir.join(name);
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    std::fs::rename(&tmp, &target)?;
    // fsync the directory so the rename itself survives a crash
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests;
