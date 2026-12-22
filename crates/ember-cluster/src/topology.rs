//! Cluster topology management.
//!
//! Defines the structure of a cluster: nodes, their roles, health states,
//! and the overall cluster configuration.

use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::net::SocketAddr;
use std::str::FromStr;

use uuid::Uuid;

use crate::message::PeerRole;
use crate::slots::{SlotMap, SlotRange, SLOT_COUNT};
use crate::ClusterError;

/// Default port offset added to a node's client port for cluster bus (gossip) traffic.
pub const DEFAULT_BUS_PORT_OFFSET: u16 = 10000;

/// Largest config epoch accepted from another node. Epochs rise by one per
/// failover or slot move, so a real cluster stays far below this, and the
/// local increments cannot overflow.
pub const MAX_CONFIG_EPOCH: u64 = u64::MAX / 2;

/// Maximum number of nodes tracked in a cluster. Bounds memory usage in
/// [`ClusterState::nodes`] and [`GossipEngine::members`](crate::GossipEngine)
/// against node-flooding attacks.
pub const MAX_CLUSTER_NODES: usize = 1024;

const SLOT_BITSET_WORDS: usize = 256;
const _: () = assert!(SLOT_COUNT as usize == SLOT_BITSET_WORDS * 64);

/// Computes the gossip/cluster-bus port from a client data port and offset.
///
/// Returns `None` if `data_port + offset` overflows `u16`.
pub fn gossip_port(data_port: u16, offset: u16) -> Option<u16> {
    data_port.checked_add(offset)
}

/// Unique identifier for a cluster node.
///
/// Wraps a UUID v4 for guaranteed uniqueness across the cluster.
/// [`Display`](fmt::Display) formats the full canonical 36-character UUID
/// without allocating; use [`NodeId::short`] for an 8-character prefix in logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeId(pub Uuid);

impl NodeId {
    /// Generates a new random node ID.
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Parses a node ID from a UUID string.
    pub fn parse(s: &str) -> Result<Self, uuid::Error> {
        s.parse()
    }

    /// Returns a zero-allocation formatter for the 8-character hex prefix of
    /// this node ID, suitable for concise log messages.
    pub fn short(&self) -> impl fmt::Display + '_ {
        struct Short<'a>(&'a Uuid);
        impl fmt::Display for Short<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let b = self.0.as_bytes();
                write!(f, "{:02x}{:02x}{:02x}{:02x}", b[0], b[1], b[2], b[3])
            }
        }
        Short(&self.0)
    }
}

impl Default for NodeId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for NodeId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(Uuid::parse_str(s)?))
    }
}

/// The role of a node in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Primary node that owns slots and accepts writes.
    Primary,
    /// Replica node that mirrors a primary's data.
    Replica,
}

impl fmt::Display for NodeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeRole::Primary => f.write_str("primary"),
            NodeRole::Replica => f.write_str("replica"),
        }
    }
}

/// Status flags for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NodeFlags {
    /// Node is the local node (myself).
    pub myself: bool,
    /// Node is suspected to be failing.
    pub pfail: bool,
    /// Node has been confirmed as failed by the cluster.
    pub fail: bool,
    /// Node is performing a handshake (not yet part of the cluster).
    pub handshake: bool,
}

impl NodeFlags {
    /// Returns `true` if the node is considered healthy.
    pub fn is_healthy(&self) -> bool {
        !self.fail && !self.pfail
    }
}

impl fmt::Display for NodeFlags {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        let mut write_flag = |flag: &str| -> fmt::Result {
            if !first {
                f.write_str(",")?;
            }
            first = false;
            f.write_str(flag)
        };
        if self.myself {
            write_flag("myself")?;
        }
        if self.pfail {
            write_flag("pfail")?;
        }
        if self.fail {
            write_flag("fail")?;
        }
        if self.handshake {
            write_flag("handshake")?;
        }
        if first {
            f.write_str("-")?;
        }
        Ok(())
    }
}

/// Information about a single node in the cluster.
#[derive(Debug, Clone)]
pub struct ClusterNode {
    /// Unique node identifier.
    pub id: NodeId,
    /// Address for client connections.
    pub addr: SocketAddr,
    /// Address for cluster bus (gossip) connections.
    /// Typically `addr.port() + DEFAULT_BUS_PORT_OFFSET`.
    pub cluster_bus_addr: SocketAddr,
    /// Node's role in the cluster.
    pub role: NodeRole,
    /// Slot ranges assigned to this node (only for primaries).
    pub slots: Vec<SlotRange>,
    /// If this is a replica, the ID of its primary.
    pub replicates: Option<NodeId>,
    /// Status flags.
    pub flags: NodeFlags,
    /// Configuration epoch (used for conflict resolution).
    pub config_epoch: u64,
}

impl ClusterNode {
    /// Creates a new cluster node with the given role and bus port offset.
    pub fn new(id: NodeId, addr: SocketAddr, role: PeerRole, bus_port_offset: u16) -> Self {
        let bus_port = gossip_port(addr.port(), bus_port_offset)
            .unwrap_or_else(|| addr.port().saturating_add(bus_port_offset));
        Self {
            id,
            addr,
            cluster_bus_addr: SocketAddr::new(addr.ip(), bus_port),
            role: role.node_role(),
            slots: Vec::new(),
            replicates: role.replicates(),
            flags: NodeFlags::default(),
            config_epoch: 0,
        }
    }

    /// Creates a new primary node with [`DEFAULT_BUS_PORT_OFFSET`].
    pub fn new_primary(id: NodeId, addr: SocketAddr) -> Self {
        Self::new(id, addr, PeerRole::Primary, DEFAULT_BUS_PORT_OFFSET)
    }

    /// Creates a new replica node replicating `primary_id` with `bus_port_offset`.
    pub fn new_replica(
        id: NodeId,
        addr: SocketAddr,
        primary_id: NodeId,
        bus_port_offset: u16,
    ) -> Self {
        Self::new(
            id,
            addr,
            PeerRole::Replica(Some(primary_id)),
            bus_port_offset,
        )
    }

    /// Marks this node as the local node.
    pub fn set_myself(&mut self) {
        self.flags.myself = true;
    }

    /// Returns `true` if this node is healthy and can serve requests.
    pub fn is_healthy(&self) -> bool {
        self.flags.is_healthy()
    }

    /// Appends this node formatted as a single `CLUSTER NODES` line (without a
    /// trailing newline).
    ///
    /// Wire format:
    /// `<id> <addr>@<bus-port> <flags> <master-id> <ping-sent> <pong-recv> <config-epoch> <link-state> [slots...]`
    pub(crate) fn write_cluster_nodes_line(&self, out: &mut String, slots: &[SlotRange]) {
        let _ = write!(
            out,
            "{} {}@{} ",
            self.id,
            self.addr,
            self.cluster_bus_addr.port(),
        );
        self.write_wire_flags(out);
        out.push(' ');
        match self.replicates {
            Some(primary_id) => {
                let _ = write!(out, "{primary_id}");
            }
            None => out.push('-'),
        }
        let _ = write!(out, " 0 0 {} connected", self.config_epoch);
        if self.role == NodeRole::Primary {
            for range in slots {
                let _ = write!(out, " {range}");
            }
        }
    }

    /// Appends the node flags in Redis `CLUSTER NODES` wire format.
    ///
    /// Intentionally diverges from `NodeFlags::Display`:
    /// 1. Role (`master`/`slave`) is included alongside flags.
    /// 2. `pfail` renders as `fail?` per the Redis Cluster protocol spec.
    fn write_wire_flags(&self, out: &mut String) {
        if self.flags.myself {
            out.push_str("myself,");
        }
        match self.role {
            NodeRole::Primary => out.push_str("master"),
            NodeRole::Replica => out.push_str("slave"),
        }
        if self.flags.fail {
            out.push_str(",fail");
        } else if self.flags.pfail {
            out.push_str(",fail?");
        }
        if self.flags.handshake {
            out.push_str(",handshake");
        }
    }
}

/// Outcome of [`ClusterState::apply_slot_claim`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SlotClaimResult {
    /// Whether the slot map changed.
    pub changed: bool,
    /// Whether the local node lost slots to a claim with a newer epoch.
    pub local_lost: bool,
}

/// Overall cluster health status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterHealth {
    /// Cluster is operational and all slots are covered by healthy primaries.
    Ok,
    /// Cluster has failed nodes or uncovered slots.
    Fail,
    /// Cluster state is being computed.
    Unknown,
}

impl fmt::Display for ClusterHealth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClusterHealth::Ok => f.write_str("ok"),
            ClusterHealth::Fail => f.write_str("fail"),
            ClusterHealth::Unknown => f.write_str("unknown"),
        }
    }
}

/// Complete state of the cluster as seen by a node.
#[derive(Debug)]
pub struct ClusterState {
    /// All known nodes in the cluster, indexed by ID.
    pub nodes: HashMap<NodeId, ClusterNode>,
    /// This node's ID.
    pub local_id: NodeId,
    /// Current configuration epoch (increases on topology changes).
    pub config_epoch: u64,
    /// Epoch of the last failover vote this node granted, persisted so a
    /// restarted primary cannot vote twice in one epoch.
    pub last_vote_epoch: u64,
    /// Slot-to-node mapping.
    pub slot_map: SlotMap,
    /// Overall cluster health: ok, fail, or unknown.
    pub state: ClusterHealth,
}

impl ClusterState {
    /// Creates a new cluster state for a single-node cluster owning all slots.
    pub fn single_node(mut local_node: ClusterNode) -> Self {
        local_node.config_epoch = 1;
        let local_id = local_node.id;
        let slot_map = SlotMap::single_node(local_id);
        local_node.slots = vec![SlotRange::new(0, SLOT_COUNT - 1)];
        let mut nodes = HashMap::new();
        nodes.insert(local_id, local_node);

        Self {
            nodes,
            local_id,
            config_epoch: 1,
            last_vote_epoch: 0,
            slot_map,
            state: ClusterHealth::Ok,
        }
    }

    /// Creates a new empty cluster state (for joining an existing cluster).
    pub fn new(local_id: NodeId) -> Self {
        Self {
            nodes: HashMap::new(),
            local_id,
            config_epoch: 0,
            last_vote_epoch: 0,
            slot_map: SlotMap::new(),
            state: ClusterHealth::Unknown,
        }
    }

    /// Returns the local node, if present.
    pub fn local_node(&self) -> Option<&ClusterNode> {
        self.nodes.get(&self.local_id)
    }

    /// Adds or replaces a node in the cluster.
    ///
    /// Ignores additions of unknown nodes once [`MAX_CLUSTER_NODES`] is reached.
    pub fn add_node(&mut self, node: ClusterNode) {
        if !self.nodes.contains_key(&node.id) && self.nodes.len() >= MAX_CLUSTER_NODES {
            return;
        }
        self.nodes.insert(node.id, node);
    }

    /// Removes a node from the cluster.
    pub fn remove_node(&mut self, node_id: NodeId) -> Option<ClusterNode> {
        self.nodes.remove(&node_id)
    }

    /// Returns the node that owns `slot`, if assigned and known.
    pub fn slot_owner(&self, slot: u16) -> Option<&ClusterNode> {
        let node_id = self.slot_map.owner(slot)?;
        self.nodes.get(&node_id)
    }

    /// Returns `true` if the local node owns `slot`.
    pub fn owns_slot(&self, slot: u16) -> bool {
        self.slot_map.owner(slot) == Some(self.local_id)
    }

    /// Returns an iterator over all primary nodes.
    pub fn primaries(&self) -> impl Iterator<Item = &ClusterNode> {
        self.nodes.values().filter(|n| n.role == NodeRole::Primary)
    }

    /// Returns primaries that serve at least one slot and are not in handshake.
    ///
    /// As in Redis Cluster, only these vote in failover elections and count
    /// toward a quorum. A primary whose slots were all taken over would
    /// otherwise count against the quorum forever.
    pub fn voting_primaries(&self) -> impl Iterator<Item = &ClusterNode> {
        self.primaries()
            .filter(|n| !n.slots.is_empty() && !n.flags.handshake)
    }

    /// Recomputes every node's cached slot list from the slot map in a single
    /// O(SLOT_COUNT) pass.
    pub fn rebuild_slot_lists(&mut self) {
        let mut by_node = self.slot_map.slots_by_node();
        for (id, node) in &mut self.nodes {
            node.slots = by_node.remove(id).unwrap_or_default();
        }
    }

    /// Returns an iterator over replicas of `primary_id`.
    pub fn replicas_of(&self, primary_id: NodeId) -> impl Iterator<Item = &ClusterNode> {
        self.nodes
            .values()
            .filter(move |n| n.replicates == Some(primary_id))
    }

    /// Computes and updates the cluster health state.
    pub fn update_health(&mut self) {
        let mut last_healthy_owner: Option<NodeId> = None;

        for &owner in self.slot_map.as_slice() {
            let Some(owner_id) = owner else {
                self.state = ClusterHealth::Fail;
                return;
            };
            if last_healthy_owner == Some(owner_id) {
                continue;
            }
            if !self
                .nodes
                .get(&owner_id)
                .is_some_and(ClusterNode::is_healthy)
            {
                self.state = ClusterHealth::Fail;
                return;
            }
            last_healthy_owner = Some(owner_id);
        }

        self.state = ClusterHealth::Ok;
    }

    /// Applies a slot claim that `node` announced over gossip with its config epoch.
    ///
    /// A claimed slot goes to `node` when nobody owns it, or when the claim
    /// beats the owner's: a higher config epoch, or on equal epochs the higher
    /// node ID so every node picks the same winner. Slots `node` owned and no
    /// longer claims become unassigned.
    ///
    /// The cluster's current epoch rises to the claim's epoch so subsequent
    /// failovers use a newer epoch.
    pub fn apply_slot_claim(
        &mut self,
        node: NodeId,
        slots: &[SlotRange],
        config_epoch: u64,
    ) -> SlotClaimResult {
        self.apply_slot_claim_with_refutation(node, slots, config_epoch, false)
    }

    /// Like [`apply_slot_claim`](Self::apply_slot_claim), with `authoritative_refutation`
    /// set to `true` when `GossipEngine` accepted a lower `config_epoch` at a strictly
    /// higher incarnation (a primary self-refuting a forged inflated epoch).
    ///
    /// When `authoritative_refutation` is `true`, `node`'s `config_epoch` is reset
    /// downward, any poisoned slots it no longer claims are unassigned, and the
    /// cluster's `config_epoch` is recomputed if it had been inflated solely by
    /// `node`'s forged epoch.
    pub fn apply_slot_claim_with_refutation(
        &mut self,
        node: NodeId,
        slots: &[SlotRange],
        config_epoch: u64,
        authoritative_refutation: bool,
    ) -> SlotClaimResult {
        // Cap forged epochs so local increments cannot overflow.
        let config_epoch = config_epoch.min(MAX_CONFIG_EPOCH);
        let Some(claimant) = self.nodes.get_mut(&node) else {
            return SlotClaimResult::default();
        };
        let prev_claimant_epoch = claimant.config_epoch;
        if config_epoch < prev_claimant_epoch && !authoritative_refutation {
            return SlotClaimResult::default();
        }
        let lowered_epoch = authoritative_refutation && config_epoch < prev_claimant_epoch;
        claimant.config_epoch = config_epoch;
        if lowered_epoch && prev_claimant_epoch == self.config_epoch {
            self.config_epoch = self
                .nodes
                .values()
                .map(|n| n.config_epoch)
                .max()
                .unwrap_or(0)
                .max(self.last_vote_epoch);
        } else {
            self.config_epoch = self.config_epoch.max(config_epoch);
        }

        let mut claimed = [0u64; SLOT_BITSET_WORDS];
        for range in slots {
            for slot in range.iter() {
                let idx = usize::from(slot);
                claimed[idx >> 6] |= 1u64 << (idx & 63);
            }
        }

        let mut result = SlotClaimResult {
            changed: lowered_epoch,
            local_lost: false,
        };
        let mut cached_owner: Option<(NodeId, u64)> = None;

        for slot in 0..SLOT_COUNT {
            let idx = usize::from(slot);
            let is_claimed = (claimed[idx >> 6] & (1u64 << (idx & 63))) != 0;
            let owner = self.slot_map.owner(slot);

            if !is_claimed {
                if owner == Some(node) {
                    self.slot_map.unassign(slot);
                    result.changed = true;
                }
                continue;
            }

            let wins = match owner {
                None => true,
                Some(owner) if owner == node => false,
                Some(owner) => {
                    let owner_epoch = match cached_owner {
                        Some((id, epoch)) if id == owner => epoch,
                        _ => {
                            let epoch = self.nodes.get(&owner).map_or(0, |n| n.config_epoch);
                            cached_owner = Some((owner, epoch));
                            epoch
                        }
                    };
                    (config_epoch, node.0) > (owner_epoch, owner.0)
                }
            };

            if wins {
                result.local_lost |= owner == Some(self.local_id);
                self.slot_map.assign(slot, node);
                result.changed = true;
            }
        }

        if result.changed {
            self.rebuild_slot_lists();
            // Only a primary claims slots, so a replica whose claim won was
            // promoted even if its RoleChanged update was dropped or superseded.
            if let Some(claimant) = self.nodes.get_mut(&node) {
                if claimant.role == NodeRole::Replica && !claimant.slots.is_empty() {
                    claimant.role = NodeRole::Primary;
                    claimant.replicates = None;
                }
            }
        }
        result
    }

    /// Gives the local node a config epoch newer than any seen so its next
    /// slot claim beats the previous owner's (as Redis does for `SETSLOT NODE`).
    pub fn bump_local_epoch(&mut self) -> u64 {
        self.config_epoch = self.config_epoch.saturating_add(1);
        let epoch = self.config_epoch;
        if let Some(local) = self.nodes.get_mut(&self.local_id) {
            local.config_epoch = epoch;
        }
        epoch
    }

    /// Returns the local node's config epoch, sent with its slot claims.
    pub fn local_epoch(&self) -> u64 {
        self.local_node().map_or(0, |n| n.config_epoch)
    }

    /// Promotes a replica to primary at the next config epoch, transferring
    /// all slots from its current primary.
    pub fn promote_replica(&mut self, replica_id: NodeId) -> Result<(), ClusterError> {
        let epoch = self.config_epoch.saturating_add(1);
        self.promote_replica_at(replica_id, epoch)
    }

    /// Like [`promote_replica`](Self::promote_replica), promoting at an explicit
    /// `epoch` (the epoch an election was won in).
    ///
    /// Returns [`ClusterError::InvalidEpoch`] if `epoch` is not strictly newer
    /// than the current cluster epoch or exceeds [`MAX_CONFIG_EPOCH`], so a
    /// stale election cannot invent an unelected epoch and overwrite a newer
    /// failover.
    pub fn promote_replica_at(
        &mut self,
        replica_id: NodeId,
        epoch: u64,
    ) -> Result<(), ClusterError> {
        let primary_id = {
            let replica = self
                .nodes
                .get(&replica_id)
                .ok_or(ClusterError::NodeNotFound(replica_id))?;
            if replica.role != NodeRole::Replica {
                return Err(ClusterError::NotAReplica(replica_id));
            }
            replica
                .replicates
                .ok_or(ClusterError::NoPrimaryConfigured(replica_id))?
        };

        if epoch <= self.config_epoch || epoch > MAX_CONFIG_EPOCH {
            return Err(ClusterError::InvalidEpoch {
                requested: epoch,
                current: self.config_epoch,
            });
        }

        self.slot_map.transfer_owner(primary_id, replica_id);
        let new_primary_slots = self.slot_map.slots_for_node(replica_id);

        self.config_epoch = epoch;

        if let Some(old_primary) = self.nodes.get_mut(&primary_id) {
            old_primary.role = NodeRole::Replica;
            old_primary.replicates = Some(replica_id);
            old_primary.slots.clear();
            old_primary.config_epoch = epoch;
        }

        if let Some(new_primary) = self.nodes.get_mut(&replica_id) {
            new_primary.role = NodeRole::Primary;
            new_primary.replicates = None;
            new_primary.slots = new_primary_slots;
            new_primary.config_epoch = epoch;
        }

        self.update_health();
        Ok(())
    }

    /// Generates the response for the `CLUSTER INFO` command.
    pub fn cluster_info(&self) -> String {
        #[derive(Clone, Copy)]
        enum SlotStatus {
            Ok,
            Pfail,
            Fail,
        }

        let mut assigned: u16 = 0;
        let mut slots_ok: u16 = 0;
        let mut slots_pfail: u16 = 0;
        let mut slots_fail: u16 = 0;
        let mut cached: Option<(NodeId, SlotStatus)> = None;

        for &owner in self.slot_map.as_slice() {
            let Some(owner_id) = owner else {
                continue;
            };
            assigned += 1;
            let status = match cached {
                Some((id, st)) if id == owner_id => st,
                _ => {
                    let st = match self.nodes.get(&owner_id) {
                        None => SlotStatus::Fail,
                        Some(n) if n.flags.fail => SlotStatus::Fail,
                        Some(n) if n.flags.pfail => SlotStatus::Pfail,
                        Some(_) => SlotStatus::Ok,
                    };
                    cached = Some((owner_id, st));
                    st
                }
            };
            match status {
                SlotStatus::Ok => slots_ok += 1,
                SlotStatus::Pfail => slots_pfail += 1,
                SlotStatus::Fail => slots_fail += 1,
            }
        }

        let primaries_count = self.primaries().count();
        format!(
            "cluster_state:{}\r\n\
             cluster_slots_assigned:{assigned}\r\n\
             cluster_slots_ok:{slots_ok}\r\n\
             cluster_slots_pfail:{slots_pfail}\r\n\
             cluster_slots_fail:{slots_fail}\r\n\
             cluster_known_nodes:{}\r\n\
             cluster_size:{primaries_count}\r\n\
             cluster_current_epoch:{}\r\n\
             cluster_my_epoch:{}\r\n",
            self.state,
            self.nodes.len(),
            self.config_epoch,
            self.local_epoch(),
        )
    }

    /// Generates the response for the `CLUSTER NODES` command.
    pub fn cluster_nodes(&self) -> String {
        let mut out = String::new();
        self.write_sorted_node_lines(&mut out, false);
        out
    }

    /// Appends all nodes sorted by ID in `CLUSTER NODES` line format.
    pub(crate) fn write_sorted_node_lines(&self, out: &mut String, trailing_newline: bool) {
        let slots_by_node = self.slot_map.slots_by_node();
        let mut nodes: Vec<&ClusterNode> = self.nodes.values().collect();
        nodes.sort_by_key(|n| n.id.0);

        for (i, node) in nodes.into_iter().enumerate() {
            if i > 0 && !trailing_newline {
                out.push('\n');
            }
            let slots = slots_by_node
                .get(&node.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            node.write_cluster_nodes_line(out, slots);
            if trailing_newline {
                out.push('\n');
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn test_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port)
    }

    #[test]
    fn node_id_display_parse_and_short() {
        let id = NodeId::new();
        let full = id.to_string();
        assert_eq!(full.len(), 36);
        assert_eq!(full, id.0.to_string());
        assert_eq!(id.short().to_string(), full[..8]);
        assert_eq!(NodeId::parse(&full).unwrap(), id);
        assert_eq!(full.parse::<NodeId>().unwrap(), id);
    }

    #[test]
    fn gossip_port_checks_overflow() {
        assert_eq!(gossip_port(6379, DEFAULT_BUS_PORT_OFFSET), Some(16379));
        assert_eq!(gossip_port(65000, 2000), None);
    }

    #[test]
    fn node_flags_display() {
        let mut flags = NodeFlags::default();
        assert_eq!(flags.to_string(), "-");

        flags.myself = true;
        assert_eq!(flags.to_string(), "myself");

        flags.pfail = true;
        assert_eq!(flags.to_string(), "myself,pfail");
    }

    #[test]
    fn cluster_node_constructors() {
        let id = NodeId::new();
        let primary = ClusterNode::new_primary(id, test_addr(6379));
        assert_eq!(primary.id, id);
        assert_eq!(primary.role, NodeRole::Primary);
        assert_eq!(primary.addr.port(), 6379);
        assert_eq!(primary.cluster_bus_addr.port(), 16379);
        assert!(primary.replicates.is_none());
        assert!(primary.is_healthy());

        let replica_id = NodeId::new();
        let replica = ClusterNode::new_replica(replica_id, test_addr(6380), id, 2000);
        assert_eq!(replica.id, replica_id);
        assert_eq!(replica.role, NodeRole::Replica);
        assert_eq!(replica.replicates, Some(id));
        assert_eq!(replica.cluster_bus_addr.port(), 8380);
    }

    #[test]
    fn cluster_state_single_node_and_health() {
        let id = NodeId::new();
        let mut node = ClusterNode::new_primary(id, test_addr(6379));
        node.set_myself();

        let mut state = ClusterState::single_node(node);
        assert_eq!(state.local_id, id);
        assert!(state.owns_slot(0));
        assert!(state.owns_slot(SLOT_COUNT - 1));
        assert_eq!(state.slot_owner(100).unwrap().id, id);
        assert_eq!(state.state, ClusterHealth::Ok);

        state.slot_map.unassign(0);
        state.update_health();
        assert_eq!(state.state, ClusterHealth::Fail);
    }

    #[test]
    fn cluster_info_reports_accurate_slot_health_counts() {
        let id1 = NodeId::new();
        let id2 = NodeId::new();
        let id3 = NodeId::new();

        let mut n1 = ClusterNode::new_primary(id1, test_addr(6379));
        n1.set_myself();
        let mut n2 = ClusterNode::new_primary(id2, test_addr(6380));
        n2.flags.pfail = true;
        let mut n3 = ClusterNode::new_primary(id3, test_addr(6381));
        n3.flags.fail = true;

        let mut state = ClusterState::new(id1);
        state.add_node(n1);
        state.add_node(n2);
        state.add_node(n3);

        state.slot_map.assign_range(SlotRange::new(0, 4999), id1);
        state.slot_map.assign_range(SlotRange::new(5000, 7999), id2);
        state.slot_map.assign_range(SlotRange::new(8000, 9999), id3);
        state.update_health();

        let info = state.cluster_info();
        assert!(info.contains("cluster_state:fail\r\n"));
        assert!(info.contains("cluster_slots_assigned:10000\r\n"));
        assert!(info.contains("cluster_slots_ok:5000\r\n"));
        assert!(info.contains("cluster_slots_pfail:3000\r\n"));
        assert!(info.contains("cluster_slots_fail:2000\r\n"));
        assert!(info.contains("cluster_known_nodes:3\r\n"));
    }

    /// A local node owning every slot at epoch 1, plus another primary.
    fn claim_state() -> (ClusterState, NodeId) {
        let mut local = ClusterNode::new_primary(NodeId::new(), test_addr(6379));
        local.set_myself();
        let mut state = ClusterState::single_node(local);
        let other = NodeId::new();
        state.add_node(ClusterNode::new_primary(other, test_addr(6380)));
        (state, other)
    }

    #[test]
    fn newer_claim_takes_slots_and_raises_the_epoch() {
        let (mut state, other) = claim_state();
        let result = state.apply_slot_claim(other, &[SlotRange::new(0, 9)], 5);
        assert!(result.changed && result.local_lost);
        assert_eq!(state.slot_map.owner(9), Some(other));
        assert_eq!(state.slot_map.owner(10), Some(state.local_id));
        assert_eq!(state.config_epoch, 5);
        assert_eq!(state.nodes[&other].slots, [SlotRange::new(0, 9)]);
    }

    #[test]
    fn a_huge_claimed_epoch_leaves_room_to_increment() {
        let (mut state, other) = claim_state();
        state.apply_slot_claim(other, &[SlotRange::new(0, 9)], u64::MAX);
        assert_eq!(state.config_epoch, MAX_CONFIG_EPOCH);
        assert_eq!(state.bump_local_epoch(), MAX_CONFIG_EPOCH + 1);
    }

    #[test]
    fn stale_claim_loses() {
        let (mut state, other) = claim_state();
        let result = state.apply_slot_claim(other, &[SlotRange::new(0, 9)], 0);
        assert!(!result.changed);
        assert_eq!(state.slot_map.owner(0), Some(state.local_id));
    }

    #[test]
    fn slots_left_out_of_a_claim_become_unowned() {
        let (mut state, other) = claim_state();
        state.apply_slot_claim(other, &[SlotRange::new(0, 9)], 5);
        state.apply_slot_claim(other, &[SlotRange::new(0, 4)], 5);
        assert_eq!(state.slot_map.owner(4), Some(other));
        assert_eq!(state.slot_map.owner(5), None);
    }

    #[test]
    fn equal_epochs_go_to_the_higher_node_id() {
        let (mut state, other) = claim_state();
        let local = state.local_id;
        state.apply_slot_claim(other, &[SlotRange::single(0)], 1);
        let winner = if other.0 > local.0 { other } else { local };
        assert_eq!(state.slot_map.owner(0), Some(winner));
    }

    #[test]
    fn bump_local_epoch_passes_every_seen_epoch() {
        let (mut state, other) = claim_state();
        state.apply_slot_claim(other, &[], 7);
        assert_eq!(state.bump_local_epoch(), 8);
        assert_eq!(state.local_epoch(), 8);
    }

    #[test]
    fn primaries_and_replicas_of() {
        let primary_id = NodeId::new();
        let replica_id = NodeId::new();

        let mut primary = ClusterNode::new_primary(primary_id, test_addr(6379));
        primary.set_myself();

        let mut state = ClusterState::single_node(primary);
        state.add_node(ClusterNode::new_replica(
            replica_id,
            test_addr(6380),
            primary_id,
            DEFAULT_BUS_PORT_OFFSET,
        ));

        assert_eq!(state.primaries().count(), 1);
        assert_eq!(state.replicas_of(primary_id).count(), 1);
    }

    #[test]
    fn promote_replica_transfers_slots() {
        let primary_id = NodeId::new();
        let replica_id = NodeId::new();

        let mut primary = ClusterNode::new_primary(primary_id, test_addr(6379));
        primary.set_myself();

        let mut state = ClusterState::single_node(primary);
        state.add_node(ClusterNode::new_replica(
            replica_id,
            test_addr(6380),
            primary_id,
            DEFAULT_BUS_PORT_OFFSET,
        ));

        let initial_epoch = state.config_epoch;
        state.promote_replica(replica_id).unwrap();

        assert_eq!(state.config_epoch, initial_epoch + 1);

        let new_primary = &state.nodes[&replica_id];
        assert_eq!(new_primary.role, NodeRole::Primary);
        assert_eq!(new_primary.replicates, None);
        assert!(!new_primary.slots.is_empty());

        let old_primary = &state.nodes[&primary_id];
        assert_eq!(old_primary.role, NodeRole::Replica);
        assert_eq!(old_primary.replicates, Some(replica_id));
        assert!(old_primary.slots.is_empty());

        assert!(state
            .slot_map
            .as_slice()
            .iter()
            .all(|&owner| owner == Some(replica_id)));
        assert_eq!(state.state, ClusterHealth::Ok);
    }

    #[test]
    fn promote_replica_error_cases() {
        let id = NodeId::new();
        let mut node = ClusterNode::new_primary(id, test_addr(6379));
        node.set_myself();
        let mut state = ClusterState::single_node(node);

        assert_eq!(
            state.promote_replica(id),
            Err(ClusterError::NotAReplica(id))
        );

        let missing = NodeId::new();
        assert_eq!(
            state.promote_replica(missing),
            Err(ClusterError::NodeNotFound(missing))
        );

        let orphan = NodeId::new();
        state.add_node(ClusterNode::new(
            orphan,
            test_addr(6380),
            PeerRole::Replica(None),
            DEFAULT_BUS_PORT_OFFSET,
        ));
        assert_eq!(
            state.promote_replica(orphan),
            Err(ClusterError::NoPrimaryConfigured(orphan))
        );
    }

    #[test]
    fn promotion_takes_the_epoch_the_election_was_won_in() {
        let primary = NodeId::new();
        let replica = NodeId::new();
        let mut state =
            ClusterState::single_node(ClusterNode::new_primary(primary, test_addr(7000)));
        state.add_node(ClusterNode::new_replica(
            replica,
            test_addr(7001),
            primary,
            DEFAULT_BUS_PORT_OFFSET,
        ));
        state.promote_replica_at(replica, 9).unwrap();
        assert_eq!(state.config_epoch, 9);
        assert_eq!(state.nodes[&replica].config_epoch, 9);
    }

    #[test]
    fn a_claim_older_than_the_claimants_last_is_ignored() {
        let (mut state, other) = claim_state();
        state.apply_slot_claim(other, &[SlotRange::new(0, 9)], 5);
        let result = state.apply_slot_claim(other, &[], 4);
        assert!(!result.changed);
        assert_eq!(state.slot_map.owner(0), Some(other));
    }

    #[test]
    fn a_replica_whose_slot_claim_wins_becomes_a_primary() {
        let local = NodeId::new();
        let primary = NodeId::new();
        let replica = NodeId::new();
        let mut state = ClusterState::single_node(ClusterNode::new_primary(local, test_addr(7000)));
        state.add_node(ClusterNode::new_primary(primary, test_addr(7001)));
        state.add_node(ClusterNode::new_replica(
            replica,
            test_addr(7002),
            primary,
            DEFAULT_BUS_PORT_OFFSET,
        ));
        state.apply_slot_claim(primary, &[SlotRange::new(0, 9)], 2);

        state.apply_slot_claim(replica, &[SlotRange::new(0, 9)], 3);
        let node = &state.nodes[&replica];
        assert_eq!((node.role, node.replicates), (NodeRole::Primary, None));
    }

    #[test]
    fn apply_slot_claim_ignores_unknown_node() {
        let (mut state, _) = claim_state();
        let unknown = NodeId::new();
        let result = state.apply_slot_claim(unknown, &[SlotRange::new(0, 99)], 10);
        assert_eq!(result, SlotClaimResult::default());
        assert_eq!(state.slot_map.owner(0), Some(state.local_id));
        assert_eq!(state.config_epoch, 1);
        state.update_health();
        assert_eq!(state.state, ClusterHealth::Ok);
    }

    #[test]
    fn promote_replica_at_rejects_stale_and_overflow_epochs() {
        let primary = NodeId::new();
        let replica = NodeId::new();
        let mut state =
            ClusterState::single_node(ClusterNode::new_primary(primary, test_addr(7000)));
        state.add_node(ClusterNode::new_replica(
            replica,
            test_addr(7001),
            primary,
            DEFAULT_BUS_PORT_OFFSET,
        ));
        state.config_epoch = 5;

        // Equal epoch rejected without mutating state.
        assert_eq!(
            state.promote_replica_at(replica, 5),
            Err(ClusterError::InvalidEpoch {
                requested: 5,
                current: 5,
            })
        );
        // Older epoch rejected without mutating state.
        assert_eq!(
            state.promote_replica_at(replica, 3),
            Err(ClusterError::InvalidEpoch {
                requested: 3,
                current: 5,
            })
        );
        // Epoch exceeding MAX_CONFIG_EPOCH rejected without mutating state.
        assert_eq!(
            state.promote_replica_at(replica, MAX_CONFIG_EPOCH + 1),
            Err(ClusterError::InvalidEpoch {
                requested: MAX_CONFIG_EPOCH + 1,
                current: 5,
            })
        );

        assert_eq!(state.config_epoch, 5);
        assert_eq!(state.nodes[&replica].role, NodeRole::Replica);
        assert_eq!(state.nodes[&primary].role, NodeRole::Primary);
        assert_eq!(state.slot_map.owner(0), Some(primary));

        // Strictly newer valid epoch succeeds.
        state.promote_replica_at(replica, 6).unwrap();
        assert_eq!(state.config_epoch, 6);
        assert_eq!(state.nodes[&replica].role, NodeRole::Primary);
        assert_eq!(state.nodes[&replica].config_epoch, 6);
        assert_eq!(state.slot_map.owner(0), Some(replica));
    }

    #[test]
    fn add_node_caps_unknown_nodes_at_max_cluster_nodes() {
        let local_id = NodeId::new();
        let mut state = ClusterState::new(local_id);
        let first = ClusterNode::new_primary(local_id, test_addr(6379));
        state.add_node(first);
        for i in 1..MAX_CLUSTER_NODES {
            state.add_node(ClusterNode::new_primary(
                NodeId::new(),
                test_addr(7000 + (i as u16)),
            ));
        }
        assert_eq!(state.nodes.len(), MAX_CLUSTER_NODES);

        // Unknown node beyond cap is ignored.
        let extra = NodeId::new();
        state.add_node(ClusterNode::new_primary(extra, test_addr(9999)));
        assert_eq!(state.nodes.len(), MAX_CLUSTER_NODES);
        assert!(!state.nodes.contains_key(&extra));

        // Updating an already-known node still works at the cap.
        let mut updated = ClusterNode::new_primary(local_id, test_addr(6380));
        updated.set_myself();
        state.add_node(updated);
        assert_eq!(state.nodes.len(), MAX_CLUSTER_NODES);
        assert_eq!(state.nodes[&local_id].addr, test_addr(6380));
    }

    #[test]
    fn authoritative_refutation_resets_forged_epoch_and_unassigns_poisoned_slots() {
        let (mut state, other) = claim_state();

        // Attacker injects a forged high-epoch slot claim stealing slots 0..=99.
        let forged = state.apply_slot_claim(other, &[SlotRange::new(0, 99)], MAX_CONFIG_EPOCH);
        assert!(forged.changed && forged.local_lost);
        assert_eq!(state.nodes[&other].config_epoch, MAX_CONFIG_EPOCH);
        assert_eq!(state.config_epoch, MAX_CONFIG_EPOCH);
        assert_eq!(state.slot_map.owner(50), Some(other));

        // Non-refutation lower-epoch claim is still ignored.
        let ignored = state.apply_slot_claim(other, &[SlotRange::new(0, 9)], 2);
        assert!(!ignored.changed);
        assert_eq!(state.nodes[&other].config_epoch, MAX_CONFIG_EPOCH);

        // Authoritative higher-incarnation self-refutation resets claimant's
        // config_epoch, restores cluster config_epoch, and unassigns poisoned slots.
        let repaired =
            state.apply_slot_claim_with_refutation(other, &[SlotRange::new(0, 9)], 2, true);
        assert!(repaired.changed);
        assert!(!repaired.local_lost);
        assert_eq!(state.nodes[&other].config_epoch, 2);
        assert_eq!(state.config_epoch, 2);
        assert_eq!(state.nodes[&other].slots, vec![SlotRange::new(0, 9)]);
        assert_eq!(state.slot_map.owner(9), Some(other));
        assert_eq!(state.slot_map.owner(10), None);
        assert_eq!(state.slot_map.owner(99), None);

        // Empty-slot primary refuting poisoned slots clears all of them and resets to epoch 0.
        let cleared = state.apply_slot_claim_with_refutation(other, &[], 0, true);
        assert!(cleared.changed);
        assert_eq!(state.nodes[&other].config_epoch, 0);
        assert_eq!(state.config_epoch, 1); // local node still at epoch 1
        assert!(state.nodes[&other].slots.is_empty());
        assert_eq!(state.slot_map.owner(0), None);
    }
}
