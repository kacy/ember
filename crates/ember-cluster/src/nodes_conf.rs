//! Serialization and parsing for persisted `nodes.conf` cluster state.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;

use crate::slots::{SlotMap, SlotRange};
use crate::topology::{ClusterHealth, ClusterNode, ClusterState, NodeFlags, NodeId, NodeRole};

/// Error returned when parsing a `nodes.conf` file fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigParseError {
    #[error("missing vars header line")]
    MissingVarsLine,
    #[error("invalid vars line: {0}")]
    InvalidVarsLine(String),
    #[error("no node with 'myself' flag found")]
    NoMyselfNode,
    #[error("multiple nodes with 'myself' flag found")]
    DuplicateMyselfNode,
    #[error("invalid node line: {0}")]
    InvalidNodeLine(String),
    #[error("invalid node id: {0}")]
    InvalidNodeId(String),
    #[error("invalid address: {0}")]
    InvalidAddress(String),
    #[error("invalid slot range: {0}")]
    InvalidSlotRange(String),
}

impl ClusterState {
    /// Serializes the cluster state to the `nodes.conf` format.
    ///
    /// The output consists of a comment header, a `vars` line with the current
    /// epoch, gossip incarnation, and last vote epoch, followed by one line per
    /// node in the standard `CLUSTER NODES` format.
    pub fn to_nodes_conf(&self, incarnation: u64) -> String {
        let mut out = String::new();
        out.push_str("# ember cluster config — do not edit\n");
        let _ = writeln!(
            out,
            "vars currentEpoch {} lastIncarnation {} lastVoteEpoch {}",
            self.config_epoch, incarnation, self.last_vote_epoch
        );

        let slots_by_node = self.slot_map.slots_by_node();
        let mut nodes: Vec<&ClusterNode> = self.nodes.values().collect();
        nodes.sort_by_key(|n| n.id.0);

        for node in nodes {
            let slots = slots_by_node
                .get(&node.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            node.write_cluster_nodes_line(&mut out, slots);
            out.push('\n');
        }

        out
    }

    /// Parses a `nodes.conf` file and reconstructs the cluster state alongside
    /// the saved gossip incarnation number.
    pub fn from_nodes_conf(data: &str) -> Result<(Self, u64), ConfigParseError> {
        let mut config_epoch = 0u64;
        let mut incarnation = 0u64;
        let mut last_vote_epoch = 0u64;
        let mut found_vars = false;
        let mut local_id = None;
        let mut nodes = HashMap::new();
        let mut slot_map = SlotMap::new();

        for line in data.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            if line.starts_with("vars ") || line == "vars" {
                (config_epoch, incarnation, last_vote_epoch) = parse_vars_line(line)?;
                found_vars = true;
                continue;
            }

            // Node line format:
            // <id> <ip:port@bus-port> <flags> <master-id> <ping-sent> <pong-recv> <config-epoch> <link-state> [slots...]
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 8 {
                return Err(ConfigParseError::InvalidNodeLine(line.to_string()));
            }

            let node_id = NodeId::parse(parts[0])
                .map_err(|_| ConfigParseError::InvalidNodeId(parts[0].to_string()))?;
            let (client_addr, bus_port) = parse_addr_field(parts[1])?;

            let mut is_myself = false;
            let mut is_replica = false;
            let mut is_handshake = false;
            for flag in parts[2].split(',') {
                match flag {
                    "myself" => {
                        if is_myself {
                            return Err(ConfigParseError::DuplicateMyselfNode);
                        }
                        is_myself = true;
                    }
                    "slave" => is_replica = true,
                    "handshake" => is_handshake = true,
                    _ => {}
                }
            }

            let replicates = if parts[3] == "-" {
                None
            } else {
                Some(
                    NodeId::parse(parts[3])
                        .map_err(|_| ConfigParseError::InvalidNodeId(parts[3].to_string()))?,
                )
            };

            let node_config_epoch: u64 = parts[6]
                .parse()
                .map_err(|_| ConfigParseError::InvalidNodeLine(line.to_string()))?;

            for part in &parts[8..] {
                let range = parse_slot_range(part)?;
                slot_map.assign_range(range, node_id);
            }

            let node = ClusterNode {
                id: node_id,
                addr: client_addr,
                cluster_bus_addr: SocketAddr::new(client_addr.ip(), bus_port),
                role: if is_replica {
                    NodeRole::Replica
                } else {
                    NodeRole::Primary
                },
                slots: Vec::new(),
                replicates,
                flags: NodeFlags {
                    myself: is_myself,
                    handshake: is_handshake,
                    ..NodeFlags::default()
                },
                config_epoch: node_config_epoch,
            };

            if is_myself {
                if local_id.is_some() {
                    return Err(ConfigParseError::DuplicateMyselfNode);
                }
                local_id = Some(node_id);
            }

            nodes.insert(node_id, node);
        }

        if !found_vars {
            return Err(ConfigParseError::MissingVarsLine);
        }

        let local_id = local_id.ok_or(ConfigParseError::NoMyselfNode)?;

        let mut state = ClusterState {
            nodes,
            local_id,
            config_epoch,
            last_vote_epoch,
            slot_map,
            state: ClusterHealth::Unknown,
        };
        state.rebuild_slot_lists();
        state.update_health();

        Ok((state, incarnation))
    }
}

/// Parses `vars currentEpoch <n> lastIncarnation <n> [lastVoteEpoch <n>]`.
fn parse_vars_line(line: &str) -> Result<(u64, u64, u64), ConfigParseError> {
    let err = || ConfigParseError::InvalidVarsLine(line.to_string());
    let mut parts = line.split_whitespace();
    if parts.next() != Some("vars") {
        return Err(err());
    }

    let mut config_epoch = None;
    let mut incarnation = None;
    let mut last_vote_epoch = 0u64;

    while let Some(key) = parts.next() {
        let val: u64 = parts.next().ok_or_else(err)?.parse().map_err(|_| err())?;
        match key {
            "currentEpoch" => config_epoch = Some(val),
            "lastIncarnation" => incarnation = Some(val),
            "lastVoteEpoch" => last_vote_epoch = val,
            _ => return Err(err()),
        }
    }

    match (config_epoch, incarnation) {
        (Some(epoch), Some(inc)) => Ok((epoch, inc, last_vote_epoch)),
        _ => Err(err()),
    }
}

/// Parses an `ip:port@bus-port` field from a `nodes.conf` line.
fn parse_addr_field(s: &str) -> Result<(SocketAddr, u16), ConfigParseError> {
    let err = || ConfigParseError::InvalidAddress(s.to_string());
    let (client_part, bus_part) = s.split_once('@').ok_or_else(err)?;
    let client_addr: SocketAddr = client_part.parse().map_err(|_| err())?;
    let bus_port: u16 = bus_part.parse().map_err(|_| err())?;
    Ok((client_addr, bus_port))
}

/// Parses a slot range string like `"0-5460"` or `"100"`.
fn parse_slot_range(s: &str) -> Result<SlotRange, ConfigParseError> {
    let err = || ConfigParseError::InvalidSlotRange(s.to_string());
    if let Some((start_str, end_str)) = s.split_once('-') {
        let start: u16 = start_str.parse().map_err(|_| err())?;
        let end: u16 = end_str.parse().map_err(|_| err())?;
        SlotRange::try_new(start, end).map_err(|_| err())
    } else {
        let slot: u16 = s.parse().map_err(|_| err())?;
        SlotRange::try_new(slot, slot).map_err(|_| err())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topology::DEFAULT_BUS_PORT_OFFSET;
    use std::net::{IpAddr, Ipv4Addr};

    fn test_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port)
    }

    #[test]
    fn roundtrip_single_node() {
        let id = NodeId::new();
        let mut node = ClusterNode::new_primary(id, test_addr(6379));
        node.set_myself();

        let state = ClusterState::single_node(node);
        let conf = state.to_nodes_conf(42);

        let (restored, incarnation) = ClusterState::from_nodes_conf(&conf).unwrap();
        assert_eq!(incarnation, 42);
        assert_eq!(restored.local_id, id);
        assert_eq!(restored.config_epoch, 1);
        assert!(restored.owns_slot(0));
        assert!(restored.owns_slot(16383));
        assert_eq!(restored.nodes.len(), 1);
        assert!(restored.nodes[&id].flags.myself);
    }

    #[test]
    fn roundtrip_multi_node_and_replica() {
        let id1 = NodeId::new();
        let id2 = NodeId::new();
        let replica_id = NodeId::new();

        let mut node1 = ClusterNode::new_primary(id1, test_addr(6379));
        node1.set_myself();

        let mut state = ClusterState::new(id1);
        state.add_node(node1);
        state.add_node(ClusterNode::new_primary(id2, test_addr(6380)));
        state.add_node(ClusterNode::new_replica(
            replica_id,
            test_addr(6381),
            id1,
            DEFAULT_BUS_PORT_OFFSET,
        ));

        state.slot_map.assign_range(SlotRange::new(0, 8191), id1);
        state
            .slot_map
            .assign_range(SlotRange::new(8192, 16383), id2);
        state.rebuild_slot_lists();
        state.config_epoch = 5;
        state.last_vote_epoch = 4;
        state.update_health();

        let conf = state.to_nodes_conf(10);
        let (restored, incarnation) = ClusterState::from_nodes_conf(&conf).unwrap();

        assert_eq!(incarnation, 10);
        assert_eq!(restored.config_epoch, 5);
        assert_eq!(restored.last_vote_epoch, 4);
        assert_eq!(restored.local_id, id1);
        assert_eq!(restored.nodes.len(), 3);
        assert_eq!(restored.slot_map.owner(0), Some(id1));
        assert_eq!(restored.slot_map.owner(8192), Some(id2));
        assert_eq!(restored.slot_map.owner(16383), Some(id2));
        assert_eq!(restored.state, ClusterHealth::Ok);

        let restored_replica = &restored.nodes[&replica_id];
        assert_eq!(restored_replica.role, NodeRole::Replica);
        assert_eq!(restored_replica.replicates, Some(id1));
        assert_eq!(restored.replicas_of(id1).count(), 1);
    }

    #[test]
    fn parses_legacy_vars_without_last_vote_epoch() {
        let id = NodeId::new();
        let conf = format!(
            "vars currentEpoch 3 lastIncarnation 7\n\
             {id} 127.0.0.1:6379@16379 myself,master - 0 0 3 connected 0-16383\n"
        );
        let (state, incarnation) = ClusterState::from_nodes_conf(&conf).unwrap();
        assert_eq!(state.config_epoch, 3);
        assert_eq!(incarnation, 7);
        assert_eq!(state.last_vote_epoch, 0);
    }

    #[test]
    fn flags_match_exact_tokens_not_substrings() {
        let id = NodeId::new();
        // "notmyself" contains "myself" as a substring and must not match.
        let conf = format!(
            "vars currentEpoch 0 lastIncarnation 0\n\
             {id} 127.0.0.1:6379@16379 notmyself,master - 0 0 0 connected\n"
        );
        assert_eq!(
            ClusterState::from_nodes_conf(&conf).unwrap_err(),
            ConfigParseError::NoMyselfNode
        );
    }

    #[test]
    fn parse_errors_validate_vars_keys_and_structure() {
        assert_eq!(
            ClusterState::from_nodes_conf("# comment\n").unwrap_err(),
            ConfigParseError::MissingVarsLine
        );
        assert!(matches!(
            ClusterState::from_nodes_conf("vars bad\n").unwrap_err(),
            ConfigParseError::InvalidVarsLine(_)
        ));
        // Wrong key names in vars header must be rejected.
        assert!(matches!(
            ClusterState::from_nodes_conf(
                "vars bogusKey 1 lastIncarnation 2\n\
                 00000000-0000-0000-0000-000000000001 127.0.0.1:6379@16379 myself,master - 0 0 0 connected\n"
            )
            .unwrap_err(),
            ConfigParseError::InvalidVarsLine(_)
        ));
        assert_eq!(
            ClusterState::from_nodes_conf(
                "vars currentEpoch 0 lastIncarnation 0\n\
                 00000000-0000-0000-0000-000000000001 127.0.0.1:6379@16379 master - 0 0 0 connected\n"
            )
            .unwrap_err(),
            ConfigParseError::NoMyselfNode
        );
    }

    #[test]
    fn duplicate_myself_flags_are_rejected() {
        let id1 = NodeId::new();
        let id2 = NodeId::new();

        let two_myself_lines = format!(
            "vars currentEpoch 1 lastIncarnation 1\n\
             {id1} 127.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-8191\n\
             {id2} 127.0.0.1:6380@16380 myself,master - 0 0 1 connected 8192-16383\n"
        );
        assert_eq!(
            ClusterState::from_nodes_conf(&two_myself_lines).unwrap_err(),
            ConfigParseError::DuplicateMyselfNode
        );

        let repeated_myself_flag = format!(
            "vars currentEpoch 1 lastIncarnation 1\n\
             {id1} 127.0.0.1:6379@16379 myself,myself,master - 0 0 1 connected 0-16383\n"
        );
        assert_eq!(
            ClusterState::from_nodes_conf(&repeated_myself_flag).unwrap_err(),
            ConfigParseError::DuplicateMyselfNode
        );
    }

    #[test]
    fn overlapping_slot_ranges_keep_node_slot_lists_in_sync_with_slot_map() {
        let id1 = NodeId::new();
        let id2 = NodeId::new();
        let conf = format!(
            "vars currentEpoch 2 lastIncarnation 1\n\
             {id1} 127.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-100\n\
             {id2} 127.0.0.1:6380@16380 master - 0 0 2 connected 50-150\n"
        );

        let (state, _) = ClusterState::from_nodes_conf(&conf).unwrap();
        assert_eq!(state.slot_map.owner(49), Some(id1));
        assert_eq!(state.slot_map.owner(50), Some(id2));
        assert_eq!(state.nodes[&id1].slots, vec![SlotRange::new(0, 49)]);
        assert_eq!(state.nodes[&id2].slots, vec![SlotRange::new(50, 150)]);
    }

    #[test]
    fn handshake_flag_roundtrips_through_nodes_conf() {
        let local_id = NodeId::new();
        let peer_id = NodeId::new();

        let mut local = ClusterNode::new_primary(local_id, test_addr(6379));
        local.set_myself();
        let mut peer = ClusterNode::new_primary(peer_id, test_addr(6380));
        peer.flags.handshake = true;

        let mut state = ClusterState::single_node(local);
        state.add_node(peer);

        let conf = state.to_nodes_conf(5);
        assert!(conf.contains("master,handshake"));

        let (restored, incarnation) = ClusterState::from_nodes_conf(&conf).unwrap();
        assert_eq!(incarnation, 5);
        assert!(!restored.nodes[&local_id].flags.handshake);
        assert!(restored.nodes[&peer_id].flags.handshake);

        // Second serialization matches the first.
        assert_eq!(restored.to_nodes_conf(5), conf);
    }
}
