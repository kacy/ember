//! Cluster management subcommands.
//!
//! Provides typed CLI subcommands for cluster operations. Single-node variants
//! map to `CLUSTER <subcommand>` wire commands. The `Create`, `Check`,
//! `Reshard`, and `Rebalance` subcommands are multi-step orchestrations that
//! coordinate across multiple nodes.

mod check;
mod create;
mod parse;
mod rebalance;
mod reshard;

use std::process::ExitCode;

use clap::Subcommand;
use colored::Colorize;
use ember_client::{Client, TlsClientConfig};
use ember_protocol::Frame;

use crate::connect::{self, AuthCredentials};

use self::parse::{frame_to_string, is_ok, parse_host_port, parse_nodes_output, NodeInfo};

/// Total number of hash slots in a Redis/Ember cluster.
const SLOT_COUNT: u16 = 16384;

/// Maximum valid hash slot index.
const MAX_SLOT: u16 = SLOT_COUNT - 1;

/// Cluster management actions.
#[derive(Debug, Subcommand)]
pub(crate) enum ClusterCommand {
    /// Show cluster info (state, slots, known nodes).
    Info,

    /// List all known nodes in the cluster.
    Nodes,

    /// Show slot-to-node mapping.
    Slots,

    /// Return the hash slot for a given key.
    Keyslot {
        /// The key to hash.
        key: String,
    },

    /// Return this node's unique ID.
    Myid,

    /// Introduce a new node to the cluster.
    Meet {
        /// IP address of the node to meet.
        ip: String,
        /// Port of the node to meet.
        port: u16,
    },

    /// Remove a node from the cluster.
    Forget {
        /// Node ID to remove.
        node_id: String,
    },

    /// Assign hash slots to this node.
    Addslots {
        /// Slot numbers to assign.
        #[arg(required = true, num_args = 1..)]
        slots: Vec<u16>,
    },

    /// Assign a contiguous range of hash slots to this node.
    Addslotsrange {
        /// First slot in the range (inclusive).
        start: u16,
        /// Last slot in the range (inclusive).
        end: u16,
    },

    /// Remove hash slots from this node.
    Delslots {
        /// Slot numbers to remove.
        #[arg(required = true, num_args = 1..)]
        slots: Vec<u16>,
    },

    /// Configure a specific hash slot.
    Setslot {
        /// The slot number to configure.
        slot: u16,

        /// The action to take on the slot.
        #[command(subcommand)]
        action: SetslotAction,
    },

    /// Make this node a replica of the given node.
    Replicate {
        /// Node ID to replicate.
        node_id: String,
    },

    /// List replica nodes of the given primary node.
    Replicas {
        /// Primary node ID to inspect.
        node_id: String,
    },

    /// Trigger a manual failover.
    Failover {
        /// Force failover without agreement from the master.
        #[arg(long)]
        force: bool,

        /// Take over without waiting for the cluster to agree.
        #[arg(long)]
        takeover: bool,
    },

    /// Return the number of keys in a hash slot.
    Countkeysinslot {
        /// The slot number to count.
        slot: u16,
    },

    /// Return keys in a hash slot.
    Getkeysinslot {
        /// The slot number to query.
        slot: u16,
        /// Maximum number of keys to return.
        count: u32,
    },

    /// Create a new cluster from a list of nodes.
    ///
    /// Connects to each node, assigns slots evenly, and issues CLUSTER MEET
    /// to form the cluster. All nodes must be in cluster mode and have no
    /// slots assigned.
    Create {
        /// Node addresses in host:port format.
        #[arg(required = true, num_args = 1..)]
        nodes: Vec<String>,

        /// Number of replicas per primary (default: 0).
        #[arg(long, default_value_t = 0)]
        replicas: usize,
    },

    /// Check cluster health and slot coverage.
    ///
    /// Connects to a node, fetches CLUSTER NODES, and verifies that all
    /// 16384 slots are covered with no FAIL/PFAIL nodes.
    Check {
        /// Node address to query (default: 127.0.0.1:6379).
        #[arg(default_value = "127.0.0.1:6379")]
        node: String,
    },

    /// Move hash slots from one node to another.
    ///
    /// Migrates the specified number of slots (and their keys) from the
    /// source node to the target node using the standard import/migrate
    /// protocol.
    Reshard {
        /// Node address to connect to (default: 127.0.0.1:6379).
        #[arg(default_value = "127.0.0.1:6379")]
        node: String,

        /// Number of slots to move.
        #[arg(long)]
        slots: u16,

        /// Source node ID.
        #[arg(long)]
        from: String,

        /// Target node ID.
        #[arg(long)]
        to: String,
    },

    /// Rebalance slots across all primaries.
    ///
    /// Computes the ideal distribution (16384 / primaries) and moves
    /// slots from over-provisioned to under-provisioned nodes.
    Rebalance {
        /// Node address to connect to (default: 127.0.0.1:6379).
        #[arg(default_value = "127.0.0.1:6379")]
        node: String,
    },
}

/// Actions for the `CLUSTER SETSLOT` command.
#[derive(Debug, Subcommand)]
pub(crate) enum SetslotAction {
    /// Mark slot as importing from another node.
    Importing {
        /// Source node ID.
        node_id: String,
    },
    /// Mark slot as migrating to another node.
    Migrating {
        /// Destination node ID.
        node_id: String,
    },
    /// Assign slot to a specific node.
    Node {
        /// Target node ID.
        node_id: String,
    },
    /// Clear any importing/migrating state for the slot.
    Stable,
}

fn validate_slot(slot: u16) -> Result<(), String> {
    validate_slot_labeled(None, slot)
}

fn validate_slot_labeled(label: Option<&str>, slot: u16) -> Result<(), String> {
    if slot > MAX_SLOT {
        return match label {
            Some(name) => Err(format!(
                "invalid {name} slot {slot}: hash slots must be in the range 0-{MAX_SLOT}"
            )),
            None => Err(format!(
                "invalid slot {slot}: hash slots must be in the range 0-{MAX_SLOT}"
            )),
        };
    }
    Ok(())
}

fn slot_list_tokens(sub: &str, slots: &[u16]) -> Vec<String> {
    let mut tokens = Vec::with_capacity(slots.len() + 2);
    tokens.extend(["CLUSTER".into(), sub.into()]);
    tokens.extend(slots.iter().map(u16::to_string));
    tokens
}

impl ClusterCommand {
    /// Validates command arguments before opening network connections.
    ///
    /// Catches obvious input errors (out-of-range slots, invalid addresses,
    /// conflicting flags) early so the CLI reports a clear message locally.
    pub(crate) fn validate(&self) -> Result<(), String> {
        match self {
            Self::Addslots { slots } | Self::Delslots { slots } => {
                for &slot in slots {
                    validate_slot(slot)?;
                }
            }
            Self::Addslotsrange { start, end } => {
                validate_slot_labeled(Some("start"), *start)?;
                validate_slot_labeled(Some("end"), *end)?;
                if start > end {
                    return Err(format!("start slot {start} must not exceed end slot {end}"));
                }
            }
            Self::Setslot { slot, .. }
            | Self::Countkeysinslot { slot }
            | Self::Getkeysinslot { slot, .. } => {
                validate_slot(*slot)?;
            }
            Self::Failover {
                force: true,
                takeover: true,
            } => {
                return Err("--force and --takeover cannot be used together".into());
            }
            Self::Create { nodes, replicas } => {
                if nodes.len() < 3 {
                    return Err("cluster create requires at least 3 nodes".into());
                }
                let min_nodes = replicas
                    .checked_add(1)
                    .and_then(|per_shard| per_shard.checked_mul(3))
                    .ok_or_else(|| format!("invalid replica count {replicas}"))?;
                if nodes.len() < min_nodes {
                    return Err(format!(
                        "not enough nodes for {replicas} replica(s): need at least {min_nodes}, got {}",
                        nodes.len()
                    ));
                }
                for addr in nodes {
                    parse_host_port(addr).map_err(|e| format!("invalid address '{addr}': {e}"))?;
                }
            }
            Self::Check { node } | Self::Rebalance { node } => {
                parse_host_port(node).map_err(|e| format!("invalid address '{node}': {e}"))?;
            }
            Self::Reshard {
                node,
                slots,
                from,
                to,
            } => {
                parse_host_port(node).map_err(|e| format!("invalid address '{node}': {e}"))?;
                if *slots == 0 {
                    return Err("--slots must be at least 1".into());
                }
                if *slots > SLOT_COUNT {
                    return Err(format!("--slots cannot exceed {SLOT_COUNT}"));
                }
                if from == to {
                    return Err("--from and --to must be different nodes".into());
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Converts a single-node cluster command into RESP3 command tokens.
    ///
    /// Returns `Some(["CLUSTER", ...])` for wire commands, or `None` for
    /// multi-step orchestrated commands (`Create`, `Check`, `Reshard`,
    /// `Rebalance`) that manage their own connections.
    pub(crate) fn to_tokens(&self) -> Option<Vec<String>> {
        let tokens = match self {
            Self::Info => vec!["CLUSTER".into(), "INFO".into()],
            Self::Nodes => vec!["CLUSTER".into(), "NODES".into()],
            Self::Slots => vec!["CLUSTER".into(), "SLOTS".into()],
            Self::Keyslot { key } => vec!["CLUSTER".into(), "KEYSLOT".into(), key.clone()],
            Self::Myid => vec!["CLUSTER".into(), "MYID".into()],
            Self::Meet { ip, port } => vec![
                "CLUSTER".into(),
                "MEET".into(),
                ip.clone(),
                port.to_string(),
            ],
            Self::Forget { node_id } => {
                vec!["CLUSTER".into(), "FORGET".into(), node_id.clone()]
            }
            Self::Addslots { slots } => slot_list_tokens("ADDSLOTS", slots),
            Self::Addslotsrange { start, end } => vec![
                "CLUSTER".into(),
                "ADDSLOTSRANGE".into(),
                start.to_string(),
                end.to_string(),
            ],
            Self::Delslots { slots } => slot_list_tokens("DELSLOTS", slots),
            Self::Setslot { slot, action } => {
                let mut tokens = vec!["CLUSTER".into(), "SETSLOT".into(), slot.to_string()];
                match action {
                    SetslotAction::Importing { node_id } => {
                        tokens.extend(["IMPORTING".into(), node_id.clone()]);
                    }
                    SetslotAction::Migrating { node_id } => {
                        tokens.extend(["MIGRATING".into(), node_id.clone()]);
                    }
                    SetslotAction::Node { node_id } => {
                        tokens.extend(["NODE".into(), node_id.clone()]);
                    }
                    SetslotAction::Stable => tokens.push("STABLE".into()),
                }
                tokens
            }
            Self::Replicate { node_id } => {
                vec!["CLUSTER".into(), "REPLICATE".into(), node_id.clone()]
            }
            Self::Replicas { node_id } => {
                vec!["CLUSTER".into(), "REPLICAS".into(), node_id.clone()]
            }
            Self::Failover { force, takeover } => {
                let mut tokens = vec!["CLUSTER".into(), "FAILOVER".into()];
                if *force {
                    tokens.push("FORCE".into());
                }
                if *takeover {
                    tokens.push("TAKEOVER".into());
                }
                tokens
            }
            Self::Countkeysinslot { slot } => {
                vec!["CLUSTER".into(), "COUNTKEYSINSLOT".into(), slot.to_string()]
            }
            Self::Getkeysinslot { slot, count } => vec![
                "CLUSTER".into(),
                "GETKEYSINSLOT".into(),
                slot.to_string(),
                count.to_string(),
            ],
            Self::Create { .. }
            | Self::Check { .. }
            | Self::Reshard { .. }
            | Self::Rebalance { .. } => return None,
        };
        Some(tokens)
    }
}

/// Validates and executes a cluster subcommand.
pub(crate) fn run_cluster(
    cmd: &ClusterCommand,
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    if let Err(msg) = cmd.validate() {
        eprintln!("{}", format!("error: {msg}").red());
        return ExitCode::FAILURE;
    }

    connect::run_with_runtime(async {
        match cmd {
            ClusterCommand::Create { nodes, replicas } => {
                create::run_cluster_create(nodes, *replicas, auth, tls).await
            }
            ClusterCommand::Check { node } => check::run_cluster_check(node, auth, tls).await,
            ClusterCommand::Reshard {
                node,
                slots,
                from,
                to,
            } => reshard::run_cluster_reshard(node, *slots, from, to, auth, tls).await,
            ClusterCommand::Rebalance { node } => {
                rebalance::run_cluster_rebalance(node, auth, tls).await
            }
            _ => {
                let Some(tokens) = cmd.to_tokens() else {
                    return ExitCode::FAILURE;
                };
                connect::exec_oneshot(host, port, auth, tls, &tokens).await
            }
        }
    })
}

/// Sends a command and verifies the reply is `Simple("OK")`.
async fn send_ok<S: AsRef<[u8]>>(conn: &mut Client, args: &[S]) -> Result<(), String> {
    match conn.send(args).await {
        Ok(frame) if is_ok(&frame) => Ok(()),
        Ok(frame) => Err(frame_to_string(&frame)),
        Err(e) => Err(e.to_string()),
    }
}

/// Sends a command expecting a bulk or simple string response.
async fn send_string<S: AsRef<[u8]>>(conn: &mut Client, args: &[S]) -> Result<String, String> {
    match conn.send(args).await {
        Ok(Frame::Bulk(b)) => Ok(String::from_utf8_lossy(&b).into_owned()),
        Ok(Frame::Simple(s)) => Ok(s),
        Ok(frame) => Err(frame_to_string(&frame)),
        Err(e) => Err(e.to_string()),
    }
}

/// Connects to `addr`, fetches `CLUSTER NODES`, disconnects, and parses the topology.
async fn fetch_cluster_nodes(
    addr: &str,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> Result<Vec<NodeInfo>, ExitCode> {
    let (host, port) = parse_host_port(addr).map_err(|e| {
        eprintln!("{}", format!("invalid address '{addr}': {e}").red());
        ExitCode::FAILURE
    })?;
    let mut conn = connect::connect_and_auth(host, port, auth, tls).await?;
    let res = send_string(&mut conn, &["CLUSTER", "NODES"]).await;
    conn.disconnect().await;
    match res {
        Ok(output) => Ok(parse_nodes_output(&output)),
        Err(e) => {
            eprintln!("{}", format!("CLUSTER NODES failed: {e}").red());
            Err(ExitCode::FAILURE)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ClusterCommand, SetslotAction};

    #[test]
    fn wire_command_tokens() {
        assert_eq!(
            ClusterCommand::Info.to_tokens().unwrap(),
            ["CLUSTER", "INFO"]
        );
        assert_eq!(
            ClusterCommand::Nodes.to_tokens().unwrap(),
            ["CLUSTER", "NODES"]
        );
        assert_eq!(
            ClusterCommand::Slots.to_tokens().unwrap(),
            ["CLUSTER", "SLOTS"]
        );
        assert_eq!(
            ClusterCommand::Myid.to_tokens().unwrap(),
            ["CLUSTER", "MYID"]
        );
        assert_eq!(
            ClusterCommand::Keyslot {
                key: "mykey".into()
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "KEYSLOT", "mykey"]
        );
        assert_eq!(
            ClusterCommand::Meet {
                ip: "10.0.0.1".into(),
                port: 6379
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "MEET", "10.0.0.1", "6379"]
        );
        assert_eq!(
            ClusterCommand::Forget {
                node_id: "abc123".into()
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "FORGET", "abc123"]
        );
        assert_eq!(
            ClusterCommand::Addslots {
                slots: vec![0, 1, 2]
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "ADDSLOTS", "0", "1", "2"]
        );
        assert_eq!(
            ClusterCommand::Addslotsrange {
                start: 0,
                end: 5460
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]
        );
        assert_eq!(
            ClusterCommand::Delslots {
                slots: vec![100, 200]
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "DELSLOTS", "100", "200"]
        );
        assert_eq!(
            ClusterCommand::Replicate {
                node_id: "master-1".into()
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "REPLICATE", "master-1"]
        );
        assert_eq!(
            ClusterCommand::Replicas {
                node_id: "master-1".into()
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "REPLICAS", "master-1"]
        );
        assert_eq!(
            ClusterCommand::Countkeysinslot { slot: 999 }
                .to_tokens()
                .unwrap(),
            ["CLUSTER", "COUNTKEYSINSLOT", "999"]
        );
        assert_eq!(
            ClusterCommand::Getkeysinslot {
                slot: 500,
                count: 10
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "GETKEYSINSLOT", "500", "10"]
        );
    }

    #[test]
    fn setslot_and_failover_tokens() {
        assert_eq!(
            ClusterCommand::Setslot {
                slot: 42,
                action: SetslotAction::Importing {
                    node_id: "node-a".into()
                }
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "SETSLOT", "42", "IMPORTING", "node-a"]
        );
        assert_eq!(
            ClusterCommand::Setslot {
                slot: 42,
                action: SetslotAction::Migrating {
                    node_id: "node-b".into()
                }
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "SETSLOT", "42", "MIGRATING", "node-b"]
        );
        assert_eq!(
            ClusterCommand::Setslot {
                slot: 42,
                action: SetslotAction::Node {
                    node_id: "node-c".into()
                }
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "SETSLOT", "42", "NODE", "node-c"]
        );
        assert_eq!(
            ClusterCommand::Setslot {
                slot: 42,
                action: SetslotAction::Stable
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "SETSLOT", "42", "STABLE"]
        );
        assert_eq!(
            ClusterCommand::Failover {
                force: false,
                takeover: false
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "FAILOVER"]
        );
        assert_eq!(
            ClusterCommand::Failover {
                force: true,
                takeover: false
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "FAILOVER", "FORCE"]
        );
        assert_eq!(
            ClusterCommand::Failover {
                force: false,
                takeover: true
            }
            .to_tokens()
            .unwrap(),
            ["CLUSTER", "FAILOVER", "TAKEOVER"]
        );
    }

    #[test]
    fn orchestrated_commands_return_none_tokens() {
        let cmds = [
            ClusterCommand::Create {
                nodes: vec!["a:1".into(), "b:2".into(), "c:3".into()],
                replicas: 0,
            },
            ClusterCommand::Check { node: "a:1".into() },
            ClusterCommand::Reshard {
                node: "a:1".into(),
                slots: 10,
                from: "x".into(),
                to: "y".into(),
            },
            ClusterCommand::Rebalance { node: "a:1".into() },
        ];
        for cmd in &cmds {
            assert!(cmd.to_tokens().is_none());
        }
    }

    #[test]
    fn validate_slot_bounds_and_failover() {
        assert!(ClusterCommand::Countkeysinslot { slot: 16383 }
            .validate()
            .is_ok());
        assert!(ClusterCommand::Countkeysinslot { slot: 16384 }
            .validate()
            .is_err());
        assert!(ClusterCommand::Getkeysinslot {
            slot: 16384,
            count: 10
        }
        .validate()
        .is_err());
        assert!(ClusterCommand::Failover {
            force: true,
            takeover: true
        }
        .validate()
        .is_err());
        assert!(ClusterCommand::Failover {
            force: true,
            takeover: false
        }
        .validate()
        .is_ok());
    }

    #[test]
    fn validate_create_check_reshard_rebalance() {
        assert!(ClusterCommand::Create {
            nodes: vec!["a:1".into(), "b:2".into()],
            replicas: 0,
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Create {
            nodes: vec!["a:1".into(), "b:2".into(), "c:3".into()],
            replicas: 1,
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Create {
            nodes: vec!["a:1".into(), "b:2".into(), "no-port".into()],
            replicas: 0,
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Create {
            nodes: vec!["a:1".into(), "b:2".into(), "c:3".into()],
            replicas: 0,
        }
        .validate()
        .is_ok());

        assert!(ClusterCommand::Check {
            node: "bad-addr".into()
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Rebalance {
            node: ":6379".into()
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Reshard {
            node: "bad-addr".into(),
            slots: 10,
            from: "aaa".into(),
            to: "bbb".into(),
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Reshard {
            node: "127.0.0.1:6379".into(),
            slots: 0,
            from: "aaa".into(),
            to: "bbb".into(),
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Reshard {
            node: "127.0.0.1:6379".into(),
            slots: 100,
            from: "aaa".into(),
            to: "aaa".into(),
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Reshard {
            node: "127.0.0.1:6379".into(),
            slots: 16385,
            from: "aaa".into(),
            to: "bbb".into(),
        }
        .validate()
        .is_err());

        assert!(ClusterCommand::Reshard {
            node: "127.0.0.1:6379".into(),
            slots: 100,
            from: "aaa".into(),
            to: "bbb".into(),
        }
        .validate()
        .is_ok());
    }
}
