//! `ember-cluster`: distributed coordination for ember.
//!
//! Provides the pure-synchronous building blocks for running ember as a
//! distributed cluster with automatic failover and horizontal scaling:
//!
//! - **Slot management**: 16,384 hash slots distributed across nodes
//! - **Topology tracking**: Node membership, roles, health monitoring, and `nodes.conf` persistence
//! - **Failure detection**: SWIM gossip protocol for quick detection
//! - **Configuration**: Slot ownership resolved by config epoch over gossip
//! - **Migration**: Live slot resharding state tracking without downtime
//!
//! # Quick Start
//!
//! ```rust
//! use ember_cluster::{ClusterNode, ClusterState, NodeId, key_slot};
//!
//! // Create a single-node cluster
//! let node_id = NodeId::new();
//! let node = ClusterNode::new_primary(node_id, "127.0.0.1:6379".parse().unwrap());
//! let cluster = ClusterState::single_node(node);
//!
//! // Route a key to its slot
//! let slot = key_slot(b"mykey");
//! assert!(cluster.owns_slot(slot));
//! ```

mod auth;
mod election;
mod error;
mod gossip;
mod message;
mod migration;
mod nodes_conf;
mod slots;
mod topology;

pub use auth::{ClusterSecret, TAG_LEN};
pub use election::Election;
pub use error::ClusterError;
pub use gossip::{GossipConfig, GossipEngine, GossipEvent, MemberState, MemberStatus};
pub use message::{
    ElectionMessage, GossipMessage, MemberInfo, NodeUpdate, PeerRole, MAX_MESSAGE_AGE,
};
pub use migration::{Migration, MigrationError, MigrationManager};
pub use nodes_conf::ConfigParseError;
pub use slots::{key_slot, SlotMap, SlotRange, SLOT_COUNT};
pub use topology::{
    gossip_port, ClusterHealth, ClusterNode, ClusterState, NodeFlags, NodeId, NodeRole,
    SlotClaimResult, DEFAULT_BUS_PORT_OFFSET, MAX_CLUSTER_NODES, MAX_CONFIG_EPOCH,
};
