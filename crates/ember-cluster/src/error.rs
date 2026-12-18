//! Error types for cluster topology operations.

use crate::NodeId;

/// Errors returned by cluster topology operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClusterError {
    /// The referenced node does not exist in the cluster state.
    #[error("node {0} not found in cluster state")]
    NodeNotFound(NodeId),

    /// The operation requires a replica node.
    #[error("node {0} is not a replica")]
    NotAReplica(NodeId),

    /// A replica has no primary node configured.
    #[error("replica {0} has no primary configured")]
    NoPrimaryConfigured(NodeId),
}
