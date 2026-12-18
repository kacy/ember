//! Error types for the core engine.

use thiserror::Error;

/// Errors returned by shard or engine transport operations.
#[derive(Debug, Error)]
pub enum ShardError {
    /// The target shard is no longer running (channel closed).
    #[error("shard unavailable")]
    Unavailable,
}

/// Errors returned by [`Engine::broadcast_ok`](crate::Engine::broadcast_ok).
#[derive(Debug, Error)]
pub enum BroadcastError {
    /// A shard could not be reached.
    #[error(transparent)]
    Shard(#[from] ShardError),
    /// A shard returned an error response.
    #[error("{0}")]
    Command(String),
    /// A shard rejected the command due to memory limits.
    #[error("OOM command not allowed when used memory > 'maxmemory'")]
    OutOfMemory,
    /// A shard rejected the command due to a type mismatch.
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
}
