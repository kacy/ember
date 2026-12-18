//! Typed command API for the ember client.
//!
//! Provides ergonomic methods on [`Client`] organized by Redis data-type
//! domain. Value inputs accept `impl AsRef<[u8]>` (`&str`, `String`, `Vec<u8>`,
//! `Bytes`), and binary outputs return [`Bytes`].

mod bitmap;
mod hashes;
mod keys;
mod lists;
mod pubsub;
mod server;
mod sets;
mod sorted_sets;
mod strings;

use bytes::Bytes;
use ember_protocol::types::Frame;

use crate::connection::{Client, ClientError};
use crate::pipeline::Pipeline;

/// A page of keys returned by [`Client::scan`].
///
/// Iterate until `cursor` is `0` to walk the full keyspace.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScanPage {
    /// Cursor for the next call. `0` means iteration is complete.
    pub cursor: u64,
    /// Keys returned in this page.
    pub keys: Vec<Bytes>,
}

/// A single entry from [`Client::slowlog_get`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SlowlogEntry {
    /// Monotonically increasing log entry ID.
    pub id: i64,
    /// Unix timestamp (seconds) when the command was logged.
    pub timestamp: i64,
    /// Execution time in microseconds.
    pub duration_us: i64,
    /// The command and its arguments as raw bytes.
    pub command: Vec<Bytes>,
}

/// Which end of a list to pop from in [`Client::lmpop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ListDirection {
    /// Pop from the head (left) of the list.
    Left,
    /// Pop from the tail (right) of the list.
    Right,
}

impl ListDirection {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Left => b"LEFT",
            Self::Right => b"RIGHT",
        }
    }
}

/// Whether to pop minimum- or maximum-score members in [`Client::zmpop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PopOrder {
    /// Pop members with the lowest scores.
    Min,
    /// Pop members with the highest scores.
    Max,
}

impl PopOrder {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Min => b"MIN",
            Self::Max => b"MAX",
        }
    }
}

/// Bitwise operation for [`Client::bitop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitOp {
    /// Bitwise AND across source keys.
    And,
    /// Bitwise OR across source keys.
    Or,
    /// Bitwise XOR across source keys.
    Xor,
    /// Bitwise NOT of a single source key.
    Not,
}

impl BitOp {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::And => b"AND",
            Self::Or => b"OR",
            Self::Xor => b"XOR",
            Self::Not => b"NOT",
        }
    }
}

/// Index unit for range bounds in [`Client::bitcount`] and [`Client::bitpos`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitUnit {
    /// Interpret range bounds as byte offsets.
    Byte,
    /// Interpret range bounds as bit offsets.
    Bit,
}

impl BitUnit {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Byte => b"BYTE",
            Self::Bit => b"BIT",
        }
    }
}

impl Client {
    /// Executes all commands queued in `pipeline` as a single batch.
    ///
    /// Returns one raw [`Frame`] per command in the same order they were
    /// queued. An empty pipeline returns an empty `Vec` without touching the
    /// network.
    pub async fn execute_pipeline(
        &mut self,
        pipeline: Pipeline,
    ) -> Result<Vec<Frame>, ClientError> {
        if pipeline.is_empty() {
            return Ok(Vec::new());
        }
        self.send_batch(&pipeline.cmds).await
    }
}
