//! Typed command API for the ember client.
//!
//! Provides ergonomic methods on [`Client`] organized by Redis data-type
//! domain. Value inputs accept `impl AsRef<[u8]>` (`&str`, `String`, `Vec<u8>`,
//! `Bytes`), and binary outputs return [`Bytes`].

mod bitmap;
mod hashes;
mod hyperloglog;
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
use crate::frame_builder::Cmd;
use crate::pipeline::Pipeline;

/// Expiration update option for [`Client::getex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GetExOption {
    /// `EX seconds`: set TTL in seconds.
    Ex(u64),
    /// `PX millis`: set TTL in milliseconds.
    Px(u64),
    /// `EXAT timestamp`: expire at an absolute Unix timestamp in seconds.
    ExAt(u64),
    /// `PXAT timestamp_ms`: expire at an absolute Unix timestamp in milliseconds.
    PxAt(u64),
    /// `PERSIST`: remove any existing expiration.
    Persist,
}

/// Insertion position relative to `pivot` for [`Client::linsert`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ListInsertPosition {
    /// Insert before the pivot element.
    Before,
    /// Insert after the pivot element.
    After,
}

impl ListInsertPosition {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Before => b"BEFORE",
            Self::After => b"AFTER",
        }
    }
}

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

/// A page of field-value pairs returned by [`Client::hscan`].
///
/// Iterate until `cursor` is `0` to walk the entire hash.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HashScanPage {
    /// Cursor for the next call. `0` means iteration is complete.
    pub cursor: u64,
    /// Field-value pairs returned in this page.
    pub fields: Vec<(Bytes, Bytes)>,
}

/// A page of members returned by [`Client::sscan`].
///
/// Iterate until `cursor` is `0` to walk the entire set.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SetScanPage {
    /// Cursor for the next call. `0` means iteration is complete.
    pub cursor: u64,
    /// Set members returned in this page.
    pub members: Vec<Bytes>,
}

/// A page of scored members returned by [`Client::zscan`].
///
/// Iterate until `cursor` is `0` to walk the entire sorted set.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ZScanPage {
    /// Cursor for the next call. `0` means iteration is complete.
    pub cursor: u64,
    /// `(member, score)` pairs returned in this page.
    pub members: Vec<(Bytes, f64)>,
}

/// Builds a scan frame (`SCAN`, `HSCAN`, `SSCAN`, or `ZSCAN`).
pub(crate) fn scan_frame(
    name: &'static [u8],
    key: Option<&str>,
    cursor: u64,
    count: Option<u32>,
    pattern: Option<&str>,
) -> Frame {
    let extra = 1
        + usize::from(key.is_some())
        + if pattern.is_some() { 2 } else { 0 }
        + if count.is_some() { 2 } else { 0 };
    let mut cmd = Cmd::with_capacity(name, extra);
    if let Some(k) = key {
        cmd = cmd.arg(k);
    }
    cmd = cmd.display_arg(cursor);
    if let Some(pat) = pattern {
        cmd = cmd.static_arg(b"MATCH").arg(pat);
    }
    if let Some(n) = count {
        cmd = cmd.static_arg(b"COUNT").display_arg(n);
    }
    cmd.build()
}

/// Builds a multi-key pop frame (`LMPOP` or `ZMPOP`).
pub(crate) fn mpop_frame(
    name: &'static [u8],
    keys: &[&str],
    tag: &'static [u8],
    count: Option<usize>,
) -> Frame {
    let extra = 2 + keys.len() + if count.is_some() { 2 } else { 0 };
    let mut cmd = Cmd::with_capacity(name, extra)
        .display_arg(keys.len())
        .args(keys)
        .static_arg(tag);
    if let Some(cnt) = count {
        cmd = cmd.static_arg(b"COUNT").display_arg(cnt);
    }
    cmd.build()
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
