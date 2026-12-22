//! ember-persistence: durability layer.
//!
//! Handles append-only file logging, point-in-time snapshots,
//! and crash recovery.

pub mod aof;
#[cfg(feature = "encryption")]
pub mod encryption;
pub mod format;
pub(crate) mod frame;
pub mod manifest;
pub mod recovery;
#[cfg(feature = "encryption")]
pub mod rotate;
pub mod snapshot;

pub use format::{FormatError, HLL_DENSE_SIZE};
