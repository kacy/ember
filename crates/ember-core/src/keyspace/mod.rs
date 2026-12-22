//! The keyspace: Ember's core key-value store.
//!
//! A `Keyspace` owns a flat `EntryMap` (an `IndexMap` of keys to entries) and handles
//! get, set, delete, existence checks, and TTL management. Expired
//! keys are removed lazily on access. Memory usage is tracked on
//! every mutation for eviction and stats reporting.

use std::time::Duration;

use ahash::AHashMap;
use compact_str::CompactString;
use rand::Rng;
use smallvec::SmallVec;
use thiserror::Error;
use tracing::warn;

use crate::dropper::DropHandle;
use crate::memory::{self, MemoryTracker};
use crate::time;
use crate::types::Value;

mod bitmap;
mod hash;
mod hyperloglog;
mod keys;
mod list;
#[cfg(feature = "protobuf")]
mod proto;
mod scan;
mod set;
mod string;
mod ttl;
#[cfg(feature = "vector")]
mod vector;
mod zset;

pub use crate::types::list::{InsertPosition, ListSide};
pub use hyperloglog::PfRegistersError;
#[cfg(feature = "protobuf")]
pub use proto::ProtoFindOpts;
pub use string::{ExpiryUpdate, SetCondition};

/// Outcome of [`Keyspace::pop_list_if`] and [`Keyspace::pop_zset_if`].
pub(crate) enum PopIfOutcome<T> {
    /// Key is missing, expired, or holds an empty collection.
    Empty,
    /// Collection has elements, but the caller declined to pop.
    Skipped,
    /// One item was popped, alongside the key's prior monotonic expiry
    /// deadline (so a rolled-back pop on a 1-element key restores its TTL).
    Popped { item: T, expires_at_ms: u64 },
}

pub(super) type MultiIndices = SmallVec<[usize; 8]>;
pub(super) type DiffIndices = (usize, MultiIndices);

const WRONGTYPE_MSG: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const OOM_MSG: &str = "OOM command not allowed when used memory > 'maxmemory'";

/// Largest string `APPEND`, `SETRANGE`, and `SETBIT` may build: 512 MB.
pub(crate) const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// Error returned when a command is used against a key holding the wrong type.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{WRONGTYPE_MSG}")]
pub struct WrongType;

/// Error returned by write operations that may fail due to type mismatch
/// or memory limits.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WriteError {
    /// The key holds a different type than expected.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

impl From<WrongType> for WriteError {
    fn from(_: WrongType) -> Self {
        WriteError::WrongType
    }
}

/// Errors that can occur during INCR/DECR operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IncrError {
    /// Key holds a non-string type.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Value is not a valid integer.
    #[error("ERR value is not an integer or out of range")]
    NotAnInteger,
    /// Increment or decrement would overflow i64.
    #[error("ERR increment or decrement would overflow")]
    Overflow,
    /// Memory limit reached.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

impl From<WrongType> for IncrError {
    fn from(_: WrongType) -> Self {
        IncrError::WrongType
    }
}

impl From<WriteError> for IncrError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::WrongType => IncrError::WrongType,
            WriteError::OutOfMemory => IncrError::OutOfMemory,
        }
    }
}

/// Errors that can occur during INCRBYFLOAT / HINCRBYFLOAT / ZINCRBY operations.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum IncrFloatError {
    /// Key holds a non-string type.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Value is not a valid float.
    #[error("ERR value is not a valid float")]
    NotAFloat,
    /// Result would be NaN or Infinity.
    #[error("ERR increment would produce NaN or Infinity")]
    NanOrInfinity,
    /// Memory limit reached.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

impl From<WrongType> for IncrFloatError {
    fn from(_: WrongType) -> Self {
        IncrFloatError::WrongType
    }
}

impl From<WriteError> for IncrFloatError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::WrongType => IncrFloatError::WrongType,
            WriteError::OutOfMemory => IncrFloatError::OutOfMemory,
        }
    }
}

/// Error returned when RENAME fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RenameError {
    /// The source key does not exist.
    #[error("ERR no such key")]
    NoSuchKey,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

/// Errors that can occur during ZADD operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZAddError {
    /// Key holds a non-sorted-set type.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// A score is NaN.
    #[error("ERR score is not a valid float")]
    InvalidScore,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

impl From<WrongType> for ZAddError {
    fn from(_: WrongType) -> Self {
        ZAddError::WrongType
    }
}

impl From<WriteError> for ZAddError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::WrongType => ZAddError::WrongType,
            WriteError::OutOfMemory => ZAddError::OutOfMemory,
        }
    }
}

/// Errors that can occur during APPEND operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AppendError {
    /// Key holds a non-string type.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Resulting string would exceed the 512 MB limit.
    #[error("ERR string exceeds maximum allowed size (512MB)")]
    ExceedsMaxSize,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

impl From<WriteError> for AppendError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::WrongType => AppendError::WrongType,
            WriteError::OutOfMemory => AppendError::OutOfMemory,
        }
    }
}

/// Errors that can occur during bounded random sampling (`HRANDFIELD`,
/// `SRANDMEMBER`, `ZRANDMEMBER`).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RandomSampleError {
    /// Key holds a different type than expected.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Sampled output would exceed the per-reply byte budget.
    #[error("ERR random sample reply exceeds maximum size")]
    ReplyTooLarge,
}

impl From<WrongType> for RandomSampleError {
    fn from(_: WrongType) -> Self {
        RandomSampleError::WrongType
    }
}

/// Error returned by COPY.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CopyError {
    /// The source key does not exist.
    #[error("ERR no such key")]
    NoSuchKey,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

/// Error returned by LSET.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LsetError {
    /// Key holds a different type.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Key does not exist.
    #[error("ERR no such key")]
    NoSuchKey,
    /// Index is beyond list bounds.
    #[error("ERR index out of range")]
    IndexOutOfRange,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
}

/// Error returned by SORT.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SortError {
    /// Key holds a type that cannot be sorted.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// A numeric sort encountered an element that is not a valid finite float.
    #[error("ERR One or more scores can't be converted into double")]
    NotANumber,
}

/// Result of a ZADD operation, containing both the client-facing count
/// and the list of members that were actually applied (for AOF correctness).
#[derive(Debug, Clone)]
pub struct ZAddResult {
    /// Number of members added (or added+updated if CH flag was set).
    pub count: usize,
    /// Members that were actually inserted or had their score updated.
    /// Only these should be persisted to the AOF.
    pub applied: Vec<(f64, String)>,
}

/// Result of a VADD operation, carrying the applied element for AOF persistence.
#[cfg(feature = "vector")]
#[derive(Debug, Clone)]
pub struct VAddResult {
    /// The element name that was added or updated.
    pub element: String,
    /// The vector that was stored.
    pub vector: Vec<f32>,
    /// Whether a new element was added (false = updated existing).
    pub added: bool,
}

/// Result of a VADD_BATCH operation.
#[cfg(feature = "vector")]
#[derive(Debug, Clone, Default)]
pub struct VAddBatchResult {
    /// Number of newly added elements (not updates).
    pub added_count: usize,
    /// Elements that were actually inserted or updated, with their vectors.
    /// Only these should be persisted to the AOF.
    pub applied: Vec<(String, Vec<f32>)>,
    /// Existing elements whose update failed. Their old vectors are gone,
    /// so the AOF records them as removed.
    pub removed: Vec<String>,
    /// The first error, when some vectors couldn't be added.
    pub error: Option<String>,
}

/// Errors from vector write operations.
#[cfg(feature = "vector")]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum VectorWriteError {
    /// The key holds a different type than expected.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Memory limit reached.
    #[error("{OOM_MSG}")]
    OutOfMemory,
    /// usearch index error (dimension mismatch, non-finite value, capacity, etc).
    #[error("ERR vector index: {0}")]
    IndexError(String),
    /// usearch index error while updating an existing element; the old element
    /// was removed from memory so the AOF/replicas must record a `VRem`.
    #[error("ERR vector index: {0}")]
    IndexErrorRemoved(String),
}

/// Errors from vector similarity search (`VSIM`).
#[cfg(feature = "vector")]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum VectorSearchError {
    /// The key holds a different type than expected.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Vector search failed (dimension mismatch, non-finite query, index failure).
    #[error("ERR vector index: {0}")]
    IndexError(String),
}

#[cfg(feature = "vector")]
impl From<WrongType> for VectorSearchError {
    fn from(_: WrongType) -> Self {
        VectorSearchError::WrongType
    }
}

/// How the keyspace should handle writes when the memory limit is reached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// Return an error on writes when memory is full.
    #[default]
    NoEviction,
    /// Evict the least-recently-used key (approximated via random sampling).
    AllKeysLru,
}

/// Configuration for a single keyspace / shard.
#[derive(Debug, Clone)]
pub struct ShardConfig {
    /// Maximum memory in bytes. `None` means unlimited.
    pub max_memory: Option<usize>,
    /// What to do when memory is full.
    pub eviction_policy: EvictionPolicy,
    /// Numeric identifier for this shard (used for persistence file naming).
    pub shard_id: u16,
    /// How often the shard samples keys for active expiration. 100ms
    /// matches Redis's hz=10 default.
    pub expiry_interval: Duration,
    /// How often the AOF is fsynced under the `EverySec` policy.
    pub fsync_interval: Duration,
}

impl Default for ShardConfig {
    fn default() -> Self {
        Self {
            max_memory: None,
            eviction_policy: EvictionPolicy::NoEviction,
            shard_id: 0,
            expiry_interval: Duration::from_millis(100),
            fsync_interval: Duration::from_secs(1),
        }
    }
}

/// Result of a set operation that may fail under memory pressure.
#[derive(Debug, PartialEq, Eq)]
pub enum SetResult {
    /// The key was stored successfully.
    Ok,
    /// Memory limit reached and eviction policy is NoEviction.
    OutOfMemory,
    /// NX/XX condition was not met (key existed for NX, or didn't for XX).
    Blocked,
}

/// The key-to-entry map a shard keeps.
///
/// An `IndexMap` stores entries in a dense vector, so a random key or a
/// cursor position is an O(1) index. SCAN, eviction and active expiry rely
/// on that. Remove entries only with `swap_remove` / `swap_remove_index`:
/// `shift_remove` is O(n).
pub(crate) type EntryMap = indexmap::IndexMap<CompactString, Entry, ahash::RandomState>;

/// The keys that have a TTL. Active expiry samples from this set, so it
/// finds expired keys even when most keys have no TTL. It is an `IndexSet`
/// for the same O(1) random picks as [`EntryMap`].
type ExpirySet = indexmap::IndexSet<CompactString, ahash::RandomState>;

/// A single entry in the keyspace: a value plus optional expiration
/// and last access time for LRU approximation.
///
/// Field order is chosen for cache-line packing: `value` and
/// `expires_at_ms` (the hot-path read fields) sit at the front so
/// they share the first L1 cache line with the map key.
/// `last_access_secs` is cold (only used during eviction sampling).
///
/// Version tracking for WATCH/EXEC lives in a separate side table on
/// Keyspace (`versions` map), not on every entry. This saves 8 bytes
/// per entry since <1% of keys are ever WATCHed.
#[derive(Debug)]
pub(crate) struct Entry {
    pub(crate) value: Value,
    /// Monotonic expiry timestamp in ms. [`time::NO_EXPIRY`] = no expiry.
    pub(crate) expires_at_ms: u64,
    /// Monotonic last access time in seconds since process start (for LRU).
    /// Using u32 saves 4 bytes per entry; wraps at ~136 years.
    pub(crate) last_access_secs: u32,
}

impl Entry {
    #[inline]
    pub(crate) fn with_parts(value: Value, expires_at_ms: u64, last_access_secs: u32) -> Self {
        Self {
            value,
            expires_at_ms,
            last_access_secs,
        }
    }

    #[inline]
    pub(crate) fn new_tracked(value: Value, expires_at_ms: u64, track_access: bool) -> Self {
        let last_access_secs = if track_access { time::now_secs() } else { 0 };
        Self::with_parts(value, expires_at_ms, last_access_secs)
    }

    /// Returns `true` if this entry has passed its expiration time.
    #[inline]
    pub(super) fn is_expired(&self) -> bool {
        time::is_expired(self.expires_at_ms)
    }

    /// Marks this entry as accessed right now. When `track` is false
    /// (`NoEviction` policy), this is a no-op so we skip the `now_secs()`
    /// call on every access.
    #[inline(always)]
    pub(super) fn touch(&mut self, track: bool) {
        if track {
            self.touch_now();
        }
    }

    #[inline(never)]
    fn touch_now(&mut self) {
        self.last_access_secs = time::now_secs();
    }

    /// Returns the estimated memory footprint of this entry: key, value,
    /// and overhead (excluding any auxiliary expiry-set tracking). Every value
    /// type counts its own size, so this is O(1).
    #[inline]
    pub(super) fn entry_size(&self, key: &str) -> usize {
        key.len() + self.value_size() + memory::ENTRY_OVERHEAD
    }

    /// Returns the total tracked memory footprint of this entry, including its
    /// entry in `Keyspace::expiring` when a TTL is set.
    #[inline]
    pub(super) fn total_size(&self, key: &str) -> usize {
        let expiry_size = if self.expires_at_ms != time::NO_EXPIRY {
            memory::expiry_entry_size(key)
        } else {
            0
        };
        self.entry_size(key).saturating_add(expiry_size)
    }

    /// Returns the estimated size of the value.
    #[inline]
    pub(crate) fn value_size(&self) -> usize {
        memory::value_size(&self.value)
    }
}

/// Result of a TTL query, matching Redis semantics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TtlResult {
    /// Key exists and has a TTL. Returns remaining seconds.
    Seconds(u64),
    /// Key exists and has a TTL. Returns remaining milliseconds.
    Milliseconds(u64),
    /// Key exists but has no expiration set.
    NoExpiry,
    /// Key does not exist.
    NotFound,
}

/// Aggregated statistics for a keyspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceStats {
    /// Number of live keys.
    pub key_count: usize,
    /// Estimated memory usage in bytes.
    pub used_bytes: usize,
    /// Number of keys with an expiration set.
    pub keys_with_expiry: usize,
    /// Cumulative count of keys removed by expiration (lazy + active).
    pub keys_expired: u64,
    /// Cumulative count of keys removed by eviction.
    pub keys_evicted: u64,
    /// Cumulative count of write commands rejected due to memory limits.
    pub oom_rejections: u64,
    /// Cumulative count of successful key lookups.
    pub keyspace_hits: u64,
    /// Cumulative count of key lookups that found no key (expired or absent).
    pub keyspace_misses: u64,
    /// Whether this shard's AOF writer is currently rejecting writes due to errors or frame limit.
    pub aof_failing: bool,
    /// Whether this shard's AOF writer has latched a durable `sync()` failure (fsyncgate).
    pub aof_sync_failed: bool,
}

/// Number of random keys to sample when looking for an eviction candidate.
const EVICTION_SAMPLE_SIZE: usize = 16;

/// Most keys whose WATCH versions a shard tracks. Watching missing keys
/// adds entries the keyspace doesn't bound, so past this the table starts
/// over.
const MAX_TRACKED_VERSIONS: usize = 1 << 20;

/// Maximum combined bytes tracked in [`Keyspace::versions`] (16 MiB).
/// Prevents watching large nonexistent keys from consuming unbounded memory.
const MAX_TRACKED_VERSION_BYTES: usize = 16 * 1024 * 1024;

/// Fixed per-entry overhead in `Keyspace::versions` (`CompactString` + `u64`).
const VERSION_ENTRY_OVERHEAD: usize = 32;

#[inline]
fn version_entry_bytes(key: &str) -> usize {
    key.len().saturating_add(VERSION_ENTRY_OVERHEAD)
}

/// The core key-value store.
///
/// All operations are single-threaded per shard, so no internal locking is needed.
/// Memory usage is tracked incrementally on every mutation.
pub struct Keyspace {
    entries: EntryMap,
    memory: MemoryTracker,
    config: ShardConfig,
    /// Keys that currently have an expiration set.
    expiring: ExpirySet,
    /// Cumulative count of keys removed by expiration (lazy + active).
    expired_total: u64,
    /// Cumulative count of keys removed by eviction.
    evicted_total: u64,
    /// Keys evicted since the shard last called [`Keyspace::take_evicted`].
    evicted: Vec<String>,
    /// When `true` (an async background snapshot is active), [`try_evict`](Self::try_evict)
    /// retains evicted `(key, Entry)` pairs in `evicted_entries` instead of
    /// dropping them immediately, so the shard can CoW-capture any unemitted
    /// point-in-time entry before releasing it.
    capture_evicted: bool,
    /// Evicted entries retained while `capture_evicted` is `true`.
    evicted_entries: Vec<(CompactString, Entry)>,
    /// Keys removed because they expired, whether found on access or by the
    /// background sweep, since the last [`take_expired`](Self::take_expired).
    /// The shard sends them to keyspace notifications.
    expired: Vec<String>,
    /// Cumulative count of write rejections due to memory limits.
    oom_rejections: u64,
    /// Cumulative count of successful key lookups.
    keyspace_hits: u64,
    /// Cumulative count of key lookups that found no key (expired or absent).
    keyspace_misses: u64,
    /// When set, large values are dropped on a background thread instead
    /// of inline on the shard thread. See [`crate::dropper`].
    drop_handle: Option<DropHandle>,
    /// Monotonic counter for entry versions. Each mutation gets the next
    /// value, giving WATCH a cheap way to detect concurrent writes.
    next_version: u64,
    /// Side table for WATCH/EXEC version tracking. Only populated for
    /// keys that have been WATCHed.
    versions: AHashMap<CompactString, u64>,
    /// Approximate tracked bytes across `versions`.
    version_bytes: usize,
    /// Whether to update `last_access_secs` on every access (`AllKeysLru`).
    track_access: bool,
}

impl Keyspace {
    /// Creates a new, empty keyspace with default config (no memory limit).
    pub fn new() -> Self {
        Self::with_config(ShardConfig::default())
    }

    /// Creates a new, empty keyspace with the given config.
    pub fn with_config(config: ShardConfig) -> Self {
        let track_access = config.eviction_policy == EvictionPolicy::AllKeysLru;
        Self {
            entries: EntryMap::default(),
            memory: MemoryTracker::new(),
            config,
            expiring: ExpirySet::default(),
            expired_total: 0,
            evicted_total: 0,
            evicted: Vec::new(),
            capture_evicted: false,
            evicted_entries: Vec::new(),
            expired: Vec::new(),
            oom_rejections: 0,
            keyspace_hits: 0,
            keyspace_misses: 0,
            drop_handle: None,
            next_version: 0,
            versions: AHashMap::new(),
            version_bytes: 0,
            track_access,
        }
    }

    /// Attaches a background drop handle for lazy free. When set, large
    /// values removed by del/eviction/expiration/overwrite are dropped on a
    /// background thread instead of blocking the shard.
    pub fn set_drop_handle(&mut self, handle: DropHandle) {
        self.drop_handle = Some(handle);
    }

    /// Bumps the version for a key in the side table, but only if the
    /// key is being tracked (i.e. someone WATCHed it). When no keys are
    /// watched, returns immediately without hashing `key`.
    #[inline]
    pub(super) fn bump_version(&mut self, key: &str) {
        if self.versions.is_empty() {
            return;
        }
        if let Some(ver) = self.versions.get_mut(key) {
            self.next_version += 1;
            *ver = self.next_version;
        }
    }

    /// Returns the current version of a key, for WATCH/EXEC. Cold path
    /// only.
    ///
    /// If the key isn't tracked yet, starts tracking it at the current
    /// `next_version`, so later writes change it. Missing keys are tracked
    /// too, so creating a watched key counts as a change.
    pub fn key_version(&mut self, key: &str) -> u64 {
        self.remove_if_expired(key);
        if let Some(&ver) = self.versions.get(key) {
            return ver;
        }
        let entry_bytes = version_entry_bytes(key);
        if self.versions.len() >= MAX_TRACKED_VERSIONS
            || self.version_bytes.saturating_add(entry_bytes) > MAX_TRACKED_VERSION_BYTES
        {
            // Forgetting every version changes them all, so open WATCHes
            // abort instead of missing a write.
            self.forget_versions();
        }
        let ver = self.next_version;
        self.versions.insert(CompactString::from(key), ver);
        self.version_bytes = self.version_bytes.saturating_add(entry_bytes);
        ver
    }

    /// Returns the tracked WATCH version of `key` without starting to track
    /// it. Lazily expires `key` first so an expired key is not reported as
    /// matching a prior version.
    pub fn peek_version(&mut self, key: &str) -> Option<u64> {
        self.remove_if_expired(key);
        self.versions.get(key).copied()
    }

    /// Stops tracking the version of a key that was removed. If the key
    /// was tracked, a recreated key must not get its old version back, so
    /// the counter moves on.
    #[inline]
    pub(super) fn remove_version(&mut self, key: &str) {
        if self.versions.is_empty() {
            return;
        }
        if self.versions.remove(key).is_some() {
            self.version_bytes = self.version_bytes.saturating_sub(version_entry_bytes(key));
            self.next_version += 1;
            if self.versions.is_empty() && self.versions.capacity() > 64 {
                self.versions.shrink_to(0);
            }
        }
    }

    /// Stops tracking every version, for FLUSHDB. The counter moves on so
    /// keys tracked again later don't get their old versions back.
    fn forget_versions(&mut self) {
        if !self.versions.is_empty() {
            self.versions.clear();
            self.versions.shrink_to(0);
            self.version_bytes = 0;
            self.next_version += 1;
        }
    }

    /// Stops tracking the TTL of `key`, whose `entry` was just removed.
    #[inline]
    pub(super) fn untrack_expiry(&mut self, key: &str, entry: &Entry) {
        self.track_expiry(key, entry.expires_at_ms != time::NO_EXPIRY, false);
    }

    /// Looks up a live entry at `key` in a single hash probe, checks its type
    /// via `pick`, runs `f`, and updates LRU access time only if the type
    /// matches. Returns `Ok(None)` if missing or expired, `Err(WrongType)` on
    /// type mismatch.
    #[inline]
    pub(super) fn read_typed<C: ?Sized, T>(
        &mut self,
        key: &str,
        pick: fn(&Value) -> Option<&C>,
        f: impl FnOnce(&C) -> T,
    ) -> Result<Option<T>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        let entry = &mut self.entries[idx];
        let Some(collection) = pick(&entry.value) else {
            return Err(WrongType);
        };
        let result = f(collection);
        entry.touch(self.track_access);
        Ok(Some(result))
    }

    /// Runs `f` on the collection at `key` and keeps the bookkeeping
    /// right: memory use, the access time, the WATCH version, and removing
    /// the key once the collection is empty. `pick` selects the collection
    /// type. `f` returns its result and whether it changed the collection.
    ///
    /// Uses a single hash probe on live keys. Returns `Ok(None)` when the key
    /// doesn't exist and `Err(WrongType)` when it holds another type.
    pub(crate) fn edit<C: ?Sized, T>(
        &mut self,
        key: &str,
        pick: fn(&mut Value) -> Option<&mut C>,
        f: impl FnOnce(&mut C) -> (T, bool),
    ) -> Result<Option<T>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let collection = pick(&mut entry.value).ok_or(WrongType)?;
        let (result, changed) = f(collection);
        entry.touch(track_access);

        if entry.value.is_empty_collection() {
            if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                self.untrack_expiry(key, &removed);
            }
            self.memory.remove_with_size(old_size);
            self.remove_version(key);
        } else if changed {
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
        }
        Ok(Some(result))
    }

    /// Like [`edit`](Self::edit), but creates the key with `empty()` when
    /// it doesn't exist. `increase` is the most the write can add to memory
    /// use; the write fails with `OutOfMemory` when the limit leaves no
    /// room for it, even after eviction.
    ///
    /// For new keys, populates the value before inserting into the map so
    /// no-op or failed edits never touch `entries`, `memory`, or `versions`,
    /// and successful creations bump the WATCH version at most once.
    pub(crate) fn edit_or_create<C: ?Sized, T>(
        &mut self,
        key: &str,
        pick: fn(&mut Value) -> Option<&mut C>,
        empty: fn() -> Value,
        increase: usize,
        f: impl FnOnce(&mut C) -> (T, bool),
    ) -> Result<T, WriteError> {
        if let Some(idx) = self.live_index(key) {
            if pick(&mut self.entries[idx].value).is_none() {
                return Err(WriteError::WrongType);
            }
            let idx = self
                .enforce_memory_and_rebind(key, Some(idx), increase)
                .ok_or(WriteError::OutOfMemory)?
                .ok_or(WriteError::WrongType)?;
            let track_access = self.track_access;
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            let collection = pick(&mut entry.value).ok_or(WriteError::WrongType)?;
            let (result, changed) = f(collection);
            entry.touch(track_access);

            if entry.value.is_empty_collection() {
                if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                    self.untrack_expiry(key, &removed);
                }
                self.memory.remove_with_size(old_size);
                self.remove_version(key);
            } else if changed {
                let new_size = entry.entry_size(key);
                self.memory.adjust(old_size, new_size);
                self.bump_version(key);
            }
            return Ok(result);
        }

        let mut value = empty();
        let total_increase = increase.saturating_add(memory::entry_size(key, &value));
        if !self.enforce_memory_limit(key, total_increase) {
            return Err(WriteError::OutOfMemory);
        }
        let collection = pick(&mut value).ok_or(WriteError::WrongType)?;
        let (result, changed) = f(collection);
        if !value.is_empty_collection() {
            self.memory.add(key, &value);
            self.entries.insert(
                CompactString::from(key),
                Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
            );
            if changed {
                self.bump_version(key);
            }
        }
        Ok(result)
    }

    /// Replaces `key` with the result of a STORE command, or deletes it for
    /// an empty result. Checks the memory limit before touching the old
    /// value, so on `OutOfMemory` the key keeps it.
    pub(super) fn store_result(
        &mut self,
        key: &str,
        value: Option<Value>,
    ) -> Result<(), WriteError> {
        let existing_idx = self.live_index(key);
        if let Some(ref value) = value {
            let old_size = existing_idx.map_or(0, |idx| self.entries[idx].total_size(key));
            let new_size = memory::entry_size(key, value);
            if !self.enforce_memory_limit(key, new_size.saturating_sub(old_size)) {
                return Err(WriteError::OutOfMemory);
            }
        }
        if let Some(old) = self.entries.swap_remove(key) {
            self.memory.remove(key, &old.value);
            self.untrack_expiry(key, &old);
            self.defer_drop(old.value);
        }
        match value {
            Some(value) => {
                self.memory.add(key, &value);
                self.entries.insert(
                    CompactString::from(key),
                    Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
                );
                self.bump_version(key);
            }
            None => self.remove_version(key),
        }
        Ok(())
    }

    /// Updates the set of keys with a TTL when `key` goes from having one
    /// or not (`had_expiry`) to having one or not (`has_expiry`), charging or
    /// releasing the expiry-set entry's memory footprint accordingly.
    #[inline]
    pub(super) fn track_expiry(&mut self, key: &str, had_expiry: bool, has_expiry: bool) {
        match (had_expiry, has_expiry) {
            (false, true) => {
                if self.expiring.insert(key.into()) {
                    self.memory.add_bytes(memory::expiry_entry_size(key));
                }
            }
            (true, false) if self.expiring.swap_remove(key) => {
                self.memory.remove_bytes(memory::expiry_entry_size(key));
            }
            _ => {}
        }
    }

    /// Tries to evict one key using an approximate LRU.
    ///
    /// Picks `EVICTION_SAMPLE_SIZE` random entries (every entry when there
    /// are fewer) and removes the one with the oldest `last_access` time.
    /// `protect` is never chosen, because the caller is about to write to
    /// it. Returns `false` if no other key exists.
    fn try_evict(&mut self, protect: &[&str]) -> bool {
        let len = self.entries.len();
        let victim = if len <= EVICTION_SAMPLE_SIZE {
            self.least_recently_used(0..len, protect)
        } else {
            let mut rng = rand::rng();
            let samples = (0..EVICTION_SAMPLE_SIZE).map(|_| rng.random_range(0..len));
            self.least_recently_used(samples, protect)
        };
        let Some((key, entry)) = victim.and_then(|i| self.entries.swap_remove_index(i)) else {
            return false;
        };
        self.memory.remove(&key, &entry.value);
        self.untrack_expiry(&key, &entry);
        self.evicted_total += 1;
        self.remove_version(&key);
        self.evicted.push(key.as_str().to_owned());
        if self.capture_evicted {
            self.evicted_entries.push((key, entry));
        } else {
            self.defer_drop(entry.value);
        }
        true
    }

    /// Enables or disables retaining evicted entries for background snapshot CoW capture.
    ///
    /// Disabling immediately releases any retained entries via the drop handle.
    pub(crate) fn set_capture_evicted(&mut self, capture: bool) {
        self.capture_evicted = capture;
        if !capture && !self.evicted_entries.is_empty() {
            for (_, entry) in std::mem::take(&mut self.evicted_entries) {
                self.defer_drop(entry.value);
            }
        }
    }

    /// Takes evicted entries captured since the last call while `capture_evicted`
    /// was enabled. Callers should drop each entry's value through
    /// [`defer_drop_value`](Self::defer_drop_value) after inspecting it.
    pub(crate) fn take_evicted_entries(&mut self) -> Vec<(CompactString, Entry)> {
        std::mem::take(&mut self.evicted_entries)
    }

    /// Defers dropping a detached value onto the background drop thread when configured.
    #[inline]
    pub(crate) fn defer_drop_value(&self, value: Value) {
        self.defer_drop(value);
    }

    /// Returns whether any keys have expired since the last [`take_expired`](Self::take_expired).
    #[inline]
    pub(crate) fn has_expired(&self) -> bool {
        !self.expired.is_empty()
    }

    /// Returns the keys that expired since the last call, found on access
    /// or by the background sweep.
    pub(crate) fn take_expired(&mut self) -> Vec<String> {
        std::mem::take(&mut self.expired)
    }

    /// Returns the keys evicted since the last call. The shard logs them as
    /// deletes so the AOF and replicas drop them too.
    pub(crate) fn take_evicted(&mut self) -> Vec<String> {
        std::mem::take(&mut self.evicted)
    }

    /// Discards accumulated evicted key names without allocating. Used when
    /// neither AOF nor replication is active.
    #[inline]
    pub(crate) fn clear_evicted(&mut self) {
        self.evicted.clear();
    }

    /// Returns the position, among `positions`, of the entry accessed least
    /// recently, skipping `protect`.
    fn least_recently_used(
        &self,
        positions: impl Iterator<Item = usize>,
        protect: &[&str],
    ) -> Option<usize> {
        positions
            .filter(|&i| {
                self.entries
                    .get_index(i)
                    .is_some_and(|(key, _)| !protect.contains(&key.as_str()))
            })
            .min_by_key(|&i| self.entries[i].last_access_secs)
    }

    /// Pops one element from a collection at `key` only if `can_pop` returns
    /// `true`, centralizing expiry, type checking, empty-collection removal,
    /// memory accounting, and WATCH version bookkeeping.
    pub(super) fn pop_collection_if<C: ?Sized, T>(
        &mut self,
        key: &str,
        pick: fn(&mut Value) -> Option<&mut C>,
        is_empty: fn(&C) -> bool,
        pop: impl FnOnce(&mut C) -> Option<T>,
        can_pop: impl FnOnce() -> bool,
    ) -> Result<PopIfOutcome<T>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(PopIfOutcome::Empty);
        };
        let Some(collection) = pick(&mut self.entries[idx].value) else {
            return Err(WrongType);
        };
        if is_empty(collection) {
            return Ok(PopIfOutcome::Empty);
        }
        if !can_pop() {
            return Ok(PopIfOutcome::Skipped);
        }
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let expires_at_ms = entry.expires_at_ms;
        let collection = pick(&mut entry.value).ok_or(WrongType)?;
        let Some(item) = pop(collection) else {
            return Ok(PopIfOutcome::Empty);
        };
        entry.touch(track_access);
        if entry.value.is_empty_collection() {
            if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                self.untrack_expiry(key, &removed);
            }
            self.memory.remove_with_size(old_size);
            self.remove_version(key);
        } else {
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
        }
        Ok(PopIfOutcome::Popped {
            item,
            expires_at_ms,
        })
    }

    /// Expires and type-checks every key in `keys`, touching LRU timestamps on
    /// present entries and returning their indices.
    pub(super) fn resolve_multi_present(
        &mut self,
        keys: &[String],
        is_type: fn(&Value) -> bool,
    ) -> Result<MultiIndices, WrongType> {
        if keys.is_empty() {
            return Ok(MultiIndices::new());
        }
        for key in keys {
            self.remove_if_expired(key);
        }
        let mut indices = MultiIndices::with_capacity(keys.len());
        for key in keys {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if !is_type(&entry.value) {
                    return Err(WrongType);
                }
                indices.push(idx);
            }
        }
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }
        Ok(indices)
    }

    /// Expires and type-checks every key in `keys` for intersection commands.
    ///
    /// Returns `Ok(None)` if `keys` is empty or any key is missing (after
    /// checking all keys for `WrongType`), otherwise touches LRU timestamps
    /// and returns `Ok(Some(indices))`.
    pub(super) fn resolve_multi_all(
        &mut self,
        keys: &[String],
        is_type: fn(&Value) -> bool,
    ) -> Result<Option<MultiIndices>, WrongType> {
        if keys.is_empty() {
            return Ok(None);
        }
        for key in keys {
            self.remove_if_expired(key);
        }
        let mut indices = MultiIndices::with_capacity(keys.len());
        let mut any_missing = false;
        for key in keys {
            match self.entries.get_full(key.as_str()) {
                None => any_missing = true,
                Some((idx, _, entry)) => {
                    if !is_type(&entry.value) {
                        return Err(WrongType);
                    }
                    indices.push(idx);
                }
            }
        }
        if any_missing {
            return Ok(None);
        }
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }
        Ok(Some(indices))
    }

    /// Expires and type-checks every key in `keys` for difference commands.
    ///
    /// Returns `Ok(None)` if `keys` is empty or the first key is missing
    /// (after checking all keys for `WrongType`), otherwise touches LRU
    /// timestamps and returns `Ok(Some((first_idx, other_indices)))`.
    pub(super) fn resolve_multi_diff(
        &mut self,
        keys: &[String],
        is_type: fn(&Value) -> bool,
    ) -> Result<Option<DiffIndices>, WrongType> {
        let Some((first_key, rest_keys)) = keys.split_first() else {
            return Ok(None);
        };
        for key in keys {
            self.remove_if_expired(key);
        }
        let first_idx = match self.entries.get_full(first_key.as_str()) {
            None => None,
            Some((idx, _, entry)) => {
                if !is_type(&entry.value) {
                    return Err(WrongType);
                }
                Some(idx)
            }
        };
        let mut other_indices = MultiIndices::with_capacity(rest_keys.len());
        for key in rest_keys {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if !is_type(&entry.value) {
                    return Err(WrongType);
                }
                other_indices.push(idx);
            }
        }
        let Some(first_idx) = first_idx else {
            return Ok(None);
        };
        if self.track_access {
            self.entries[first_idx].touch(true);
            for &idx in &other_indices {
                self.entries[idx].touch(true);
            }
        }
        Ok(Some((first_idx, other_indices)))
    }

    /// Rebinds a pre-eviction entry index for `key` without an extra hash
    /// probe when no evictions occurred (`self.evicted_total == evicted_before`).
    #[inline]
    pub(super) fn rebind_index(&self, key: &str, idx: usize, evicted_before: u64) -> Option<usize> {
        if self.evicted_total == evicted_before {
            Some(idx)
        } else {
            self.entries.get_index_of(key)
        }
    }

    /// Enforces `max_memory` for `increase` bytes while protecting `key`, then
    /// rebinds `existing_idx` if eviction shifted indices. Returns `None` on OOM.
    #[inline]
    pub(super) fn enforce_memory_and_rebind(
        &mut self,
        key: &str,
        existing_idx: Option<usize>,
        increase: usize,
    ) -> Option<Option<usize>> {
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, increase) {
            return None;
        }
        Some(existing_idx.and_then(|idx| self.rebind_index(key, idx, evicted_before)))
    }

    /// Checks whether the memory limit allows a write that would increase
    /// usage by `estimated_increase` bytes. Attempts eviction if the
    /// policy allows it. Returns `true` if the write can proceed.
    ///
    /// `protect` is the key being written. Eviction skips it, so the caller
    /// can rely on the entry it already checked still being there.
    #[inline]
    pub(super) fn enforce_memory_limit(
        &mut self,
        protect: &str,
        estimated_increase: usize,
    ) -> bool {
        self.enforce_memory_limit_for(&[protect], estimated_increase)
    }

    /// Like [`enforce_memory_limit`](Self::enforce_memory_limit), but
    /// eviction skips every key in `protect`. For writes that read or
    /// change more than one key.
    pub(super) fn enforce_memory_limit_for(
        &mut self,
        protect: &[&str],
        estimated_increase: usize,
    ) -> bool {
        let Some(max) = self.config.max_memory else {
            return true;
        };
        let limit = memory::effective_limit(max);
        if self.memory.used_bytes().saturating_add(estimated_increase) <= limit {
            return true;
        }
        let evict = self.config.eviction_policy == EvictionPolicy::AllKeysLru;
        // Eviction can free everything except the protected keys, so verify
        // the write fits beside them before evicting anything.
        let protected: usize = protect
            .iter()
            .enumerate()
            .filter(|&(i, key)| !protect[..i].contains(key))
            .filter_map(|(_, &key)| self.entries.get(key).map(|e| e.total_size(key)))
            .fold(0usize, usize::saturating_add);
        if evict && protected.saturating_add(estimated_increase) <= limit {
            while self.memory.used_bytes().saturating_add(estimated_increase) > limit {
                if !self.try_evict(protect) {
                    break;
                }
            }
            if self.memory.used_bytes().saturating_add(estimated_increase) <= limit {
                return true;
            }
        }

        self.oom_rejections += 1;
        if self.oom_rejections == 1 || self.oom_rejections.is_multiple_of(1000) {
            warn!(
                used_bytes = self.memory.used_bytes(),
                limit,
                requested = estimated_increase,
                total_rejections = self.oom_rejections,
                policy = ?self.config.eviction_policy,
                "OOM: write rejected"
            );
        }
        false
    }

    /// Replaces the entries map with an empty one and resets memory
    /// tracking, deferring deallocation to the background drop thread when
    /// a drop handle is configured.
    pub(crate) fn flush_async(&mut self) {
        let old = self.take_entries_for_flush();
        self.defer_drop_entries(old);
    }

    /// Moves all entries out of the keyspace in O(1) and resets memory,
    /// expiry, and WATCH version tracking without cloning any entry.
    ///
    /// Used by `FLUSHDB` / `FLUSHDB ASYNC` while a background snapshot is
    /// active so the snapshot can drain remaining unemitted entries by value
    /// without a 2x RAM spike.
    pub(crate) fn take_entries_for_flush(&mut self) -> EntryMap {
        let old = std::mem::take(&mut self.entries);
        self.memory.reset();
        self.expiring.clear();
        if self.expiring.capacity() > 1024 {
            self.expiring.shrink_to(0);
        }
        self.forget_versions();
        old
    }

    /// Defers dropping a detached `EntryMap` onto the background drop thread
    /// when configured, or drops it inline otherwise.
    #[inline]
    pub(crate) fn defer_drop_entries(&self, entries: EntryMap) {
        if let Some(ref handle) = self.drop_handle {
            handle.defer_entries(entries);
        }
    }

    /// Returns the memory limit and eviction policy.
    pub fn memory_config(&self) -> (Option<usize>, EvictionPolicy) {
        (self.config.max_memory, self.config.eviction_policy)
    }

    /// Updates the memory limit and eviction policy in-place.
    ///
    /// Takes effect immediately for all subsequent write commands.
    /// `track_access` is synchronized with the new policy so LRU
    /// sampling stays consistent.
    pub fn update_memory_config(
        &mut self,
        max_memory: Option<usize>,
        eviction_policy: EvictionPolicy,
    ) {
        self.config.max_memory = max_memory;
        self.config.eviction_policy = eviction_policy;
        self.track_access = matches!(eviction_policy, EvictionPolicy::AllKeysLru);
    }

    /// Returns aggregated stats for this keyspace.
    ///
    /// All fields are tracked incrementally, so this is O(1).
    pub fn stats(&self) -> KeyspaceStats {
        KeyspaceStats {
            key_count: self.memory.key_count(),
            used_bytes: self.memory.used_bytes(),
            keys_with_expiry: self.expiring.len(),
            keys_expired: self.expired_total,
            keys_evicted: self.evicted_total,
            oom_rejections: self.oom_rejections,
            keyspace_hits: self.keyspace_hits,
            keyspace_misses: self.keyspace_misses,
            aof_failing: false,
            aof_sync_failed: false,
        }
    }

    /// Returns the number of live keys.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Removes all keys from the keyspace.
    pub fn clear(&mut self) {
        self.entries.clear();
        if self.entries.capacity() > 1024 {
            self.entries.shrink_to(0);
        }
        self.memory.reset();
        self.expiring.clear();
        if self.expiring.capacity() > 1024 {
            self.expiring.shrink_to(0);
        }
        self.forget_versions();
    }

    /// Returns `true` if the keyspace has no entries.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterates over all live (non-expired) entries, yielding the key, a
    /// reference to the value, and the remaining TTL in milliseconds (`-1` for
    /// entries with no expiration).
    pub fn iter_entries(&self) -> impl Iterator<Item = (&str, &Value, i64)> {
        self.entries.iter().filter_map(move |(key, entry)| {
            if entry.is_expired() {
                return None;
            }
            let ttl_ms = match time::remaining_ms(entry.expires_at_ms) {
                Some(ms) => ms.min(i64::MAX as u64) as i64,
                None => -1,
            };
            Some((&**key, &entry.value, ttl_ms))
        })
    }

    /// Iterates over all live (non-expired) entries, yielding the key, a
    /// reference to the value, and the raw monotonic expiry deadline
    /// (`time::NO_EXPIRY` when persistent). Used by snapshot serialization to
    /// convert monotonic deadlines directly to Unix timestamps without
    /// double-subtracting snapshot duration.
    pub(crate) fn iter_live_entries(&self) -> impl Iterator<Item = (&str, &Value, u64)> {
        self.entries.iter().filter_map(|(key, entry)| {
            if entry.is_expired() {
                return None;
            }
            Some((&**key, &entry.value, entry.expires_at_ms))
        })
    }

    /// Iterates over the keys of all currently live (non-expired) entries
    /// without touching LRU access metadata or stats.
    pub(crate) fn iter_live_keys(&self) -> impl Iterator<Item = &CompactString> {
        self.entries.iter().filter_map(
            |(key, entry)| {
                if entry.is_expired() {
                    None
                } else {
                    Some(key)
                }
            },
        )
    }

    /// Returns a read-only reference to a live (non-expired) entry's value and
    /// raw monotonic expiry deadline without modifying LRU timestamps, hit/miss
    /// counters, or lazily expiring the key.
    #[inline]
    pub(crate) fn get_live_entry_ref(&self, key: &str) -> Option<(&Value, u64)> {
        let entry = self.entries.get(key)?;
        if entry.is_expired() {
            return None;
        }
        Some((&entry.value, entry.expires_at_ms))
    }

    /// Samples up to `count` random keys that have a TTL and removes any
    /// that have expired.
    ///
    /// Returns the number of keys removed. Their names are kept for
    /// [`take_expired`](Self::take_expired).
    pub(crate) fn expire_sample(&mut self, count: usize) -> usize {
        let len = self.expiring.len();
        if len == 0 {
            return 0;
        }
        // Distinct positions, so a pass over a small set sees every key.
        let positions = rand::seq::index::sample(&mut rand::rng(), len, count.min(len));
        let expired: Vec<CompactString> = positions
            .into_iter()
            .filter_map(|i| {
                let key = self.expiring.get_index(i)?;
                let entry = self.entries.get(key)?;
                entry.is_expired().then(|| key.clone())
            })
            .collect();

        let mut removed = 0;
        for key in expired {
            if self.remove_if_expired(&key) {
                removed += 1;
            }
        }
        removed
    }

    /// Removes every expired key. Used after AOF replay, which keeps
    /// expired keys until it finishes.
    pub(crate) fn remove_expired(&mut self) {
        let expired: Vec<CompactString> = self
            .expiring
            .iter()
            .filter(|key| {
                self.entries
                    .get(key.as_str())
                    .is_some_and(Entry::is_expired)
            })
            .cloned()
            .collect();
        for key in expired {
            if let Some(idx) = self.entries.get_index_of(key.as_str()) {
                self.remove_expired_index(idx);
            }
        }
    }

    /// Removes the entry at `idx` as expired in O(1) without another hash probe.
    #[cold]
    #[inline(never)]
    pub(super) fn remove_expired_index(&mut self, idx: usize) {
        if let Some((key, entry)) = self.entries.swap_remove_index(idx) {
            self.expired.push(key.to_string());
            self.memory.remove(&key, &entry.value);
            self.untrack_expiry(&key, &entry);
            self.expired_total += 1;
            self.remove_version(&key);
            self.defer_drop(entry.value);
        }
    }

    /// Looks up `key` in a single hash probe, lazily expiring it if its
    /// deadline has passed, and returns its dense index in `entries`.
    #[inline]
    pub(super) fn live_index(&mut self, key: &str) -> Option<usize> {
        let (idx, _, entry) = self.entries.get_full(key)?;
        if entry.is_expired() {
            self.remove_expired_index(idx);
            return None;
        }
        Some(idx)
    }

    /// Checks if `key` exists and has expired, removing it if so.
    /// Returns `true` only if an expired entry was removed.
    #[inline]
    pub(super) fn remove_if_expired(&mut self, key: &str) -> bool {
        if let Some((idx, _, entry)) = self.entries.get_full(key) {
            if entry.is_expired() {
                self.remove_expired_index(idx);
                return true;
            }
        }
        false
    }

    /// Returns a mutable reference to a live entry for `key`, lazily expiring
    /// it if past its deadline, and touches its LRU timestamp. Single hash probe.
    #[inline]
    pub(super) fn get_live_entry(&mut self, key: &str) -> Option<&mut Entry> {
        let idx = self.live_index(key)?;
        let entry = &mut self.entries[idx];
        entry.touch(self.track_access);
        Some(entry)
    }

    /// Sends a value to the background drop thread if one is configured
    /// and the value is large enough to justify the overhead.
    #[inline]
    pub(super) fn defer_drop(&self, value: Value) {
        if let Some(ref handle) = self.drop_handle {
            handle.defer_value(value);
        }
    }
}

impl Default for Keyspace {
    fn default() -> Self {
        Self::new()
    }
}

/// Formats a finite float without a `-0` sign or unnecessary trailing zeros.
pub(crate) fn format_float(val: f64) -> String {
    if val == 0.0 {
        "0".into()
    } else if val.fract() == 0.0 {
        format!("{val:.0}")
    } else {
        val.to_string()
    }
}

#[cfg(test)]
mod tests;
